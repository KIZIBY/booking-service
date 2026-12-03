#include "common/messaging.hpp"

#include <csignal>
#include <cstdlib>
#include <vector>

#include <fmt/format.h>

#include <userver/components/component_context.hpp>
#include <userver/engine/deadline.hpp>
#include <userver/formats/json/serialize.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/logging/log.hpp>
#include <userver/storages/postgres/io/json_types.hpp>
#include <userver/urabbitmq/admin_channel.hpp>
#include <userver/urabbitmq/component.hpp>
#include <userver/utils/datetime.hpp>
#include <userver/utils/rand.hpp>

namespace ticketing {

namespace {

namespace rmq = us::urabbitmq;
namespace json = us::formats::json;

constexpr int kWaitSeconds[] = {1, 5, 25};
constexpr int kMaxAttempts = 3;

us::engine::Deadline Soon() { return us::engine::Deadline::FromDuration(std::chrono::seconds{5}); }

json::Value Header(const std::string& value) { return json::ValueBuilder{value}.ExtractValue(); }
json::Value Header(std::int64_t value) { return json::ValueBuilder{value}.ExtractValue(); }

std::int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               us::utils::datetime::Now().time_since_epoch()
    )
        .count();
}

// Очереди и routing key, которые в них попадают. Одно место на весь проект.
struct QueueSpec {
    std::string_view name;
    std::vector<std::string_view> bindings;
};

const std::vector<QueueSpec>& Queues() {
    static const std::vector<QueueSpec> queues{
        {kPaymentsQueue, {"payments.charge.requested", "payments.refund.requested"}},
        {kBookingQueue,
         {"payments.payment.received", "payments.payment.failed", "payments.refund.issued",
          "events.event.published", "booking.offer.hold", "booking.handoff.release", "waitlist.offer.accepted",
          "booking.annul.done", "booking.annul.rejected"}},
        {kEventsQueue, {"booking.quota.set", "booking.sales.opened", "booking.sales.closed"}},
        {kWaitlistQueue,
         {"waitlist.seats.handed", "waitlist.offer.held", "waitlist.offer.rejected", "booking.sales.opened",
          "booking.sales.closed", "booking.booking.expired"}},
        {kTicketingQueue, {"booking.booking.confirmed", "ticketing.annul.requested"}},
        {kNotificationsQueue, {"waitlist.offer.created", "waitlist.offer.expired", "ticketing.ticket.issued"}},
    };
    return queues;
}

}  // namespace

Message ParseMessage(const std::string& body) {
    try {
        const auto doc = json::FromString(body);
        if (doc["schema_version"].As<int>() != 1) {
            throw PermanentError("unsupported schema_version");
        }
        return Message{
            doc["message_id"].As<std::string>(),
            doc["type"].As<std::string>(),
            doc["aggregate_id"].As<std::string>(),
            doc["aggregate_version"].As<std::int64_t>(0),
            doc["payload"],
            body,
        };
    } catch (const json::Exception& e) {
        throw PermanentError(fmt::format("invalid message: {}", e.what()));
    }
}

bool MarkProcessed(us::storages::postgres::Transaction& trx, std::string_view schema, const std::string& message_id) {
    const auto fresh = trx.Execute(
        us::storages::postgres::Query{fmt::format(
            "INSERT INTO {}.inbox (message_id) VALUES ($1::uuid) ON CONFLICT DO NOTHING RETURNING 1", schema
        )},
        message_id
    );
    return !fresh.IsEmpty();
}

bool Enabled(const char* env_name) {
    const char* value = std::getenv(env_name);
    return value == nullptr || std::string_view{value} != "off";
}

void ChaosPoint(std::string_view where) {
    static const double probability = [] {
        const char* value = std::getenv("CHAOS_PROBABILITY");
        return value ? std::atof(value) : 0.0;
    }();
    if (probability > 0 && us::utils::RandRange(0.0, 1.0) < probability) {
        fmt::print(stderr, "CHAOS: process killed at {}\n", where);
        std::fflush(stderr);
        std::raise(SIGKILL);
    }
}

void PutOutbox(
    us::storages::postgres::Transaction& trx,
    std::string_view schema,
    std::string_view routing_key,
    std::string_view type,
    const std::string& aggregate_id,
    std::int64_t aggregate_version,
    const json::Value& payload
) {
    const auto sql = fmt::format(
        "INSERT INTO {}.outbox (message_id, routing_key, aggregate_id, body) "
        "SELECT m.id, $1, $2::uuid, jsonb_build_object("
        "  'message_id', m.id, 'type', $3::text, 'schema_version', 1,"
        "  'aggregate_id', $2::text, 'aggregate_version', $4::bigint,"
        "  'occurred_at', now(), 'payload', $5::jsonb) "
        "FROM (SELECT gen_random_uuid() AS id) m",
        schema
    );
    trx.Execute(
        us::storages::postgres::Query{sql}, std::string{routing_key}, aggregate_id, std::string{type},
        aggregate_version, payload
    );
}

Topology::Topology(
    const us::components::ComponentConfig& config,
    const us::components::ComponentContext& context
)
    : ComponentBase(config, context),
      client_(context.FindComponent<us::components::RabbitMQ>("rabbit").GetClient()) {
    auto admin = client_->GetAdminChannel(Soon());
    const rmq::Exchange exchange{std::string{kExchange}};
    const auto durable = rmq::Queue::Flags::kDurable;
    admin.DeclareExchange(exchange, rmq::Exchange::Type::kTopic, rmq::Exchange::Flags::kDurable, Soon());

    for (const auto& spec : Queues()) {
        const std::string queue{spec.name};
        const auto dlq = queue + ".dlq";
        admin.DeclareQueue(rmq::Queue{dlq}, durable, Soon());
        // DLQ уровня брокера: страхует reject без requeue и переполнение.
        admin.DeclareQueue(
            rmq::Queue{queue}, durable,
            {{"x-dead-letter-exchange", Header(std::string{})}, {"x-dead-letter-routing-key", Header(dlq)}},
            Soon()
        );
        // Одна очередь ожидания на одну паузу: TTL проверяется только у головы.
        for (const int seconds : kWaitSeconds) {
            admin.DeclareQueue(
                rmq::Queue{fmt::format("{}.wait.{}s", queue, seconds)}, durable,
                {{"x-message-ttl", Header(std::int64_t{seconds} * 1000)},
                 {"x-dead-letter-exchange", Header(std::string{})},
                 {"x-dead-letter-routing-key", Header(queue)}},
                Soon()
            );
        }
    }

    for (const auto& spec : Queues()) {
        for (const auto binding : spec.bindings) {
            admin.BindQueue(exchange, rmq::Queue{std::string{spec.name}}, std::string{binding}, Soon());
        }
    }

    // Копия всех сообщений для разбора. Ограничена по длине.
    const rmq::Queue audit{std::string{kAuditQueue}};
    admin.DeclareQueue(audit, durable, {{"x-max-length", Header(std::int64_t{10000})}}, Soon());
    admin.BindQueue(exchange, audit, "#", Soon());
}

ReliableConsumer::ReliableConsumer(
    const us::components::ComponentConfig& config,
    const us::components::ComponentContext& context,
    std::string_view queue
)
    : ConsumerComponentBase(config, context),
      client_(context.FindComponent<Topology>().GetClient()),
      queue_(queue) {}

void ReliableConsumer::Process(rmq::ConsumedMessage consumed) {
    auto headers = consumed.headers;
    const auto header_int = [&headers](const std::string& name, std::int64_t fallback) {
        const auto it = headers.find(name);
        return it == headers.end() ? fallback : it->second.As<std::int64_t>(fallback);
    };
    const auto attempt = header_int("x-attempt", 0);
    headers.try_emplace("x-first-attempt-at", Header(NowMs()));
    headers.try_emplace("x-original-routing-key", Header(consumed.metadata.routingKey));

    // Копия уходит с publisher confirm. Если публикация не удалась, исключение
    // вернёт оригинал в очередь, и сообщение не потеряется.
    const auto forward = [&](const std::string& target) {
        rmq::Envelope envelope{consumed.message, rmq::MessageType::kPersistent, {}, {}, {}, headers};
        client_->PublishReliable(rmq::Exchange{std::string{}}, target, envelope, Soon());
    };
    const auto dead_letter = [&](const std::string& error_class, const std::string& error) {
        headers.insert_or_assign("x-error-class", Header(error_class));
        headers.insert_or_assign("x-error", Header(error));
        headers.insert_or_assign("x-attempts", Header(attempt + 1));
        headers.insert_or_assign("x-dead-at", Header(NowMs()));
        headers.insert_or_assign("x-service", Header(queue_.substr(0, queue_.find('.'))));
        forward(queue_ + ".dlq");
        LOG_ERROR() << "message sent to DLQ, class=" << error_class << ", error=" << error;
    };

    try {
        Handle(ParseMessage(consumed.message));
        ChaosPoint("consumer: after commit, before ack");
    } catch (const PermanentError& e) {
        dead_letter("PermanentError", e.what());
    } catch (const BusyError& e) {
        // Ждём окончания чужой аренды. Это не ошибка, попытки не тратим.
        forward(queue_ + ".wait.1s");
    } catch (const std::exception& e) {
        if (attempt >= kMaxAttempts) {
            dead_letter("RetriesExhausted", e.what());
            return;
        }
        headers.insert_or_assign("x-attempt", Header(attempt + 1));
        forward(fmt::format("{}.wait.{}s", queue_, kWaitSeconds[attempt]));
        LOG_WARNING() << "temporary error, retry " << attempt + 1 << ": " << e.what();
    }
}

}  // namespace ticketing
