// Payments: получает команды на списание и возврат, ходит к платёжному
// провайдеру с ключом идемпотентности, результат кладёт в свой outbox.

#include <fmt/format.h>

#include <userver/clients/dns/component.hpp>
#include <userver/clients/http/client.hpp>
#include <userver/clients/http/component.hpp>
#include <userver/clients/http/component_list.hpp>
#include <userver/components/component_context.hpp>
#include <userver/components/minimal_server_component_list.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/formats/json/serialize.hpp>
#include <userver/http/predefined_header.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/component.hpp>
#include <userver/storages/secdist/component.hpp>
#include <userver/storages/secdist/provider_component.hpp>
#include <userver/testsuite/testsuite_support.hpp>
#include <userver/urabbitmq/component.hpp>
#include <userver/utils/daemon_run.hpp>
#include <userver/yaml_config/merge_schemas.hpp>

#include "common/http.hpp"
#include "common/messaging.hpp"

namespace ticketing {

namespace pg = us::storages::postgres;
namespace json = us::formats::json;

constexpr us::http::headers::PredefinedHeader kContentType{"Content-Type"};
constexpr us::http::headers::PredefinedHeader kIdempotencyKey{"Idempotency-Key"};

class PaymentsConsumer final : public ReliableConsumer {
public:
    static constexpr std::string_view kName = "payments-consumer";

    PaymentsConsumer(
        const us::components::ComponentConfig& config,
        const us::components::ComponentContext& context
    )
        : ReliableConsumer(config, context, kPaymentsQueue),
          pg_(context.FindComponent<us::components::Postgres>("postgres-db").GetCluster()),
          http_(context.FindComponent<us::components::HttpClient>().GetHttpClient()),
          gateway_url_(config["gateway_url"].As<std::string>()) {}

    static us::yaml_config::Schema GetStaticConfigSchema() {
        return us::yaml_config::MergeSchemas<us::urabbitmq::ConsumerComponentBase>(R"(
type: object
description: payments commands consumer
additionalProperties: false
properties:
    gateway_url:
        type: string
        description: base URL of the payment provider
)");
    }

private:
    struct Command {
        std::string payment_id;
        std::string booking_id;
        std::int64_t amount{};
    };

    void Handle(const Message& message) override {
        Command command;
        bool refund = false;
        try {
            command.payment_id = message.payload["payment_id"].As<std::string>();
            command.booking_id = message.payload["booking_id"].As<std::string>();
            command.amount = message.payload["amount"].As<std::int64_t>();
        } catch (const json::Exception& e) {
            throw PermanentError(e.what());
        }
        // Битые идентификаторы — нарушение контракта: сразу DLQ, до вызова провайдера.
        if (!IsUuid(message.message_id) || !IsUuid(command.payment_id) || !IsUuid(command.booking_id)) {
            throw PermanentError("message_id, payment_id and booking_id must be UUIDs");
        }
        if (message.type == "RefundRequested") {
            refund = true;
        } else if (message.type != "PaymentRequested") {
            throw PermanentError("unknown message type " + message.type);
        }
        if (command.amount <= 0) throw PermanentError("amount must be positive");

        if (!Claim(message.message_id, command, refund)) return;

        bool succeeded = false;
        try {
            succeeded = CallProvider(command, refund);
        } catch (...) {
            // Эффект не подтверждён: отпускаем аренду, чтобы повтор или redrive
            // из DLQ не ждали её окончания. Повтор безопасен благодаря ключу.
            pg_->Execute(
                pg::ClusterHostType::kMaster,
                "UPDATE payments.inbox SET locked_until = clock_timestamp() "
                "WHERE message_id = $1::uuid AND status = 'IN_PROGRESS'",
                message.message_id
            );
            throw;
        }
        ChaosPoint("payments: provider called, not committed");
        Finish(message.message_id, command, refund, succeeded);
    }

    /// Атомарно захватывает право на обработку. false: уже обработано.
    bool Claim(const std::string& message_id, const Command& command, bool refund) {
        auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
        const auto claimed = trx.Execute(
            "INSERT INTO payments.inbox AS i (message_id, status, locked_until) "
            "VALUES ($1::uuid, 'IN_PROGRESS', clock_timestamp() + interval '3 seconds') "
            "ON CONFLICT (message_id) DO UPDATE SET locked_until = EXCLUDED.locked_until "
            "WHERE i.status = 'IN_PROGRESS' AND i.locked_until < clock_timestamp() "
            "RETURNING 1",
            message_id
        );
        if (claimed.IsEmpty()) {
            const auto status = trx.Execute(
                "SELECT status FROM payments.inbox WHERE message_id = $1::uuid", message_id
            );
            if (status.AsSingleRow<std::string>() == "DONE") return false;
            throw BusyError("message is being processed");
        }
        if (!refund) {
            const auto created = trx.Execute(
                "INSERT INTO payments.payments (payment_id, booking_id, amount, status) "
                "VALUES ($1::uuid, $2::uuid, $3, 'PENDING') ON CONFLICT DO NOTHING RETURNING 1",
                command.payment_id, command.booking_id, command.amount
            );
            if (!created.IsEmpty()) {
                PutOutbox(trx, "payments", "payments.payment.started", "PaymentStarted",
                          command.booking_id, 1, Payload(command));
            }
        }
        trx.Commit();
        return true;
    }

    /// true: деньги списаны или возвращены, false: провайдер отказал (бизнес-результат).
    bool CallProvider(const Command& command, bool refund) {
        const std::string operation = refund ? "refund" : "charge";
        json::ValueBuilder body = Payload(command);
        body["kind"] = operation;

        us::clients::http::Headers headers;
        headers[kContentType] = "application/json";
        // Ключ строится из бизнес-действия, поэтому не меняется при повторах и
        // redrive. IDEMPOTENCY_KEY=off убирает защиту (для хаос-теста).
        if (Enabled("IDEMPOTENCY_KEY")) {
            headers[kIdempotencyKey] = fmt::format("{}:{}", operation, command.payment_id);
        }
        const auto response = http_.CreateRequest()
                                  .post(gateway_url_ + "/operations", json::ToString(body.ExtractValue()))
                                  .headers(headers)
                                  .timeout(std::chrono::seconds{2})
                                  .perform();
        const auto status = static_cast<int>(response->status_code());
        if (status == 200) return true;
        if (status == 402) return false;
        if (status == 429 || status >= 500) {
            throw std::runtime_error(fmt::format("provider temporarily unavailable: {}", status));
        }
        throw PermanentError(fmt::format("provider rejected the request: {}", status));
    }

    void Finish(const std::string& message_id, const Command& command, bool refund, bool succeeded) {
        auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
        const auto done = trx.Execute(
            "UPDATE payments.inbox SET status = 'DONE' "
            "WHERE message_id = $1::uuid AND status = 'IN_PROGRESS' RETURNING 1",
            message_id
        );
        if (done.IsEmpty()) return;  // аренду перехватили и уже довели до конца

        if (refund) {
            // Отказ в возврате требует человека: деньги списаны, а вернуть нельзя.
            if (!succeeded) throw PermanentError("provider declined the refund");
            trx.Execute(
                "INSERT INTO payments.refunds (payment_id, amount) VALUES ($1::uuid, $2) ON CONFLICT DO NOTHING",
                command.payment_id, command.amount
            );
            PutOutbox(trx, "payments", "payments.refund.issued", "RefundIssued", command.booking_id, 3,
                      Payload(command));
        } else {
            trx.Execute(
                "UPDATE payments.payments SET status = $2 WHERE payment_id = $1::uuid",
                command.payment_id, std::string{succeeded ? "SUCCEEDED" : "FAILED"}
            );
            PutOutbox(
                trx, "payments", succeeded ? "payments.payment.received" : "payments.payment.failed",
                succeeded ? "PaymentReceived" : "PaymentFailed", command.booking_id, 2, Payload(command)
            );
        }
        trx.Commit();
    }

    static json::Value Payload(const Command& command) {
        json::ValueBuilder payload;
        payload["payment_id"] = command.payment_id;
        payload["booking_id"] = command.booking_id;
        payload["amount"] = command.amount;
        payload["currency"] = "RUB";
        return payload.ExtractValue();
    }

    pg::ClusterPtr pg_;
    us::clients::http::Client& http_;
    const std::string gateway_url_;
};

}  // namespace ticketing

int main(int argc, char* argv[]) {
    namespace us = userver;
    const auto components = us::components::MinimalServerComponentList()
                                .Append<us::clients::dns::Component>()
                                .Append<us::components::TestsuiteSupport>()
                                .AppendComponentList(us::clients::http::ComponentList())
                                .Append<us::components::Secdist>()
                                .Append<us::components::DefaultSecdistProvider>()
                                .Append<us::components::Postgres>("postgres-db")
                                .Append<us::components::RabbitMQ>("rabbit")
                                .Append<ticketing::Topology>()
                                .Append<ticketing::PaymentsConsumer>();
    return us::utils::DaemonMain(argc, argv, components);
}
