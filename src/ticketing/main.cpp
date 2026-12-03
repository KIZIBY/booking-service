// Ticketing: выпуск билетов по оплаченной брони, аннулирование при возврате,
// проход по QR-токену. Все три действия идут под блокировкой ворот брони.
// GATE_LOCK=off снимает эту блокировку (для хаос-теста): проход и возврат
// по одной брони могут случиться оба.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <vector>

#include <fmt/format.h>

#include <userver/clients/dns/component.hpp>
#include <userver/components/component_context.hpp>
#include <userver/components/minimal_server_component_list.hpp>
#include <userver/crypto/hash.hpp>
#include <userver/engine/sleep.hpp>
#include <userver/formats/json/serialize.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/logging/log.hpp>
#include <userver/server/http/http_request.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/component.hpp>
#include <userver/storages/postgres/io/array_types.hpp>
#include <userver/storages/postgres/io/json_types.hpp>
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

namespace {

// Без блокировки ворот проход решает по прочитанному, а пишет позже. В жизни
// между ними открывается турникет. Окно растянуто, чтобы гонку с возвратом
// (он идёт через Booking, relay и брокер) было видно в хаос-тесте.
constexpr std::chrono::seconds kUnlockedWindow{2};

// Поле-UUID из payload. Нет поля или не UUID: нарушение контракта.
std::string UuidField(const json::Value& payload, std::string_view field) {
    std::string value;
    try {
        value = payload[field].As<std::string>();
    } catch (const json::Exception& e) {
        throw PermanentError(fmt::format("{}: {}", field, e.what()));
    }
    if (!IsUuid(value)) throw PermanentError(fmt::format("{} must be a UUID", field));
    return value;
}

json::Value CheckInReply(std::string_view result, std::string_view field, const std::string& value) {
    json::ValueBuilder body;
    body["result"] = std::string{result};
    body[std::string{field}] = value;
    return body.ExtractValue();
}

}  // namespace

/// Билеты, ворота брони и проходы.
class Tickets final : public us::components::ComponentBase {
public:
    static constexpr std::string_view kName = "tickets";

    Tickets(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : ComponentBase(config, context),
          pg_(context.FindComponent<us::components::Postgres>("postgres-db").GetCluster()),
          secret_(Secret()),
          gate_lock_(Enabled("GATE_LOCK")) {
        if (!gate_lock_) LOG_WARNING() << "GATE_LOCK=off: booking gates are read without FOR UPDATE";
    }

    // ---------- Сообщения Booking ----------

    void OnBookingConfirmed(const Message& message) {
        const auto booking_id = UuidField(message.payload, "booking_id");
        const auto event_id = UuidField(message.payload, "event_id");
        std::string user_id;
        std::vector<std::string> seat_ids;
        try {
            user_id = message.payload["user_id"].As<std::string>();
            seat_ids = message.payload["seat_ids"].As<std::vector<std::string>>();
        } catch (const json::Exception& e) {
            throw PermanentError(e.what());
        }
        if (user_id.empty()) throw PermanentError("user_id is empty");
        if (seat_ids.empty()) throw PermanentError("confirmed booking without seats");
        for (const auto& seat : seat_ids) {
            if (!IsUuid(seat)) throw PermanentError("seat_id must be a UUID");
        }
        std::sort(seat_ids.begin(), seat_ids.end());
        seat_ids.erase(std::unique(seat_ids.begin(), seat_ids.end()), seat_ids.end());

        auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
        if (!MarkProcessed(trx, "ticketing", message.message_id)) {
            trx.Rollback();
            return;  // дубль
        }
        // Запоздалый выпуск не отменяет запрет: аннулированной брони билетов нет.
        if (LockGate(trx, booking_id, event_id).annulled) {
            trx.Commit();
            return;
        }

        // Токен зависит от ticket_id, поэтому идентификаторы нужны до вставки.
        const auto ticket_ids =
            trx.Execute(
                   "SELECT gen_random_uuid()::text FROM generate_series(1, $1)", static_cast<int>(seat_ids.size())
            )
                .AsContainer<std::vector<std::string>>();
        std::vector<std::string> hashes;
        hashes.reserve(ticket_ids.size());
        for (const auto& ticket_id : ticket_ids) hashes.push_back(us::crypto::hash::Sha256(Token(ticket_id)));

        const auto created = trx.Execute(
            "INSERT INTO ticketing.tickets (ticket_id, booking_id, seat_id, event_id, user_id, token_hash) "
            "SELECT t.ticket_id, $1::uuid, t.seat_id, $2::uuid, $3, t.token_hash "
            "FROM unnest($4::uuid[], $5::uuid[], $6::text[]) AS t(ticket_id, seat_id, token_hash) "
            "ON CONFLICT (booking_id, seat_id) DO NOTHING RETURNING 1",
            booking_id, event_id, user_id, ticket_ids, seat_ids, hashes
        );
        // Повторный выпуск ничего не создал: уведомление уже ушло.
        // Новые билеты все в версии 1, она и уходит в aggregate_version.
        if (!created.IsEmpty()) {
            json::ValueBuilder payload;
            payload["booking_id"] = booking_id;
            payload["event_id"] = event_id;
            payload["user_id"] = user_id;
            payload["tickets"] = trx.Execute(
                                        "SELECT jsonb_agg(jsonb_build_object('ticket_id', ticket_id, "
                                        "'seat_id', seat_id) ORDER BY seat_id) "
                                        "FROM ticketing.tickets WHERE booking_id = $1::uuid",
                                        booking_id
            )
                                     .AsSingleRow<json::Value>();
            PutOutbox(trx, "ticketing", "ticketing.ticket.issued", "TicketIssued", booking_id, 1,
                      payload.ExtractValue());
        }
        trx.Commit();
    }

    void OnAnnulRequested(const Message& message) {
        const auto cancellation_id = UuidField(message.payload, "cancellation_id");
        const auto booking_id = UuidField(message.payload, "booking_id");
        const auto event_id = UuidField(message.payload, "event_id");

        auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
        if (!MarkProcessed(trx, "ticketing", message.message_id)) {
            trx.Rollback();
            return;  // дубль
        }
        // Ворота создаются и тогда, когда билеты ещё не выпущены: выпуск,
        // пришедший позже, увидит ANNULLED и ничего не создаст.
        const auto gate = LockGate(trx, booking_id, event_id);

        json::ValueBuilder payload;
        payload["cancellation_id"] = cancellation_id;
        payload["booking_id"] = booking_id;
        if (gate.checked_in) {
            // Проход был раньше: возврат отклонён, бронь остаётся оплаченной.
            payload["reason"] = "checked in";
            PutOutbox(trx, "ticketing", "booking.annul.rejected", "TicketsAnnulRejected", booking_id, 1,
                      payload.ExtractValue());
        } else {
            // Повтор после ANNULLED даёт тот же ответ.
            trx.Execute(
                "UPDATE ticketing.booking_gates SET state = 'ANNULLED', updated_at = clock_timestamp() "
                "WHERE booking_id = $1::uuid AND state <> 'ANNULLED'",
                booking_id
            );
            trx.Execute(
                "UPDATE ticketing.tickets SET state = 'CANCELLED', version = version + 1 "
                "WHERE booking_id = $1::uuid AND state <> 'CANCELLED'",
                booking_id
            );
            PutOutbox(trx, "ticketing", "booking.annul.done", "TicketsAnnulled", booking_id, 1,
                      payload.ExtractValue());
        }
        trx.Commit();
    }

    // ---------- HTTP ----------

    /// Билеты брони владельца с токенами для QR. Токен пересчитывается.
    Reply List(const std::string& user_id, const std::string& booking_id) const {
        const auto rows = pg_->Execute(
            pg::ClusterHostType::kMaster,
            "SELECT ticket_id::text, seat_id::text, state FROM ticketing.tickets "
            "WHERE booking_id = $1::uuid AND user_id = $2 ORDER BY seat_id",
            booking_id, user_id
        );
        json::ValueBuilder items(us::formats::common::Type::kArray);
        for (const auto& row : rows) {
            const auto ticket_id = row["ticket_id"].As<std::string>();
            json::ValueBuilder item;
            item["ticket_id"] = ticket_id;
            item["seat_id"] = row["seat_id"].As<std::string>();
            item["state"] = row["state"].As<std::string>();
            item["token"] = Token(ticket_id);
            items.PushBack(item.ExtractValue());
        }
        return Json(HttpStatus::kOk, items.ExtractValue());
    }

    /// Проход. Одна транзакция: ворота брони, затем билет.
    Reply CheckIn(const std::string& token, const std::string& event_id) {
        auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
        const auto found = trx.Execute(
            "SELECT ticket_id::text, booking_id::text FROM ticketing.tickets WHERE token_hash = $1",
            us::crypto::hash::Sha256(token)
        );
        if (found.IsEmpty()) {
            trx.Rollback();
            return Json(HttpStatus::kNotFound, CheckInReply("rejected", "reason", "unknown token"));
        }
        const auto ticket_id = found[0]["ticket_id"].As<std::string>();
        const auto booking_id = found[0]["booking_id"].As<std::string>();

        // Та же блокировка, что при аннулировании: проход и возврат не пересекаются.
        const auto gate = ReadGate(trx, booking_id);
        // Билет меняют только под воротами брони, своя блокировка ему не нужна.
        const auto ticket = trx.Execute(
            "SELECT state, version, event_id::text AS event_id, event_id = $2::uuid AS same_event "
            "FROM ticketing.tickets WHERE ticket_id = $1::uuid",
            ticket_id, event_id
        );
        const auto state = ticket[0]["state"].As<std::string>();
        const auto version = ticket[0]["version"].As<std::int64_t>();
        const auto ticket_event = ticket[0]["event_id"].As<std::string>();

        std::string reason;
        if (gate.annulled || state == "CANCELLED") {
            reason = "cancelled";
        } else if (state == "USED") {
            reason = "already used";
        } else if (!ticket[0]["same_event"].As<bool>()) {
            reason = "wrong event";
        }

        if (!reason.empty()) {
            json::ValueBuilder payload;
            payload["ticket_id"] = ticket_id;
            payload["booking_id"] = booking_id;
            payload["event_id"] = ticket_event;
            payload["reason"] = reason;
            PutOutbox(trx, "ticketing", "ticketing.checkin.rejected", "CheckInRejected", ticket_id, version,
                      payload.ExtractValue());
            trx.Commit();
            return Json(HttpStatus::kConflict, CheckInReply("rejected", "reason", reason));
        }

        if (!gate_lock_) us::engine::InterruptibleSleepFor(kUnlockedWindow);
        // Ворота первыми, как при аннулировании: без блокировки порядок записей
        // тот же, и проход с аннулированием не встают в deadlock.
        trx.Execute(
            "UPDATE ticketing.booking_gates SET checked_in = true, updated_at = clock_timestamp() "
            "WHERE booking_id = $1::uuid",
            booking_id
        );
        const auto used_version =
            trx.Execute(
                   "UPDATE ticketing.tickets SET state = 'USED', version = version + 1 "
                   "WHERE ticket_id = $1::uuid RETURNING version",
                   ticket_id
            )
                .AsSingleRow<std::int64_t>();
        const auto payload =
            trx.Execute(
                   "INSERT INTO ticketing.checkins (ticket_id, booking_id) VALUES ($1::uuid, $2::uuid) "
                   "RETURNING jsonb_build_object('ticket_id', ticket_id, 'booking_id', booking_id, "
                   "'event_id', $3::uuid, 'checked_in_at', checked_in_at)",
                   ticket_id, booking_id, ticket_event
            )
                .AsSingleRow<json::Value>();
        PutOutbox(
            trx, "ticketing", "ticketing.checkin.accepted", "AttendeeCheckedIn", ticket_id, used_version, payload
        );
        trx.Commit();
        ChaosPoint("ticketing: checked in, before reply");
        return Json(HttpStatus::kOk, CheckInReply("accepted", "ticket_id", ticket_id));
    }

private:
    struct Gate {
        bool annulled{false};
        bool checked_in{false};
    };

    /// Создаёт ворота брони при отсутствии и блокирует их до конца транзакции.
    Gate LockGate(pg::Transaction& trx, const std::string& booking_id, const std::string& event_id) const {
        trx.Execute(
            "INSERT INTO ticketing.booking_gates (booking_id, event_id) VALUES ($1::uuid, $2::uuid) "
            "ON CONFLICT DO NOTHING",
            booking_id, event_id
        );
        return ReadGate(trx, booking_id);
    }

    /// Ворота брони под FOR UPDATE. С GATE_LOCK=off простое чтение: решение
    /// принимается по снимку, и параллельный проход или возврат его не ждёт.
    Gate ReadGate(pg::Transaction& trx, const std::string& booking_id) const {
        const auto row = trx.Execute(
            gate_lock_ ? "SELECT state = 'ANNULLED' AS annulled, checked_in FROM ticketing.booking_gates "
                         "WHERE booking_id = $1::uuid FOR UPDATE"
                       : "SELECT state = 'ANNULLED' AS annulled, checked_in FROM ticketing.booking_gates "
                         "WHERE booking_id = $1::uuid",
            booking_id
        );
        return {row[0]["annulled"].As<bool>(), row[0]["checked_in"].As<bool>()};
    }

    /// QR-токен: HMAC от ticket_id. По базе его не восстановить, без секрета не подделать.
    std::string Token(const std::string& ticket_id) const {
        return us::crypto::hash::HmacSha256(secret_, ticket_id);
    }

    static std::string Secret() {
        const char* value = std::getenv("TICKET_SECRET");
        // Без секрета токены можно было бы подобрать: лучше не стартовать.
        if (value == nullptr || *value == '\0') throw std::runtime_error("TICKET_SECRET is not set");
        return value;
    }

    pg::ClusterPtr pg_;
    const std::string secret_;
    const bool gate_lock_;
};

class TicketingConsumer final : public ReliableConsumer {
public:
    static constexpr std::string_view kName = "ticketing-consumer";

    TicketingConsumer(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : ReliableConsumer(config, context, kTicketingQueue), tickets_(context.FindComponent<Tickets>()) {}

private:
    void Handle(const Message& message) override {
        // Иначе MarkProcessed упадёт на ::uuid, и битое сообщение уйдёт в повторы.
        if (!IsUuid(message.message_id)) throw PermanentError("message_id must be a UUID");
        if (message.type == "BookingConfirmed") return tickets_.OnBookingConfirmed(message);
        if (message.type == "TicketsAnnulRequested") return tickets_.OnAnnulRequested(message);
        throw PermanentError("unknown message type " + message.type);
    }

    Tickets& tickets_;
};

/// GET /tickets?booking_id=
class TicketsHandler final : public JsonHandler {
public:
    static constexpr std::string_view kName = "handler-tickets";

    TicketsHandler(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : JsonHandler(config, context), tickets_(context.FindComponent<Tickets>()) {}

private:
    Reply Handle(const us::server::http::HttpRequest& request) const override {
        const auto& user = request.GetHeader("X-User-Id");
        if (user.empty()) return Error(HttpStatus::kUnauthorized, "X-User-Id is required");
        const auto& booking_id = request.GetArg("booking_id");
        if (!IsUuid(booking_id)) return Error(HttpStatus::kBadRequest, "booking_id must be a UUID");
        return tickets_.List(user, booking_id);
    }

    Tickets& tickets_;
};

/// POST /checkins {token, event_id}
class CheckinsHandler final : public JsonHandler {
public:
    static constexpr std::string_view kName = "handler-checkins";

    CheckinsHandler(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : JsonHandler(config, context), tickets_(context.FindComponent<Tickets>()) {}

private:
    Reply Handle(const us::server::http::HttpRequest& request) const override {
        const auto body = json::FromString(request.RequestBody());
        const auto token = body["token"].As<std::string>();
        const auto event_id = body["event_id"].As<std::string>();
        if (token.empty()) return Error(HttpStatus::kBadRequest, "token is required");
        if (!IsUuid(event_id)) return Error(HttpStatus::kBadRequest, "event_id must be a UUID");
        return tickets_.CheckIn(token, event_id);
    }

    Tickets& tickets_;
};

}  // namespace ticketing

int main(int argc, char* argv[]) {
    namespace us = userver;
    const auto components = us::components::MinimalServerComponentList()
                                .Append<us::clients::dns::Component>()
                                .Append<us::components::TestsuiteSupport>()
                                .Append<us::components::Secdist>()
                                .Append<us::components::DefaultSecdistProvider>()
                                .Append<us::components::Postgres>("postgres-db")
                                .Append<us::components::RabbitMQ>("rabbit")
                                .Append<ticketing::Topology>()
                                .Append<ticketing::Tickets>()
                                .Append<ticketing::TicketingConsumer>()
                                .Append<ticketing::TicketsHandler>()
                                .Append<ticketing::CheckinsHandler>();
    return us::utils::DaemonMain(argc, argv, components);
}
