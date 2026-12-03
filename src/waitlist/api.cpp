#include "waitlist/api.hpp"

#include <optional>

#include <fmt/format.h>

#include <userver/components/component_context.hpp>
#include <userver/formats/json/serialize.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/server/http/http_method.hpp>
#include <userver/server/http/http_request.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/component.hpp>
#include <userver/storages/postgres/io/json_types.hpp>
#include <userver/storages/postgres/io/optional.hpp>

#include "common/messaging.hpp"
#include "waitlist/logic.hpp"

namespace ticketing {

namespace {

namespace pg = us::storages::postgres;
namespace json = us::formats::json;
using us::server::http::HttpRequest;

constexpr std::string_view kUserHeader = "X-User-Id";

pg::ClusterPtr Cluster(const us::components::ComponentContext& context) {
    return context.FindComponent<us::components::Postgres>("postgres-db").GetCluster();
}

// Место в очереди: сколько WAITING стоит не позже заявки (1 — первая).
// 0: заявка уже не ждёт (предложение получено или очередь пройдена).
constexpr std::string_view kPosition =
    "CASE WHEN e.state = 'WAITING' THEN (SELECT count(*) FROM waitlist.entries w "
    "  WHERE w.event_id = e.event_id AND w.section = e.section AND w.state = 'WAITING' "
    "    AND (w.joined_at, w.entry_id) <= (e.joined_at, e.entry_id)) ELSE 0 END";

}  // namespace

// ---------- /waitlist/entries ----------

EntriesHandler::EntriesHandler(
    const us::components::ComponentConfig& config,
    const us::components::ComponentContext& context
)
    : JsonHandler(config, context), pg_(Cluster(context)) {}

Reply EntriesHandler::Handle(const HttpRequest& request) const {
    const auto& user_id = request.GetHeader(kUserHeader);
    if (user_id.empty()) return Error(HttpStatus::kUnauthorized, "X-User-Id is required");
    if (request.GetMethod() == us::server::http::HttpMethod::kPost) return Join(request, user_id);
    return List(user_id);
}

Reply EntriesHandler::Join(const HttpRequest& request, const std::string& user_id) const {
    const auto& key = request.GetHeader("Idempotency-Key");
    if (key.empty()) return Error(HttpStatus::kBadRequest, "Idempotency-Key is required");

    const auto body = json::FromString(request.RequestBody());
    const auto event_id = body["event_id"].As<std::string>("");
    if (!IsUuid(event_id)) return Error(HttpStatus::kBadRequest, "event_id must be a UUID");
    const auto section = body["section"].As<std::string>("");
    if (section.empty()) return Error(HttpStatus::kBadRequest, "section is required");
    const auto seats_value = body["seats"];
    if (!seats_value.IsInt() || seats_value.As<int>() < 1 || seats_value.As<int>() > 6) {
        return Error(HttpStatus::kBadRequest, "seats must be an integer from 1 to 6");
    }
    const int seats = seats_value.As<int>();

    auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
    const auto reply = Idempotent(
        trx, waitlist::kSchema, user_id, "join", key, fmt::format("{}|{}|{}", event_id, section, seats),
        [&](pg::Transaction& tx) {
            // Порядок блокировок: queues -> entries -> offers -> pool.
            const auto closed = waitlist::LockQueue(tx, event_id, section);
            if (!closed || *closed) return Error(HttpStatus::kConflict, "waitlist is not open for this section");

            const auto joined = tx.Execute(
                "INSERT INTO waitlist.entries (event_id, section, user_id, seats) "
                "VALUES ($1::uuid, $2, $3, $4) "
                "ON CONFLICT (event_id, section, user_id) WHERE state IN ('WAITING', 'OFFERED') DO NOTHING "
                "RETURNING entry_id::text, jsonb_build_object('entry_id', entry_id, 'event_id', event_id, "
                "  'section', section, 'user_id', user_id, 'seats', seats, 'joined_at', joined_at)",
                event_id, section, user_id, seats
            );
            if (joined.IsEmpty()) {
                return Error(HttpStatus::kConflict, "user already has an active entry in this waitlist");
            }
            const auto entry_id = joined[0][0].As<std::string>();
            PutOutbox(tx, waitlist::kSchema, "waitlist.entry.joined", "WaitlistJoined", event_id, 1,
                      joined[0][1].As<json::Value>());

            // В пуле уже могут ждать места (например, первая заявка ушла).
            waitlist::Allocate(tx, event_id, section, false);

            const auto created = tx.Execute(
                pg::Query{fmt::format(
                    "SELECT jsonb_build_object('entry_id', e.entry_id, 'state', e.state, "
                    "  'joined_at', e.joined_at, 'position', {})::text "
                    "FROM waitlist.entries e WHERE e.entry_id = $1::uuid",
                    kPosition
                )},
                entry_id
            );
            return Reply{HttpStatus::kCreated, created.AsSingleRow<std::string>()};
        }
    );
    trx.Commit();
    ChaosPoint("waitlist api: joined, not answered");
    return reply;
}

Reply EntriesHandler::List(const std::string& user_id) const {
    // Текущее предложение: последнее неотклонённое (отклонённое удержание
    // возвращает заявку в WAITING, его показывать незачем).
    const auto rows = pg_->Execute(
        pg::ClusterHostType::kMaster,
        pg::Query{fmt::format(
            "SELECT jsonb_build_object('items', coalesce(jsonb_agg(t.item ORDER BY t.joined_at DESC, "
            "  t.entry_id DESC), '[]'::jsonb))::text FROM ("
            "  SELECT e.joined_at, e.entry_id, jsonb_build_object("
            "    'entry_id', e.entry_id, 'event_id', e.event_id, 'section', e.section, 'seats', e.seats, "
            "    'state', e.state, 'joined_at', e.joined_at, 'position', {}, "
            "    'offer', (SELECT jsonb_build_object('offer_id', o.offer_id, 'status', o.status, "
            "                'booking_id', o.booking_id, 'seat_ids', to_jsonb(o.seat_ids), "
            "                'expires_at', o.expires_at, 'created_at', o.created_at) "
            "              FROM waitlist.offers o WHERE o.entry_id = e.entry_id AND o.status <> 'REJECTED' "
            "              ORDER BY o.created_at DESC LIMIT 1)) AS item "
            "  FROM waitlist.entries e WHERE e.user_id = $1 "
            "  ORDER BY e.joined_at DESC, e.entry_id DESC LIMIT 100) t",
            kPosition
        )},
        user_id
    );
    return {HttpStatus::kOk, rows.AsSingleRow<std::string>()};
}

// ---------- /waitlist/offers ----------

OffersHandler::OffersHandler(
    const us::components::ComponentConfig& config,
    const us::components::ComponentContext& context
)
    : JsonHandler(config, context), pg_(Cluster(context)) {}

Reply OffersHandler::Handle(const HttpRequest& request) const {
    const auto& user_id = request.GetHeader(kUserHeader);
    if (user_id.empty()) return Error(HttpStatus::kUnauthorized, "X-User-Id is required");
    const auto rows = pg_->Execute(
        pg::ClusterHostType::kMaster,
        "SELECT jsonb_build_object('items', coalesce(jsonb_agg(t.item ORDER BY t.created_at DESC, "
        "  t.offer_id DESC), '[]'::jsonb))::text FROM ("
        "  SELECT o.created_at, o.offer_id, jsonb_build_object("
        "    'offer_id', o.offer_id, 'entry_id', o.entry_id, 'event_id', o.event_id, "
        "    'section', o.section, 'seat_ids', to_jsonb(o.seat_ids), 'booking_id', o.booking_id, "
        "    'status', o.status, 'expires_at', o.expires_at, 'created_at', o.created_at) AS item "
        "  FROM waitlist.offers o WHERE o.user_id = $1 "
        "  ORDER BY o.created_at DESC, o.offer_id DESC LIMIT 100) t",
        user_id
    );
    return {HttpStatus::kOk, rows.AsSingleRow<std::string>()};
}

// ---------- /waitlist/offers/{id}/accept ----------

AcceptHandler::AcceptHandler(
    const us::components::ComponentConfig& config,
    const us::components::ComponentContext& context
)
    : JsonHandler(config, context), pg_(Cluster(context)) {}

Reply AcceptHandler::Handle(const HttpRequest& request) const {
    const auto& user_id = request.GetHeader(kUserHeader);
    if (user_id.empty()) return Error(HttpStatus::kUnauthorized, "X-User-Id is required");
    const auto& id = request.GetPathArg("id");
    if (!IsUuid(id)) return Error(HttpStatus::kBadRequest, "offer id must be a UUID");

    auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
    // Чужое предложение неотличимо от несуществующего.
    const auto found = trx.Execute(
        "SELECT offer_id::text, event_id::text, section, entry_id::text FROM waitlist.offers "
        "WHERE offer_id = $1::uuid AND user_id = $2",
        id, user_id
    );
    if (found.IsEmpty()) return Error(HttpStatus::kNotFound, "offer not found");
    const auto offer_id = found[0]["offer_id"].As<std::string>();
    const auto event_id = found[0]["event_id"].As<std::string>();
    const auto entry_id = found[0]["entry_id"].As<std::string>();

    // Порядок блокировок: queues -> entries -> offers.
    const auto closed = waitlist::LockQueue(trx, event_id, found[0]["section"].As<std::string>());
    trx.Execute("SELECT 1 FROM waitlist.entries WHERE entry_id = $1::uuid FOR UPDATE", entry_id);
    const auto locked = trx.Execute(
        "SELECT status, booking_id::text AS booking_id, "
        "  coalesce(expires_at <= clock_timestamp(), true) AS expired "
        "FROM waitlist.offers WHERE offer_id = $1::uuid FOR UPDATE",
        offer_id
    );
    const auto status = locked[0]["status"].As<std::string>();
    const auto booking_id = locked[0]["booking_id"].As<std::optional<std::string>>();

    const auto accepted = [&] {
        json::ValueBuilder body;
        body["offer_id"] = offer_id;
        body["booking_id"] = booking_id.value_or("");
        body["status"] = "ACCEPTED";
        return Json(HttpStatus::kAccepted, body.ExtractValue());
    };
    if (status == "ACCEPTED") return accepted();  // повтор: тот же ответ, нового события нет
    if (status != "OFFERED" || locked[0]["expired"].As<bool>() || closed.value_or(true)) {
        return Error(HttpStatus::kConflict, "offer cannot be accepted");
    }

    const auto payload = trx.Execute(
        "UPDATE waitlist.offers SET status = 'ACCEPTED' WHERE offer_id = $1::uuid "
        "RETURNING jsonb_build_object('offer_id', offer_id, 'entry_id', entry_id, "
        "  'booking_id', booking_id, 'user_id', user_id, 'event_id', event_id)",
        offer_id
    );
    trx.Execute("UPDATE waitlist.entries SET state = 'ACCEPTED' WHERE entry_id = $1::uuid", entry_id);
    PutOutbox(trx, waitlist::kSchema, "waitlist.offer.accepted", "WaitlistOfferAccepted", event_id, 1,
              payload.AsSingleRow<json::Value>());
    trx.Commit();
    ChaosPoint("waitlist api: accepted, not answered");
    return accepted();
}

}  // namespace ticketing
