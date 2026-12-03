// Events: мероприятия и шаблон зала. Публикация уходит в Booking через outbox,
// состояние продаж для каталога приходит обратно от Booking (проекция по версии).

#include <algorithm>
#include <cctype>
#include <charconv>
#include <limits>
#include <optional>
#include <set>

#include <fmt/format.h>

#include <userver/clients/dns/component.hpp>
#include <userver/components/component_context.hpp>
#include <userver/components/minimal_server_component_list.hpp>
#include <userver/formats/common/type.hpp>
#include <userver/formats/json/serialize.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/server/http/http_method.hpp>
#include <userver/server/http/http_request.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/component.hpp>
#include <userver/storages/postgres/io/json_types.hpp>
#include <userver/storages/secdist/component.hpp>
#include <userver/storages/secdist/provider_component.hpp>
#include <userver/testsuite/testsuite_support.hpp>
#include <userver/urabbitmq/component.hpp>
#include <userver/utils/daemon_run.hpp>

#include "common/http.hpp"
#include "common/messaging.hpp"

namespace ticketing {

namespace {

namespace pg = us::storages::postgres;
namespace json = us::formats::json;
using us::server::http::HttpMethod;
using us::server::http::HttpRequest;

constexpr std::string_view kSchema = "events";
constexpr int kDefaultLimit = 100;
constexpr int kMaxLimit = 500;

// Мероприятие целиком: одно представление для создания, чтения и публикации.
constexpr std::string_view kEventJson =
    "jsonb_build_object('event_id', event_id, 'organizer_id', organizer_id, 'title', title, "
    "'venue', venue, 'starts_at', starts_at, 'hall', hall, 'state', state, 'version', version, "
    "'capacity', capacity, 'quota', quota, 'sales_state', sales_state, 'created_at', created_at)::text";

// Payload EventPublished строго по контракту: Booking создаёт по нему места.
constexpr std::string_view kPublishedPayload =
    "jsonb_build_object('event_id', event_id, 'organizer_id', organizer_id, 'title', title, "
    "'venue', venue, 'starts_at', starts_at, 'hall', hall)";

pg::ClusterPtr Db(const us::components::ComponentContext& context) {
    return context.FindComponent<us::components::Postgres>("postgres-db").GetCluster();
}

// ---------- Проверка нового мероприятия ----------

struct NewEvent {
    std::string title;
    std::string venue;
    std::string starts_at;  // строка из запроса, разбирает и сравнивает БД
    json::Value hall;       // только поля контракта
    int capacity{0};
};

bool Blank(std::string_view value) {
    return std::all_of(value.begin(), value.end(), [](unsigned char c) { return std::isspace(c); });
}

std::optional<std::string> Text(const json::Value& value) {
    if (!value.IsString()) return std::nullopt;
    auto text = value.As<std::string>();
    if (Blank(text)) return std::nullopt;
    return text;
}

std::optional<std::int64_t> IntIn(const json::Value& value, std::int64_t min, std::int64_t max) {
    if (!value.IsInt64()) return std::nullopt;
    const auto number = value.As<std::int64_t>();
    if (number < min || number > max) return std::nullopt;
    return number;
}

/// Разбирает тело POST /events. Возвращает текст ошибки для ответа 400.
std::optional<std::string> ParseNewEvent(const json::Value& body, NewEvent& event) {
    if (!body.IsObject()) return "body must be a JSON object";
    const auto title = Text(body["title"]);
    if (!title) return "title must be a non-empty string";
    const auto venue = Text(body["venue"]);
    if (!venue) return "venue must be a non-empty string";
    if (!body["starts_at"].IsString()) return "starts_at must be a timestamp string";

    const auto hall = body["hall"];
    if (!hall.IsObject() || !hall["sections"].IsArray()) return "hall.sections must be an array";
    const auto sections = hall["sections"];
    if (sections.GetSize() < 1 || sections.GetSize() > 20) return "hall must have 1 to 20 sections";

    std::set<std::string> names;
    json::ValueBuilder normalized{us::formats::common::Type::kArray};
    std::int64_t capacity = 0;
    for (const auto& section : sections) {
        if (!section.IsObject()) return "each section must be an object";
        const auto name = Text(section["name"]);
        if (!name) return "section name must be a non-empty string";
        // Двоеточие разделяет части seat_id в Booking: md5(event:section:row:seat).
        if (name->find(':') != std::string::npos) return "section name must not contain ':'";
        if (!names.insert(*name).second) return "section names must be unique";
        const auto rows = IntIn(section["rows"], 1, 100);
        if (!rows) return "rows must be an integer from 1 to 100";
        const auto seats = IntIn(section["seats_per_row"], 1, 100);
        if (!seats) return "seats_per_row must be an integer from 1 to 100";
        const auto price = IntIn(section["price"], 1, std::numeric_limits<std::int64_t>::max());
        if (!price) return "price must be a positive integer (kopecks)";
        capacity += *rows * *seats;

        json::ValueBuilder item;
        item["name"] = *name;
        item["rows"] = *rows;
        item["seats_per_row"] = *seats;
        item["price"] = *price;
        normalized.PushBack(std::move(item));
    }
    if (capacity > 10'000) return "capacity must not exceed 10000 seats";

    json::ValueBuilder normalized_hall;
    normalized_hall["sections"] = std::move(normalized);
    event.title = *title;
    event.venue = *venue;
    event.starts_at = body["starts_at"].As<std::string>();
    event.hall = normalized_hall.ExtractValue();
    event.capacity = static_cast<int>(capacity);
    return std::nullopt;
}

// ---------- Операции ----------

Reply CreateEvent(
    pg::Cluster& db,
    const std::string& organizer,
    const std::string& key,
    const std::string& request,
    const NewEvent& event
) {
    static const pg::Query kInsert{fmt::format(
        "INSERT INTO events.events (organizer_id, title, venue, starts_at, hall, capacity) "
        "SELECT $1, $2, $3, s.at, $5::jsonb, $6 FROM (SELECT $4::timestamptz AS at) s "
        "WHERE isfinite(s.at) AND s.at > clock_timestamp() RETURNING {}",
        kEventJson
    )};
    auto trx = db.Begin(pg::ClusterHostType::kMaster, {});
    const auto reply = Idempotent(trx, kSchema, organizer, "create-event", key, request, [&](pg::Transaction& tx) {
        // Кривую дату отсекаем заранее: ошибка приведения оборвала бы транзакцию.
        if (!tx.Execute("SELECT pg_input_is_valid($1, 'timestamptz')", event.starts_at).AsSingleRow<bool>()) {
            return Error(HttpStatus::kBadRequest, "starts_at must be a timestamp");
        }
        const auto created =
            tx.Execute(kInsert, organizer, event.title, event.venue, event.starts_at, event.hall, event.capacity);
        if (created.IsEmpty()) return Error(HttpStatus::kBadRequest, "starts_at must be in the future");
        return Reply{HttpStatus::kCreated, created.AsSingleRow<std::string>()};
    });
    trx.Commit();
    ChaosPoint("events: created, not answered");
    return reply;
}

Reply GetEvent(pg::Cluster& db, const std::string& event_id) {
    static const pg::Query kSelect{
        fmt::format("SELECT {} FROM events.events WHERE event_id = $1::uuid", kEventJson)
    };
    const auto found = db.Execute(pg::ClusterHostType::kMaster, kSelect, event_id);
    if (found.IsEmpty()) return Error(HttpStatus::kNotFound, "event not found");
    return {HttpStatus::kOk, found.AsSingleRow<std::string>()};
}

Reply ListEvents(pg::Cluster& db, int limit) {
    const auto found = db.Execute(
        pg::ClusterHostType::kMaster,
        "SELECT coalesce(jsonb_agg(jsonb_build_object('event_id', event_id, 'title', title, 'venue', venue, "
        "'starts_at', starts_at, 'capacity', capacity, 'quota', quota, 'sales_state', sales_state) "
        "ORDER BY starts_at, event_id), '[]')::text "
        "FROM (SELECT * FROM events.events WHERE state = 'PUBLISHED' "
        "      ORDER BY starts_at, event_id LIMIT $1) e",
        limit
    );
    return {HttpStatus::kOk, found.AsSingleRow<std::string>()};
}

Reply PublishEvent(pg::Cluster& db, const std::string& user_id, const std::string& event_id) {
    static const pg::Query kLock{fmt::format(
        "SELECT organizer_id, state, starts_at > clock_timestamp() AS upcoming, {} AS body "
        "FROM events.events WHERE event_id = $1::uuid FOR UPDATE",
        kEventJson
    )};
    static const pg::Query kPublish{fmt::format(
        "UPDATE events.events SET state = 'PUBLISHED', version = version + 1 WHERE event_id = $1::uuid "
        "RETURNING event_id::text, version, {} AS payload, {} AS body",
        kPublishedPayload, kEventJson
    )};

    auto trx = db.Begin(pg::ClusterHostType::kMaster, {});
    const auto found = trx.Execute(kLock, event_id);
    if (found.IsEmpty()) return Error(HttpStatus::kNotFound, "event not found");
    const auto row = found[0];
    if (row["organizer_id"].As<std::string>() != user_id) {
        return Error(HttpStatus::kForbidden, "only the organizer can publish the event");
    }
    // Повтор: тот же ответ, нового события нет.
    if (row["state"].As<std::string>() == "PUBLISHED") return {HttpStatus::kOk, row["body"].As<std::string>()};
    if (!row["upcoming"].As<bool>()) return Error(HttpStatus::kConflict, "event has already started");

    const auto updated = trx.Execute(kPublish, event_id);
    const auto published = updated[0];
    PutOutbox(
        trx, kSchema, "events.event.published", "EventPublished", published["event_id"].As<std::string>(),
        published["version"].As<std::int64_t>(), published["payload"].As<json::Value>()
    );
    trx.Commit();
    ChaosPoint("events: published, not answered");
    return {HttpStatus::kOk, published["body"].As<std::string>()};
}

}  // namespace

// ---------- HTTP ----------

/// GET /events: каталог опубликованных. POST /events: черновик мероприятия.
class EventsHandler final : public JsonHandler {
public:
    static constexpr std::string_view kName = "handler-events";

    EventsHandler(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : JsonHandler(config, context), pg_(Db(context)) {}

private:
    Reply Handle(const HttpRequest& request) const override {
        if (request.GetMethod() == HttpMethod::kGet) return List(request);
        return Create(request);
    }

    Reply List(const HttpRequest& request) const {
        int limit = kDefaultLimit;
        const auto& arg = request.GetArg("limit");
        if (!arg.empty()) {
            const auto* end = arg.data() + arg.size();
            const auto [ptr, ec] = std::from_chars(arg.data(), end, limit);
            if (ec != std::errc{} || ptr != end || limit < 1) {
                return Error(HttpStatus::kBadRequest, "limit must be a positive integer");
            }
            limit = std::min(limit, kMaxLimit);
        }
        return ListEvents(*pg_, limit);
    }

    Reply Create(const HttpRequest& request) const {
        const auto& user = request.GetHeader("X-User-Id");
        if (user.empty()) return Error(HttpStatus::kUnauthorized, "X-User-Id is required");
        const auto& key = request.GetHeader("Idempotency-Key");
        if (key.empty()) return Error(HttpStatus::kBadRequest, "Idempotency-Key is required");

        const auto body = json::FromString(request.RequestBody());
        NewEvent event;
        if (const auto error = ParseNewEvent(body, event)) return Error(HttpStatus::kBadRequest, *error);
        return CreateEvent(*pg_, user, key, json::ToString(body), event);
    }

    pg::ClusterPtr pg_;
};

/// GET /events/{id}: мероприятие целиком, в любом состоянии.
class EventHandler final : public JsonHandler {
public:
    static constexpr std::string_view kName = "handler-event";

    EventHandler(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : JsonHandler(config, context), pg_(Db(context)) {}

private:
    Reply Handle(const HttpRequest& request) const override {
        const auto& id = request.GetPathArg("id");
        if (!IsUuid(id)) return Error(HttpStatus::kBadRequest, "id must be a UUID");
        return GetEvent(*pg_, id);
    }

    pg::ClusterPtr pg_;
};

/// POST /events/{id}/publish: только организатор, DRAFT -> PUBLISHED.
class PublishHandler final : public JsonHandler {
public:
    static constexpr std::string_view kName = "handler-event-publish";

    PublishHandler(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : JsonHandler(config, context), pg_(Db(context)) {}

private:
    Reply Handle(const HttpRequest& request) const override {
        const auto& id = request.GetPathArg("id");
        if (!IsUuid(id)) return Error(HttpStatus::kBadRequest, "id must be a UUID");
        const auto& user = request.GetHeader("X-User-Id");
        if (user.empty()) return Error(HttpStatus::kUnauthorized, "X-User-Id is required");
        return PublishEvent(*pg_, user, id);
    }

    pg::ClusterPtr pg_;
};

// ---------- Проекция продаж ----------

/// Квота и состояние продаж от Booking. Сообщение применяется, только если оно
/// новее уже применённого сообщения того же вида: у квоты и у состояния продаж
/// свои версии. Счётчик в Booking общий, и с одной версией на всё квота,
/// вернувшаяся из повтора после открытия продаж, терялась бы навсегда.
class SalesConsumer final : public ReliableConsumer {
public:
    static constexpr std::string_view kName = "events-consumer";

    SalesConsumer(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : ReliableConsumer(config, context, kEventsQueue), pg_(Db(context)) {}

private:
    void Handle(const Message& message) override {
        const bool quota_set = message.type == "TicketQuotaSet";
        std::string sales_state;
        if (message.type == "TicketSalesOpened") {
            sales_state = "OPEN";
        } else if (message.type == "TicketSalesClosed") {
            sales_state = "CLOSED";
        } else if (!quota_set) {
            throw PermanentError("unknown message type " + message.type);
        }
        if (!IsUuid(message.message_id)) throw PermanentError("message_id must be a UUID");
        if (message.aggregate_version <= 0) throw PermanentError("aggregate_version must be positive");

        std::string event_id;
        int quota = 0;
        int capacity = 0;
        try {
            event_id = message.payload["event_id"].As<std::string>();
            if (quota_set) {
                quota = message.payload["quota"].As<int>();
                capacity = message.payload["capacity"].As<int>();
            }
        } catch (const json::Exception& e) {
            throw PermanentError(e.what());
        }
        if (!IsUuid(event_id)) throw PermanentError("event_id must be a UUID");
        if (quota_set && (capacity <= 0 || quota < 0 || quota > capacity)) {
            throw PermanentError(fmt::format("invalid quota {} of capacity {}", quota, capacity));
        }

        auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
        if (!MarkProcessed(trx, kSchema, message.message_id)) return;  // дубль
        const auto found = trx.Execute(
            "SELECT quota_version, sales_version FROM events.events WHERE event_id = $1::uuid FOR UPDATE", event_id
        );
        if (found.IsEmpty()) throw PermanentError("event not found: " + event_id);
        const auto row = found[0];

        // Старое сообщение после нового того же вида: только отметка об обработке.
        if (quota_set) {
            if (message.aggregate_version > row["quota_version"].As<std::int64_t>()) {
                trx.Execute(
                    "UPDATE events.events SET quota = $2, capacity = $3, quota_version = $4 "
                    "WHERE event_id = $1::uuid",
                    event_id, quota, capacity, message.aggregate_version
                );
            }
        } else if (message.aggregate_version > row["sales_version"].As<std::int64_t>()) {
            trx.Execute(
                "UPDATE events.events SET sales_state = $2, sales_version = $3 WHERE event_id = $1::uuid",
                event_id, sales_state, message.aggregate_version
            );
        }
        trx.Commit();
    }

    pg::ClusterPtr pg_;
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
                                .Append<ticketing::EventsHandler>()
                                .Append<ticketing::EventHandler>()
                                .Append<ticketing::PublishHandler>()
                                .Append<ticketing::SalesConsumer>();
    return us::utils::DaemonMain(argc, argv, components);
}
