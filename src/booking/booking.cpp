// Booking: компонент, кэш карты мест, блокировки, снимок брони, передача мест
// очереди и фоновое освобождение просроченных удержаний.

#include "booking/booking.hpp"

#include <algorithm>
#include <cctype>
#include <cstdlib>

#include <fmt/format.h>

#include <userver/components/component_context.hpp>
#include <userver/formats/json/serialize.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/logging/log.hpp>
#include <userver/storages/postgres/component.hpp>
#include <userver/storages/redis/component.hpp>
#include <userver/utils/rand.hpp>
#include <userver/yaml_config/merge_schemas.hpp>

namespace ticketing {

namespace {

/// Положительное число из окружения или значение по умолчанию.
std::int64_t EnvNumber(const char* name, std::int64_t fallback) {
    const char* value = std::getenv(name);
    if (value == nullptr || *value == '\0') return fallback;
    char* end = nullptr;
    const auto parsed = std::strtoll(value, &end, 10);
    return (*end == '\0' && parsed > 0) ? parsed : fallback;
}

constexpr std::size_t kExpiryBatch = 100;

}  // namespace

std::string Lower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char c) { return std::tolower(c); });
    return value;
}

Booking::Booking(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
    : ComponentBase(config, context),
      pg_(context.FindComponent<us::components::Postgres>("postgres-db").GetCluster()),
      redis_(context.FindComponent<us::components::Redis>("redis-cache").GetClient("cache")),
      cache_enabled_(Enabled("CACHE")),
      cache_ttl_(config["cache_ttl"].As<std::chrono::milliseconds>()),
      hold_ttl_(static_cast<double>(EnvNumber("HOLD_TTL_SECONDS", 600))),
      offer_ttl_(static_cast<double>(EnvNumber("OFFER_TTL_SECONDS", 300))),
      pay_after_accept_(static_cast<double>(EnvNumber("PAY_AFTER_ACCEPT_SECONDS", 600))) {
    redis_cc_.timeout_single = std::chrono::milliseconds{100};
    redis_cc_.timeout_all = std::chrono::milliseconds{150};
    redis_cc_.max_retries = 1;
    const std::chrono::milliseconds interval{EnvNumber("EXPIRY_INTERVAL_MS", 5000)};
    expiry_.Start("expire-holds", {interval}, [this] { ExpireHolds(); });
}

Booking::~Booking() { expiry_.Stop(); }

us::yaml_config::Schema Booking::GetStaticConfigSchema() {
    return us::yaml_config::MergeSchemas<us::components::ComponentBase>(R"(
type: object
description: booking domain
additionalProperties: false
properties:
    cache_ttl:
        type: string
        description: seat map cache TTL
)");
}

// ---------- Карта мест ----------

Reply Booking::SeatMap(const std::string& event_id) {
    if (!cache_enabled_) return LoadSeatMap(event_id);

    std::string key;
    try {
        // Версия в ключе: читатель, начавший до изменения, запишет ответ под
        // старой версией, и его никто не прочитает.
        const auto version = redis_->Get("seatver:" + event_id, redis_cc_).Get();
        key = fmt::format("seatmap:v1:{}:{}", event_id, version.value_or("0"));
        if (auto cached = redis_->Get(key, redis_cc_).Get()) {
            ++hits_;
            return {HttpStatus::kOk, std::move(*cached)};
        }
    } catch (const std::exception& e) {
        LOG_LIMITED_WARNING() << "redis is unavailable, reading from the database: " << e.what();
        return LoadSeatMap(event_id);
    }

    // Защита от stampede: в базу за одним ключом идёт один запрос.
    auto mutex = loading_.GetMutexForKey(key);
    const std::lock_guard lock(mutex);
    try {
        if (auto cached = redis_->Get(key, redis_cc_).Get()) {
            ++hits_;
            return {HttpStatus::kOk, std::move(*cached)};
        }
    } catch (const std::exception&) {
    }
    ++misses_;
    auto reply = LoadSeatMap(event_id);
    if (reply.status == HttpStatus::kOk) {
        try {
            const auto jitter = us::utils::RandRange(0.8, 1.2);
            const auto ttl = std::chrono::milliseconds{static_cast<std::int64_t>(cache_ttl_.count() * jitter)};
            redis_->Set(key, reply.body, ttl, redis_cc_).Get();
        } catch (const std::exception& e) {
            LOG_LIMITED_WARNING() << "failed to fill the cache: " << e.what();
        }
    }
    return reply;
}

Reply Booking::Stats() const {
    json::ValueBuilder body;
    body["cache_enabled"] = cache_enabled_;
    body["hits"] = hits_.load();
    body["misses"] = misses_.load();
    body["db_reads"] = db_reads_.load();
    return Json(HttpStatus::kOk, body.ExtractValue());
}

Reply Booking::LoadSeatMap(const std::string& event_id) {
    ++db_reads_;
    const auto rows = pg_->Execute(
        pg::ClusterHostType::kMaster,
        "SELECT jsonb_build_object('event_id', $1::text, 'seats', jsonb_agg(jsonb_build_object("
        "'seat_id', seat_id, 'section', section, 'row', row_label, 'seat', seat_no, "
        "'price', price, 'state', state) ORDER BY section, row_label, seat_no))::text, count(*) "
        "FROM booking.event_seats WHERE event_id = $1::uuid",
        event_id
    );
    if (rows[0]["count"].As<std::int64_t>() == 0) return Error(HttpStatus::kNotFound, "event not found");
    return {HttpStatus::kOk, rows[0][0].As<std::string>()};
}

void Booking::Invalidate(const std::string& event_id) {
    if (!cache_enabled_) return;
    try {
        redis_->Incr("seatver:" + event_id, redis_cc_).Get();
    } catch (const std::exception& e) {
        LOG_WARNING() << "cache is not invalidated, it expires by TTL: " << e.what();
    }
}

// ---------- Общие части транзакций ----------

pg::Transaction Booking::Begin() { return pg_->Begin(pg::ClusterHostType::kMaster, {}); }

std::optional<LockedEvent> Booking::LockEvent(pg::Transaction& trx, const std::string& event_id) {
    const auto rows = trx.Execute(
        "SELECT sales_state, starts_at > clock_timestamp() AS ahead, quota, capacity, version "
        "FROM booking.sale_events WHERE event_id = $1::uuid FOR UPDATE",
        event_id
    );
    if (rows.IsEmpty()) return std::nullopt;
    const auto row = rows[0];
    return LockedEvent{
        row["sales_state"].As<std::string>(), row["ahead"].As<bool>(), row["quota"].As<int>(),
        row["capacity"].As<int>(), row["version"].As<std::int64_t>(),
    };
}

std::optional<LockedBooking> Booking::LockBooking(pg::Transaction& trx, const std::string& booking_id) {
    // Порядок блокировок: мероприятие, затем бронь.
    const auto event = trx.Execute(
        "SELECT 1 FROM booking.sale_events e "
        "JOIN booking.bookings b USING (event_id) WHERE b.booking_id = $1::uuid FOR UPDATE OF e",
        booking_id
    );
    if (event.IsEmpty()) return std::nullopt;
    const auto rows = trx.Execute(
        "SELECT b.event_id::text AS event_id, b.user_id, b.state, b.amount, b.version, "
        "b.payment_id::text AS payment_id, b.source_offer_id::text AS source_offer_id, "
        "b.expires_at > clock_timestamp() AS alive, e.starts_at > clock_timestamp() AS ahead, e.sales_state "
        "FROM booking.bookings b JOIN booking.sale_events e USING (event_id) "
        "WHERE b.booking_id = $1::uuid FOR UPDATE OF b",
        booking_id
    );
    const auto row = rows[0];
    return LockedBooking{
        row["event_id"].As<std::string>(),
        row["user_id"].As<std::string>(),
        row["state"].As<std::string>(),
        row["amount"].As<std::int64_t>(),
        row["version"].As<std::int64_t>(),
        row["payment_id"].As<std::optional<std::string>>(),
        row["source_offer_id"].As<std::optional<std::string>>(),
        row["alive"].As<bool>(),
        row["ahead"].As<bool>(),
        row["sales_state"].As<std::string>(),
    };
}

json::Value Booking::Snapshot(pg::Transaction& trx, const std::string& booking_id) {
    return trx
        .Execute(
            "SELECT jsonb_build_object('booking_id', b.booking_id, 'event_id', b.event_id, "
            "'user_id', b.user_id, 'state', b.state, 'amount', b.amount, 'currency', 'RUB', "
            "'expires_at', b.expires_at, 'seat_ids', "
            "(SELECT coalesce(jsonb_agg(i.seat_id ORDER BY i.seat_id), '[]'::jsonb) "
            " FROM booking.booking_items i WHERE i.booking_id = b.booking_id), "
            "'source_offer_id', b.source_offer_id) "
            "FROM booking.bookings b WHERE b.booking_id = $1::uuid",
            booking_id
        )
        .AsSingleRow<json::Value>();
}

json::Value Booking::SalesView(pg::Transaction& trx, const std::string& event_id) {
    return trx
        .Execute(
            "SELECT jsonb_build_object('event_id', event_id, 'sales_state', sales_state, 'quota', quota, "
            "'capacity', capacity, 'starts_at', starts_at) FROM booking.sale_events WHERE event_id = $1::uuid",
            event_id
        )
        .AsSingleRow<json::Value>();
}

void Booking::HandOff(pg::Transaction& trx, const std::string& booking_id, const std::string& event_id) {
    // Мероприятие и бронь уже заблокированы вызывающим; места по seat_id.
    trx.Execute(
        "SELECT 1 FROM booking.event_seats WHERE booking_id = $1::uuid ORDER BY seat_id FOR UPDATE", booking_id
    );
    const auto version =
        trx.Execute("SELECT version FROM booking.sale_events WHERE event_id = $1::uuid", event_id)
            .AsSingleRow<std::int64_t>();
    // Одна передача на секцию: свой handoff_id, по нему Waitlist и Booking
    // потом сверяют, что место всё ещё ждёт решения именно этой передачи.
    const auto handed = trx.Execute(
        "WITH h AS (SELECT section, gen_random_uuid() AS handoff_id FROM booking.event_seats "
        "           WHERE booking_id = $1::uuid GROUP BY section), "
        "moved AS (UPDATE booking.event_seats s "
        "          SET state = 'WAITLIST_PENDING', booking_id = NULL, handoff_id = h.handoff_id "
        "          FROM h WHERE s.booking_id = $1::uuid AND s.section = h.section "
        "          RETURNING s.section, s.handoff_id, s.seat_id) "
        "SELECT jsonb_build_object('handoff_id', handoff_id, 'event_id', $2::uuid, 'section', section, "
        "'seat_ids', jsonb_agg(seat_id ORDER BY seat_id)) "
        "FROM moved GROUP BY section, handoff_id ORDER BY section",
        booking_id, event_id
    );
    for (const auto& row : handed) {
        PutOutbox(trx, "booking", "waitlist.seats.handed", "SeatsHandedToWaitlist", event_id, version,
                  row[0].As<json::Value>());
    }
}

// ---------- Фоновое освобождение ----------

void Booking::ExpireHolds() {
    // Пачками, пока есть просроченные: при коротких сроках их бывает много.
    for (int batch = 0; batch < 10; ++batch) {
        const auto due = pg_->Execute(
            pg::ClusterHostType::kMaster,
            "SELECT b.booking_id::text FROM booking.bookings b WHERE b.state IN ('OFFERED', 'PENDING_PAYMENT') "
            "AND b.expires_at <= clock_timestamp() ORDER BY b.expires_at, b.booking_id LIMIT $1",
            static_cast<std::int64_t>(kExpiryBatch)
        );
        for (const auto& row : due) {
            const auto booking_id = row[0].As<std::string>();
            try {
                Expire(booking_id);
            } catch (const std::exception& e) {
                LOG_WARNING() << "failed to expire booking " << booking_id << ": " << e.what();
            }
        }
        if (due.Size() < kExpiryBatch) break;
    }
}

void Booking::Expire(const std::string& booking_id) {
    auto trx = Begin();
    const auto booking = LockBooking(trx, booking_id);
    if (!booking) return;
    const auto changed = trx.Execute(
        "UPDATE booking.bookings SET state = 'EXPIRED', version = version + 1 "
        "WHERE booking_id = $1::uuid AND state IN ('OFFERED', 'PENDING_PAYMENT') "
        "AND expires_at <= clock_timestamp() RETURNING version",
        booking_id
    );
    if (changed.IsEmpty()) return;  // успели оплатить, отменить или принять
    HandOff(trx, booking_id, booking->event_id);
    PutOutbox(trx, "booking", "booking.booking.expired", "BookingExpired", booking_id,
              changed.AsSingleRow<std::int64_t>(), Snapshot(trx, booking_id));
    trx.Commit();
    Invalidate(booking->event_id);
}

}  // namespace ticketing
