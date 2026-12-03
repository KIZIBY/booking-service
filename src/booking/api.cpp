// Booking: квота и продажи мероприятия, брони, оплата, отмена, возврат.

#include "booking/booking.hpp"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <set>

#include <fmt/format.h>

#include <userver/formats/common/type.hpp>
#include <userver/formats/json/serialize.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/storages/postgres/exceptions.hpp>

namespace ticketing {

namespace {

constexpr int kDefaultLimit = 20;
constexpr int kMaxLimit = 100;

// Бронь для API: снимок плюс версия, время создания и платёж.
constexpr std::string_view kBookingView =
    "jsonb_build_object('booking_id', b.booking_id, 'event_id', b.event_id, 'user_id', b.user_id, "
    "'state', b.state, 'amount', b.amount, 'currency', 'RUB', 'version', b.version, "
    "'expires_at', b.expires_at, 'created_at', b.created_at, 'payment_id', b.payment_id, "
    "'source_offer_id', b.source_offer_id, 'seat_ids', "
    "(SELECT coalesce(jsonb_agg(i.seat_id ORDER BY i.seat_id), '[]'::jsonb) "
    " FROM booking.booking_items i WHERE i.booking_id = b.booking_id))";

constexpr std::string_view kCursorTime =
    "to_char(b.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')";

}  // namespace

// ---------- Квота и продажи ----------

Reply Booking::SetQuota(const std::string& event_id, const json::Value& request) {
    const auto quota = request["quota"].As<int>();
    auto trx = Begin();
    const auto event = LockEvent(trx, event_id);
    if (!event) return Error(HttpStatus::kNotFound, "event not found");
    if (quota < 0 || quota > event->capacity) {
        return Error(HttpStatus::kBadRequest, "quota must be between 0 and capacity");
    }
    const int delta = quota - event->quota;

    // Увеличение открывает первые закрытые места по (секция, ряд, место),
    // уменьшение закрывает последние свободные. Занятые места квота не трогает.
    // Та же квота: места не меняются, но версия и TicketQuotaSet есть всегда,
    // иначе каталог Events не узнает о квоте 0 (повтор Events отбросит по версии).
    if (delta != 0) {
        const auto picked = trx.Execute(
            delta > 0
                ? "SELECT seat_id::text FROM booking.event_seats WHERE event_id = $1::uuid AND state = 'BLOCKED' "
                  "ORDER BY section, row_label, seat_no LIMIT $2"
                : "SELECT seat_id::text FROM booking.event_seats WHERE event_id = $1::uuid AND state = 'FREE' "
                  "ORDER BY section DESC, row_label DESC, seat_no DESC LIMIT $2",
            event_id, std::abs(delta)
        );
        if (picked.Size() != static_cast<std::size_t>(std::abs(delta))) {
            return Error(HttpStatus::kConflict, delta > 0 ? "not enough blocked seats"
                                                          : "quota cannot be reduced at the expense of occupied seats");
        }
        std::vector<std::string> seat_ids;
        for (const auto& row : picked) seat_ids.push_back(row[0].As<std::string>());
        trx.Execute(
            "SELECT 1 FROM booking.event_seats WHERE event_id = $1::uuid AND seat_id = ANY($2::uuid[]) "
            "ORDER BY seat_id FOR UPDATE",
            event_id, seat_ids
        );
        trx.Execute(
            "UPDATE booking.event_seats SET state = $3 WHERE event_id = $1::uuid AND seat_id = ANY($2::uuid[])",
            event_id, seat_ids, std::string{delta > 0 ? "FREE" : "BLOCKED"}
        );
    }
    const auto version = trx.Execute(
                                "UPDATE booking.sale_events SET quota = $2, version = version + 1 "
                                "WHERE event_id = $1::uuid RETURNING version",
                                event_id, quota
    )
                             .AsSingleRow<std::int64_t>();
    json::ValueBuilder payload;
    payload["event_id"] = event_id;
    payload["quota"] = quota;
    payload["capacity"] = event->capacity;
    PutOutbox(trx, "booking", "booking.quota.set", "TicketQuotaSet", event_id, version, payload.ExtractValue());
    auto body = SalesView(trx, event_id);
    trx.Commit();
    if (delta != 0) Invalidate(event_id);
    return Json(HttpStatus::kOk, body);
}

Reply Booking::OpenSales(const std::string& event_id) {
    auto trx = Begin();
    const auto event = LockEvent(trx, event_id);
    if (!event) return Error(HttpStatus::kNotFound, "event not found");
    if (event->sales_state == "OPEN") return Json(HttpStatus::kOk, SalesView(trx, event_id));
    if (event->quota <= 0) return Error(HttpStatus::kConflict, "quota must be set before opening sales");
    if (!event->ahead) return Error(HttpStatus::kConflict, "event has already started");

    const auto version = trx.Execute(
                                "UPDATE booking.sale_events SET sales_state = 'OPEN', version = version + 1 "
                                "WHERE event_id = $1::uuid RETURNING version",
                                event_id
    )
                             .AsSingleRow<std::int64_t>();
    // Секции нужны Waitlist: по очереди на каждую.
    const auto payload = trx.Execute(
                                "SELECT jsonb_build_object('event_id', e.event_id, 'starts_at', e.starts_at, "
                                "'sections', (SELECT jsonb_agg(DISTINCT s.section ORDER BY s.section) "
                                "             FROM booking.event_seats s WHERE s.event_id = e.event_id)) "
                                "FROM booking.sale_events e WHERE e.event_id = $1::uuid",
                                event_id
    )
                             .AsSingleRow<json::Value>();
    PutOutbox(trx, "booking", "booking.sales.opened", "TicketSalesOpened", event_id, version, payload);
    auto body = SalesView(trx, event_id);
    trx.Commit();
    return Json(HttpStatus::kOk, body);
}

Reply Booking::CloseSales(const std::string& event_id) {
    auto trx = Begin();
    const auto event = LockEvent(trx, event_id);
    if (!event) return Error(HttpStatus::kNotFound, "event not found");
    if (event->sales_state != "OPEN") return Json(HttpStatus::kOk, SalesView(trx, event_id));

    const auto version = trx.Execute(
                                "UPDATE booking.sale_events SET sales_state = 'CLOSED', version = version + 1 "
                                "WHERE event_id = $1::uuid RETURNING version",
                                event_id
    )
                             .AsSingleRow<std::int64_t>();
    json::ValueBuilder payload;
    payload["event_id"] = event_id;
    PutOutbox(trx, "booking", "booking.sales.closed", "TicketSalesClosed", event_id, version, payload.ExtractValue());
    auto body = SalesView(trx, event_id);
    trx.Commit();
    return Json(HttpStatus::kOk, body);
}

Reply Booking::GetSales(const std::string& event_id) {
    const auto rows = pg_->Execute(
        pg::ClusterHostType::kMaster,
        "SELECT jsonb_build_object('event_id', event_id, 'sales_state', sales_state, 'quota', quota, "
        "'capacity', capacity, 'starts_at', starts_at) FROM booking.sale_events WHERE event_id = $1::uuid",
        event_id
    );
    if (rows.IsEmpty()) return Error(HttpStatus::kNotFound, "event not found");
    return Json(HttpStatus::kOk, rows.AsSingleRow<json::Value>());
}

// ---------- Брони ----------

Reply Booking::Create(const std::string& user_id, const std::string& key, const json::Value& request) {
    const auto event_id = Lower(request["event_id"].As<std::string>());
    auto seats = request["seat_ids"].As<std::vector<std::string>>();
    if (!IsUuid(event_id)) return Error(HttpStatus::kBadRequest, "event_id must be a UUID");
    if (seats.empty() || seats.size() > 6) return Error(HttpStatus::kBadRequest, "1 to 6 seats are required");
    for (auto& seat : seats) {
        if (!IsUuid(seat)) return Error(HttpStatus::kBadRequest, "seat_id must be a UUID");
        seat = Lower(seat);
    }
    if (std::set<std::string>(seats.begin(), seats.end()).size() != seats.size()) {
        return Error(HttpStatus::kBadRequest, "seats must not repeat");
    }

    auto trx = Begin();
    const auto reply = Idempotent(trx, "booking", user_id, "create", key, json::ToString(request), [&](pg::Transaction& trx) {
        const auto event = LockEvent(trx, event_id);
        if (!event) return Error(HttpStatus::kNotFound, "event not found");
        if (event->sales_state != "OPEN" || !event->ahead) return Error(HttpStatus::kConflict, "sales are not open");

        // Напрямую продаются только свободные места квоты.
        const auto free = trx.Execute(
            "SELECT price FROM booking.event_seats WHERE event_id = $1::uuid "
            "AND seat_id = ANY($2::uuid[]) AND state = 'FREE' ORDER BY seat_id FOR UPDATE",
            event_id, seats
        );
        if (free.Size() != seats.size()) return Error(HttpStatus::kConflict, "some seats are not available");
        std::int64_t amount = 0;
        for (const auto& row : free) amount += row["price"].As<std::int64_t>();

        const auto booking_id = trx.Execute(
                                       "INSERT INTO booking.bookings (user_id, event_id, state, amount, expires_at) "
                                       "SELECT $1, $2::uuid, 'PENDING_PAYMENT', $3, "
                                       "LEAST(clock_timestamp() + make_interval(secs => $4), starts_at) "
                                       "FROM booking.sale_events WHERE event_id = $2::uuid RETURNING booking_id::text",
                                       user_id, event_id, amount, hold_ttl_
        )
                                    .AsSingleRow<std::string>();
        trx.Execute(
            "INSERT INTO booking.booking_items (booking_id, seat_id, price) "
            "SELECT $1::uuid, seat_id, price FROM booking.event_seats "
            "WHERE event_id = $2::uuid AND seat_id = ANY($3::uuid[])",
            booking_id, event_id, seats
        );
        trx.Execute(
            "UPDATE booking.event_seats SET state = 'HELD', booking_id = $1::uuid "
            "WHERE event_id = $2::uuid AND seat_id = ANY($3::uuid[])",
            booking_id, event_id, seats
        );
        const auto payload = Snapshot(trx, booking_id);
        PutOutbox(trx, "booking", "booking.booking.created", "BookingCreated", booking_id, 1, payload);
        PutOutbox(trx, "booking", "booking.seats.held", "SeatsHeld", booking_id, 1, payload);
        return Json(HttpStatus::kCreated, payload);
    });
    trx.Commit();
    if (reply.status == HttpStatus::kCreated) Invalidate(event_id);
    ChaosPoint("booking: committed, not answered");
    return reply;
}

Reply Booking::List(const std::string& user_id, const std::string& limit_arg, const std::string& cursor) {
    int limit = kDefaultLimit;
    if (!limit_arg.empty()) {
        const bool digits = limit_arg.size() <= 6 &&
                            std::all_of(limit_arg.begin(), limit_arg.end(), [](unsigned char c) { return std::isdigit(c); });
        if (!digits || std::stoi(limit_arg) < 1) return Error(HttpStatus::kBadRequest, "limit must be a positive integer");
        limit = std::min(std::stoi(limit_arg), kMaxLimit);
    }

    // Курсор: <created_at>|<booking_id> последнего элемента предыдущей страницы.
    std::optional<std::pair<std::string, std::string>> after;
    if (!cursor.empty()) {
        const auto bar = cursor.rfind('|');
        // Явный мусор отсекаем до базы; остальное проверит приведение к timestamptz.
        const auto time_like = [](unsigned char c) { return std::isdigit(c) || (c != 0 && std::strchr("-:.TZ", c)); };
        if (bar == std::string::npos || bar < 20 || bar > 32 || !IsUuid(cursor.substr(bar + 1)) ||
            !std::all_of(cursor.begin(), cursor.begin() + static_cast<std::ptrdiff_t>(bar), time_like)) {
            return Error(HttpStatus::kBadRequest, "invalid cursor");
        }
        after.emplace(cursor.substr(0, bar), Lower(cursor.substr(bar + 1)));
    }

    // Время курсора в UTC с «Z»: «+» в незакодированном query string стал бы пробелом.
    static const pg::Query kFirst{fmt::format(
        "SELECT {} AS item, {} AS created_at, b.booking_id::text AS booking_id "
        "FROM booking.bookings b WHERE b.user_id = $1 "
        "ORDER BY b.created_at DESC, b.booking_id DESC LIMIT $2",
        kBookingView, kCursorTime
    )};
    static const pg::Query kNext{fmt::format(
        "SELECT {} AS item, {} AS created_at, b.booking_id::text AS booking_id "
        "FROM booking.bookings b WHERE b.user_id = $1 "
        "AND (b.created_at, b.booking_id) < ($3::timestamptz, $4::uuid) "
        "ORDER BY b.created_at DESC, b.booking_id DESC LIMIT $2",
        kBookingView, kCursorTime
    )};
    // Строкой больше, чем нужно: так видно, есть ли следующая страница.
    const std::int64_t fetch = limit + 1;
    std::optional<pg::ResultSet> rows;
    try {
        rows = after ? pg_->Execute(pg::ClusterHostType::kMaster, kNext, user_id, fetch, after->first, after->second)
                     : pg_->Execute(pg::ClusterHostType::kMaster, kFirst, user_id, fetch);
    } catch (const pg::DataException&) {
        return Error(HttpStatus::kBadRequest, "invalid cursor");
    }

    const auto count = std::min<std::size_t>(rows->Size(), static_cast<std::size_t>(limit));
    json::ValueBuilder items{us::formats::common::Type::kArray};
    for (std::size_t i = 0; i < count; ++i) items.PushBack((*rows)[i]["item"].As<json::Value>());
    json::ValueBuilder body;
    body["items"] = items.ExtractValue();
    if (rows->Size() > count) {
        const auto last = (*rows)[count - 1];
        body["next_cursor"] =
            fmt::format("{}|{}", last["created_at"].As<std::string>(), last["booking_id"].As<std::string>());
    } else {
        body["next_cursor"] = nullptr;
    }
    return Json(HttpStatus::kOk, body.ExtractValue());
}

Reply Booking::Get(const std::string& user_id, const std::string& booking_id) {
    // Последняя отмена брони: активная, если есть, иначе последняя отклонённая.
    static const pg::Query kQuery{fmt::format(
        "SELECT {} || jsonb_build_object('cancellation', "
        "(SELECT jsonb_build_object('cancellation_id', c.cancellation_id, 'state', c.state, 'reason', c.reason) "
        " FROM booking.cancellations c WHERE c.booking_id = b.booking_id "
        " ORDER BY c.created_at DESC, c.cancellation_id DESC LIMIT 1)) "
        "FROM booking.bookings b WHERE b.booking_id = $1::uuid AND b.user_id = $2",
        kBookingView
    )};
    const auto rows = pg_->Execute(pg::ClusterHostType::kMaster, kQuery, booking_id, user_id);
    if (rows.IsEmpty()) return Error(HttpStatus::kNotFound, "booking not found");
    return Json(HttpStatus::kOk, rows.AsSingleRow<json::Value>());
}

Reply Booking::Pay(const std::string& user_id, const std::string& key, const std::string& booking_id) {
    auto trx = Begin();
    const auto reply = Idempotent(trx, "booking", user_id, "pay", key, booking_id, [&](pg::Transaction& trx) {
        const auto booking = LockBooking(trx, booking_id);
        if (!booking || booking->user_id != user_id) return Error(HttpStatus::kNotFound, "booking not found");
        if (booking->state != "PENDING_PAYMENT" || !booking->alive) {
            return Error(HttpStatus::kConflict, "booking cannot be paid");
        }
        const auto payment_id = trx.Execute("SELECT gen_random_uuid()::text").AsSingleRow<std::string>();
        json::ValueBuilder payload;
        payload["payment_id"] = payment_id;
        payload["booking_id"] = booking_id;
        payload["amount"] = booking->amount;
        payload["currency"] = "RUB";
        const auto value = payload.ExtractValue();
        PutOutbox(trx, "booking", "payments.charge.requested", "PaymentRequested", booking_id, booking->version,
                  value);
        return Json(HttpStatus::kAccepted, value);
    });
    trx.Commit();
    ChaosPoint("booking: committed, not answered");
    return reply;
}

Reply Booking::Cancel(const std::string& user_id, const std::string& booking_id) {
    auto trx = Begin();
    const auto booking = LockBooking(trx, booking_id);
    if (!booking || booking->user_id != user_id) return Error(HttpStatus::kNotFound, "booking not found");
    if (booking->state != "PENDING_PAYMENT") return Error(HttpStatus::kConflict, "booking cannot be cancelled");
    const auto version = trx.Execute(
                                "UPDATE booking.bookings SET state = 'CANCELLED', version = version + 1 "
                                "WHERE booking_id = $1::uuid RETURNING version",
                                booking_id
    )
                             .AsSingleRow<std::int64_t>();
    HandOff(trx, booking_id, booking->event_id);
    const auto payload = Snapshot(trx, booking_id);
    PutOutbox(trx, "booking", "booking.booking.cancelled", "BookingCancelled", booking_id, version, payload);
    trx.Commit();
    Invalidate(booking->event_id);
    return Json(HttpStatus::kOk, payload);
}

Reply Booking::Refund(const std::string& user_id, const std::string& key, const std::string& booking_id) {
    auto trx = Begin();
    const auto reply = Idempotent(trx, "booking", user_id, "refund", key, booking_id, [&](pg::Transaction& trx) {
        const auto booking = LockBooking(trx, booking_id);
        if (!booking || booking->user_id != user_id) return Error(HttpStatus::kNotFound, "booking not found");
        if (booking->state != "CONFIRMED") return Error(HttpStatus::kConflict, "only a confirmed booking can be refunded");
        if (!booking->ahead) return Error(HttpStatus::kConflict, "event has already started");
        // Не больше одного активного или успешного возврата; отклонённые не мешают.
        const auto active = trx.Execute(
            "SELECT 1 FROM booking.cancellations WHERE booking_id = $1::uuid AND state <> 'REJECTED'", booking_id
        );
        if (!active.IsEmpty()) return Error(HttpStatus::kConflict, "refund is already requested");

        const auto cancellation_id = trx.Execute(
                                            "INSERT INTO booking.cancellations (booking_id, state) "
                                            "VALUES ($1::uuid, 'ANNUL_REQUESTED') RETURNING cancellation_id::text",
                                            booking_id
        )
                                         .AsSingleRow<std::string>();
        const auto version = trx.Execute(
                                    "UPDATE booking.bookings SET state = 'REFUNDING', version = version + 1 "
                                    "WHERE booking_id = $1::uuid RETURNING version",
                                    booking_id
        )
                                 .AsSingleRow<std::int64_t>();
        // Сначала билеты: деньги вернём, только если на вход уже не пустят.
        json::ValueBuilder payload;
        payload["cancellation_id"] = cancellation_id;
        payload["booking_id"] = booking_id;
        payload["event_id"] = booking->event_id;
        PutOutbox(trx, "booking", "ticketing.annul.requested", "TicketsAnnulRequested", booking_id, version,
                  payload.ExtractValue());

        json::ValueBuilder body;
        body["cancellation_id"] = cancellation_id;
        body["booking_id"] = booking_id;
        body["state"] = "ANNUL_REQUESTED";
        return Json(HttpStatus::kAccepted, body.ExtractValue());
    });
    trx.Commit();
    ChaosPoint("booking: committed, not answered");
    return reply;
}

}  // namespace ticketing
