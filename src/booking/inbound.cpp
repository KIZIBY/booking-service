// Booking: входящие сообщения (booking.inbound). В каждой транзакции первой
// командой MarkProcessed, затем блокировки мероприятие -> бронь -> места.

#include "booking/booking.hpp"

#include <algorithm>
#include <map>
#include <set>

#include <fmt/format.h>

#include <userver/formats/common/type.hpp>
#include <userver/formats/json/exception.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/storages/postgres/exceptions.hpp>

namespace ticketing {

namespace {

constexpr int kMaxCapacity = 10000;

/// UUID из payload, иначе нарушение контракта.
std::string Uuid(const json::Value& value) {
    const auto text = value.As<std::string>();
    if (!IsUuid(text)) throw PermanentError(fmt::format("not a UUID: {}", text));
    return Lower(text);
}

/// Пары {seat_id, handoff_id} из payload: seat_id -> handoff_id.
std::map<std::string, std::string> SeatHandoffs(const json::Value& seats) {
    std::map<std::string, std::string> result;
    for (const auto& seat : seats) {
        if (!result.emplace(Uuid(seat["seat_id"]), Uuid(seat["handoff_id"])).second) {
            throw PermanentError("seat is repeated");
        }
    }
    return result;
}

std::vector<std::string> Keys(const std::map<std::string, std::string>& map) {
    std::vector<std::string> keys;
    for (const auto& [key, value] : map) keys.push_back(key);
    return keys;
}

}  // namespace

void Booking::Handle(const Message& message) {
    // Битое содержимое детерминировано: повтор даст то же самое, сразу в DLQ.
    try {
        if (message.type == "PaymentReceived" || message.type == "PaymentFailed" || message.type == "RefundIssued") {
            OnPaymentEvent(message);
        } else if (message.type == "EventPublished") {
            OnEventPublished(message);
        } else if (message.type == "HoldOfferRequested") {
            OnHoldOfferRequested(message);
        } else if (message.type == "SeatsReleaseAllowed") {
            OnSeatsReleaseAllowed(message);
        } else if (message.type == "WaitlistOfferAccepted") {
            OnOfferAccepted(message);
        } else if (message.type == "TicketsAnnulled") {
            OnTicketsAnnulled(message);
        } else if (message.type == "TicketsAnnulRejected") {
            OnTicketsAnnulRejected(message);
        } else {
            throw PermanentError("unknown message type " + message.type);
        }
    } catch (const json::Exception& e) {
        throw PermanentError(fmt::format("invalid {} payload: {}", message.type, e.what()));
    } catch (const pg::DataException& e) {
        throw PermanentError(fmt::format("invalid {} data: {}", message.type, e.what()));
    }
}

void Booking::OnEventPublished(const Message& message) {
    const auto& payload = message.payload;
    const auto event_id = Uuid(payload["event_id"]);
    const auto title = payload["title"].As<std::string>();
    const auto starts_at = payload["starts_at"].As<std::string>();
    const auto sections = payload["hall"]["sections"];
    if (!sections.IsArray() || sections.IsEmpty()) throw PermanentError("hall has no sections");
    std::int64_t capacity = 0;
    std::set<std::string> names;
    for (const auto& section : sections) {
        const auto name = section["name"].As<std::string>();
        const auto rows = section["rows"].As<std::int64_t>();
        const auto seats_per_row = section["seats_per_row"].As<std::int64_t>();
        if (name.empty() || !names.insert(name).second || rows < 1 || seats_per_row < 1 ||
            section["price"].As<std::int64_t>() <= 0) {
            throw PermanentError("invalid hall section " + name);
        }
        if (rows > kMaxCapacity || seats_per_row > kMaxCapacity) throw PermanentError("hall is too large");
        capacity += rows * seats_per_row;
        if (capacity > kMaxCapacity) throw PermanentError("hall is too large");
    }

    auto trx = Begin();
    if (!MarkProcessed(trx, "booking", message.message_id)) return;  // дубль
    const auto created = trx.Execute(
        "INSERT INTO booking.sale_events (event_id, title, starts_at, capacity) "
        "VALUES ($1::uuid, $2, $3::timestamptz, $4) ON CONFLICT DO NOTHING RETURNING 1",
        event_id, title, starts_at, static_cast<int>(capacity)
    );
    if (!created.IsEmpty()) {
        // Все места сначала вне квоты. seat_id детерминирован, его можно
        // посчитать снаружи: md5(event_id:section:row:seat).
        trx.Execute(
            "INSERT INTO booking.event_seats (event_id, seat_id, section, row_label, seat_no, price, state) "
            "SELECT $1::uuid, md5($1::uuid::text || ':' || s.name || ':' || r || ':' || n)::uuid, "
            "s.name, r, n, s.price, 'BLOCKED' "
            "FROM jsonb_to_recordset($2::jsonb) AS s(name text, rows int, seats_per_row int, price bigint), "
            "generate_series(1, s.rows) AS r, generate_series(1, s.seats_per_row) AS n",
            event_id, sections
        );
    }
    trx.Commit();
    if (!created.IsEmpty()) Invalidate(event_id);
}

void Booking::OnHoldOfferRequested(const Message& message) {
    const auto& payload = message.payload;
    const auto offer_id = Uuid(payload["offer_id"]);
    const auto event_id = Uuid(payload["event_id"]);
    const auto user_id = payload["user_id"].As<std::string>();
    const auto wanted = SeatHandoffs(payload["seats"]);
    if (user_id.empty() || wanted.empty()) throw PermanentError("offer without user or seats");
    if (payload.HasMember("seat_ids")) {
        std::set<std::string> listed;
        for (const auto& seat : payload["seat_ids"]) listed.insert(Uuid(seat));
        if (listed.size() != wanted.size() || !std::all_of(listed.begin(), listed.end(), [&](const auto& id) {
                return wanted.count(id) > 0;
            })) {
            throw PermanentError("seat_ids do not match seats");
        }
    }
    const auto seat_ids = Keys(wanted);

    auto trx = Begin();
    if (!MarkProcessed(trx, "booking", message.message_id)) return;
    const auto event = LockEvent(trx, event_id);
    if (!event) throw PermanentError("event not found: " + event_id);
    const auto existing =
        trx.Execute("SELECT 1 FROM booking.bookings WHERE source_offer_id = $1::uuid", offer_id);
    if (!existing.IsEmpty()) {  // удержание по этому предложению уже сделано
        trx.Commit();
        return;
    }

    // Место годится, только если всё ещё ждёт решения той же передачи.
    const auto seats = trx.Execute(
        "SELECT seat_id::text AS seat_id, state, handoff_id::text AS handoff_id FROM booking.event_seats "
        "WHERE event_id = $1::uuid AND seat_id = ANY($2::uuid[]) ORDER BY seat_id FOR UPDATE",
        event_id, seat_ids
    );
    json::ValueBuilder valid{us::formats::common::Type::kArray};
    std::size_t valid_count = 0;
    for (const auto& row : seats) {
        const auto seat_id = row["seat_id"].As<std::string>();
        const auto handoff_id = row["handoff_id"].As<std::optional<std::string>>();
        if (row["state"].As<std::string>() == "WAITLIST_PENDING" && handoff_id == wanted.at(seat_id)) {
            json::ValueBuilder seat;
            seat["seat_id"] = seat_id;
            seat["handoff_id"] = *handoff_id;
            valid.PushBack(seat.ExtractValue());
            ++valid_count;
        }
    }

    if (valid_count != wanted.size()) {
        // Места не трогаем: годные Waitlist вернёт в пул, устаревшие выбросит.
        json::ValueBuilder rejected;
        rejected["offer_id"] = offer_id;
        rejected["event_id"] = event_id;
        rejected["reason"] = "stale handoff";
        rejected["valid_seats"] = valid.ExtractValue();
        PutOutbox(trx, "booking", "waitlist.offer.rejected", "OfferHoldRejected", event_id, event->version,
                  rejected.ExtractValue());
        trx.Commit();
        return;
    }

    // Продажи здесь не проверяются: это делает принятие предложения.
    const auto booking_id = trx.Execute(
                                   "INSERT INTO booking.bookings "
                                   "(user_id, event_id, state, amount, source_offer_id, expires_at) "
                                   "SELECT $1, e.event_id, 'OFFERED', "
                                   "(SELECT sum(price) FROM booking.event_seats "
                                   " WHERE event_id = e.event_id AND seat_id = ANY($3::uuid[])), $4::uuid, "
                                   "LEAST(clock_timestamp() + make_interval(secs => $5), e.starts_at) "
                                   "FROM booking.sale_events e WHERE e.event_id = $2::uuid "
                                   "RETURNING booking_id::text",
                                   user_id, event_id, seat_ids, offer_id, offer_ttl_
    )
                                .AsSingleRow<std::string>();
    trx.Execute(
        "INSERT INTO booking.booking_items (booking_id, seat_id, price) "
        "SELECT $1::uuid, seat_id, price FROM booking.event_seats "
        "WHERE event_id = $2::uuid AND seat_id = ANY($3::uuid[])",
        booking_id, event_id, seat_ids
    );
    trx.Execute(
        "UPDATE booking.event_seats SET state = 'HELD', booking_id = $1::uuid, handoff_id = NULL "
        "WHERE event_id = $2::uuid AND seat_id = ANY($3::uuid[])",
        booking_id, event_id, seat_ids
    );
    const auto snapshot = Snapshot(trx, booking_id);
    json::ValueBuilder confirmed;
    confirmed["offer_id"] = offer_id;
    confirmed["booking_id"] = booking_id;
    confirmed["event_id"] = event_id;
    confirmed["expires_at"] = snapshot["expires_at"];
    PutOutbox(trx, "booking", "waitlist.offer.held", "OfferHoldConfirmed", event_id, event->version,
              confirmed.ExtractValue());
    PutOutbox(trx, "booking", "booking.seats.held", "SeatsHeld", booking_id, 1, snapshot);
    trx.Commit();
    Invalidate(event_id);
}

void Booking::OnSeatsReleaseAllowed(const Message& message) {
    const auto event_id = Uuid(message.payload["event_id"]);
    const auto wanted = SeatHandoffs(message.payload["seats"]);

    auto trx = Begin();
    if (!MarkProcessed(trx, "booking", message.message_id)) return;
    if (!LockEvent(trx, event_id)) throw PermanentError("event not found: " + event_id);
    const auto seats = trx.Execute(
        "SELECT seat_id::text AS seat_id, state, handoff_id::text AS handoff_id FROM booking.event_seats "
        "WHERE event_id = $1::uuid AND seat_id = ANY($2::uuid[]) ORDER BY seat_id FOR UPDATE",
        event_id, Keys(wanted)
    );
    // Место, уже ушедшее в другую передачу или бронь, не трогаем.
    std::vector<std::string> released;
    for (const auto& row : seats) {
        const auto seat_id = row["seat_id"].As<std::string>();
        if (row["state"].As<std::string>() == "WAITLIST_PENDING" &&
            row["handoff_id"].As<std::optional<std::string>>() == wanted.at(seat_id)) {
            released.push_back(seat_id);
        }
    }
    if (!released.empty()) {
        trx.Execute(
            "UPDATE booking.event_seats SET state = 'FREE', handoff_id = NULL "
            "WHERE event_id = $1::uuid AND seat_id = ANY($2::uuid[])",
            event_id, released
        );
    }
    trx.Commit();
    if (!released.empty()) Invalidate(event_id);
}

void Booking::OnOfferAccepted(const Message& message) {
    const auto& payload = message.payload;
    const auto offer_id = Uuid(payload["offer_id"]);
    const auto booking_id = Uuid(payload["booking_id"]);
    const auto user_id = payload["user_id"].As<std::string>();

    auto trx = Begin();
    if (!MarkProcessed(trx, "booking", message.message_id)) return;
    const auto booking = LockBooking(trx, booking_id);
    if (!booking) throw PermanentError("booking not found: " + booking_id);
    // Любое несовпадение: бронь не трогаем, она истечёт штатно.
    if (booking->state == "OFFERED" && booking->source_offer_id == offer_id && booking->user_id == user_id &&
        booking->alive && booking->sales_state == "OPEN" && booking->ahead) {
        trx.Execute(
            "UPDATE booking.bookings b SET state = 'PENDING_PAYMENT', version = b.version + 1, "
            "expires_at = LEAST(clock_timestamp() + make_interval(secs => $2), e.starts_at) "
            "FROM booking.sale_events e WHERE e.event_id = b.event_id AND b.booking_id = $1::uuid",
            booking_id, pay_after_accept_
        );
    }
    trx.Commit();
}

void Booking::OnTicketsAnnulled(const Message& message) {
    const auto cancellation_id = Uuid(message.payload["cancellation_id"]);
    const auto booking_id = Uuid(message.payload["booking_id"]);

    auto trx = Begin();
    if (!MarkProcessed(trx, "booking", message.message_id)) return;
    const auto booking = LockBooking(trx, booking_id);
    if (!booking) throw PermanentError("booking not found: " + booking_id);
    const auto cancellation = trx.Execute(
        "SELECT state FROM booking.cancellations WHERE cancellation_id = $1::uuid AND booking_id = $2::uuid "
        "FOR UPDATE",
        cancellation_id, booking_id
    );
    if (cancellation.IsEmpty()) throw PermanentError("cancellation not found: " + cancellation_id);
    // Повторный ответ Ticketing после перехода ничего не меняет.
    if (cancellation.AsSingleRow<std::string>() == "ANNUL_REQUESTED") {
        if (!booking->payment_id) throw PermanentError("refunding booking has no payment: " + booking_id);
        trx.Execute(
            "UPDATE booking.cancellations SET state = 'REFUND_REQUESTED', updated_at = clock_timestamp() "
            "WHERE cancellation_id = $1::uuid",
            cancellation_id
        );
        // Билеты аннулированы, на вход не пустят: теперь можно вернуть деньги.
        json::ValueBuilder refund;
        refund["payment_id"] = *booking->payment_id;
        refund["booking_id"] = booking_id;
        refund["amount"] = booking->amount;
        refund["currency"] = "RUB";
        refund["cancellation_id"] = cancellation_id;
        PutOutbox(trx, "booking", "payments.refund.requested", "RefundRequested", booking_id, booking->version,
                  refund.ExtractValue());
    }
    trx.Commit();
}

void Booking::OnTicketsAnnulRejected(const Message& message) {
    const auto cancellation_id = Uuid(message.payload["cancellation_id"]);
    const auto booking_id = Uuid(message.payload["booking_id"]);
    const auto reason = message.payload["reason"].As<std::string>("");

    auto trx = Begin();
    if (!MarkProcessed(trx, "booking", message.message_id)) return;
    const auto booking = LockBooking(trx, booking_id);
    if (!booking) throw PermanentError("booking not found: " + booking_id);
    const auto cancellation = trx.Execute(
        "SELECT state FROM booking.cancellations WHERE cancellation_id = $1::uuid AND booking_id = $2::uuid "
        "FOR UPDATE",
        cancellation_id, booking_id
    );
    if (cancellation.IsEmpty()) throw PermanentError("cancellation not found: " + cancellation_id);
    if (cancellation.AsSingleRow<std::string>() == "ANNUL_REQUESTED") {
        // Посетитель уже прошёл: возврата нет, бронь снова оплачена.
        trx.Execute(
            "UPDATE booking.cancellations SET state = 'REJECTED', reason = $2, updated_at = clock_timestamp() "
            "WHERE cancellation_id = $1::uuid",
            cancellation_id, reason
        );
        if (booking->state == "REFUNDING") {
            trx.Execute(
                "UPDATE booking.bookings SET state = 'CONFIRMED', version = version + 1 WHERE booking_id = $1::uuid",
                booking_id
            );
        }
    }
    trx.Commit();
}

void Booking::OnPaymentEvent(const Message& message) {
    const auto booking_id = Uuid(message.payload["booking_id"]);
    const auto payment_id = Uuid(message.payload["payment_id"]);
    const auto amount = message.payload["amount"].As<std::int64_t>();

    auto trx = Begin();
    if (!MarkProcessed(trx, "booking", message.message_id)) return;
    const auto booking = LockBooking(trx, booking_id);
    if (!booking) throw PermanentError("booking not found: " + booking_id);

    bool changed = false;
    if (message.type == "PaymentReceived") {
        if (booking->amount != amount) throw PermanentError("amount mismatch");
        if (booking->state == "PENDING_PAYMENT" && booking->alive) {
            const auto version = trx.Execute(
                                        "UPDATE booking.bookings SET state = 'CONFIRMED', payment_id = $2::uuid, "
                                        "version = version + 1 WHERE booking_id = $1::uuid RETURNING version",
                                        booking_id, payment_id
            )
                                     .AsSingleRow<std::int64_t>();
            trx.Execute(
                "SELECT 1 FROM booking.event_seats WHERE booking_id = $1::uuid ORDER BY seat_id FOR UPDATE",
                booking_id
            );
            trx.Execute("UPDATE booking.event_seats SET state = 'SOLD' WHERE booking_id = $1::uuid", booking_id);
            PutOutbox(trx, "booking", "booking.booking.confirmed", "BookingConfirmed", booking_id, version,
                      Snapshot(trx, booking_id));
            changed = true;
        } else if (booking->payment_id != payment_id) {
            // Опоздавший или лишний платёж получает собственный возврат.
            json::ValueBuilder refund;
            refund["payment_id"] = payment_id;
            refund["booking_id"] = booking_id;
            refund["amount"] = amount;
            refund["currency"] = "RUB";
            PutOutbox(trx, "booking", "payments.refund.requested", "RefundRequested", booking_id, booking->version,
                      refund.ExtractValue());
        }
    } else if (message.type == "RefundIssued") {
        // Возврат принятого платежа завершает сагу; возврат лишнего — только отметка.
        if (booking->payment_id == payment_id && booking->state == "REFUNDING") {
            const auto cancellation = trx.Execute(
                "SELECT 1 FROM booking.cancellations "
                "WHERE booking_id = $1::uuid AND state = 'REFUND_REQUESTED' FOR UPDATE",
                booking_id
            );
            if (!cancellation.IsEmpty()) {
                trx.Execute(
                    "UPDATE booking.cancellations SET state = 'DONE', updated_at = clock_timestamp() "
                    "WHERE booking_id = $1::uuid AND state = 'REFUND_REQUESTED'",
                    booking_id
                );
                const auto version = trx.Execute(
                                            "UPDATE booking.bookings SET state = 'REFUNDED', version = version + 1 "
                                            "WHERE booking_id = $1::uuid RETURNING version",
                                            booking_id
                )
                                         .AsSingleRow<std::int64_t>();
                HandOff(trx, booking_id, booking->event_id);
                PutOutbox(trx, "booking", "booking.booking.refunded", "BookingRefunded", booking_id, version,
                          Snapshot(trx, booking_id));
                changed = true;
            }
        }
    }
    // PaymentFailed: бронь остаётся PENDING_PAYMENT, можно платить ещё раз.
    trx.Commit();
    if (changed) Invalidate(booking->event_id);
}

}  // namespace ticketing
