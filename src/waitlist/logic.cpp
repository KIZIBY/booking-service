#include "waitlist/logic.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <utility>
#include <vector>

#include <fmt/format.h>

#include <userver/formats/json/exception.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/storages/postgres/io/array_types.hpp>
#include <userver/storages/postgres/io/json_types.hpp>

#include "common/http.hpp"

namespace ticketing::waitlist {

namespace {

namespace pg = us::storages::postgres;
namespace json = us::formats::json;

constexpr std::array<std::string_view, 6> kKnownTypes{
    "TicketSalesOpened", "TicketSalesClosed", "SeatsHandedToWaitlist",
    "OfferHoldConfirmed", "OfferHoldRejected", "BookingExpired",
};

// ---------- Поля payload: нет поля или не тот формат — нарушение контракта ----------

std::string Text(const json::Value& object, const std::string& field) {
    const auto value = object[field];
    if (!value.IsString() || value.As<std::string>().empty()) {
        throw PermanentError(fmt::format("{} is required", field));
    }
    return value.As<std::string>();
}

// UUID в нижнем регистре, как его печатает Postgres: сравнения и дедупликация по строке.
std::string CheckUuid(std::string value, const std::string& field) {
    if (!IsUuid(value)) throw PermanentError(fmt::format("{} must be a UUID", field));
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char c) { return std::tolower(c); });
    return value;
}

std::string Uuid(const json::Value& object, const std::string& field) {
    return CheckUuid(Text(object, field), field);
}

// По значению: результат живёт до конца range-for.
json::Value Array(json::Value value, const std::string& field) {
    if (!value.IsArray()) throw PermanentError(fmt::format("{} must be an array", field));
    return value;
}

/// Места парами {seat_id, handoff_id}, отсортированы по seat_id.
struct SeatPairs {
    std::vector<std::string> seat_ids;
    std::vector<std::string> handoff_ids;
};

SeatPairs ParseSeatPairs(const json::Value& payload, const std::string& field) {
    std::vector<std::pair<std::string, std::string>> pairs;
    for (const auto& item : Array(payload[field], field)) {
        pairs.emplace_back(Uuid(item, "seat_id"), Uuid(item, "handoff_id"));
    }
    std::sort(pairs.begin(), pairs.end());
    SeatPairs seats;
    for (auto& [seat_id, handoff_id] : pairs) {
        seats.seat_ids.push_back(std::move(seat_id));
        seats.handoff_ids.push_back(std::move(handoff_id));
    }
    return seats;
}

json::Value SeatPairsJson(const SeatPairs& seats) {
    json::ValueBuilder list(json::Type::kArray);
    for (std::size_t i = 0; i < seats.seat_ids.size(); ++i) {
        json::ValueBuilder item;
        item["seat_id"] = seats.seat_ids[i];
        item["handoff_id"] = seats.handoff_ids[i];
        list.PushBack(item.ExtractValue());
    }
    return list.ExtractValue();
}

// ---------- Исходящие сообщения ----------

/// Разрешение Booking перевести места в FREE (каждое проверяется по handoff_id).
void SendRelease(
    pg::Transaction& trx,
    const std::string& event_id,
    const std::string& section,
    const json::Value& seats
) {
    json::ValueBuilder payload;
    payload["event_id"] = event_id;
    payload["section"] = section;
    payload["seats"] = seats;
    PutOutbox(trx, kSchema, "booking.handoff.release", "SeatsReleaseAllowed", event_id, 1, payload.ExtractValue());
}

/// Отпускает весь пул очереди и очищает его.
void ReleasePool(pg::Transaction& trx, const std::string& event_id, const std::string& section) {
    const auto released = trx.Execute(
        "WITH d AS (DELETE FROM waitlist.pool WHERE event_id = $1::uuid AND section = $2 "
        "           RETURNING seat_id, handoff_id) "
        "SELECT count(*) AS n, coalesce(jsonb_agg(jsonb_build_object("
        "  'seat_id', seat_id, 'handoff_id', handoff_id) ORDER BY seat_id), '[]'::jsonb) AS seats FROM d",
        event_id, section
    );
    if (released[0]["n"].As<std::int64_t>() == 0) return;
    SendRelease(trx, event_id, section, released[0]["seats"].As<json::Value>());
}

struct Waiting {
    std::string entry_id;
    std::string user_id;
    int seats{};
};

/// Голова очереди: первая WAITING по (joined_at, entry_id).
std::optional<Waiting> FirstWaiting(pg::Transaction& trx, const std::string& event_id, const std::string& section) {
    const auto rows = trx.Execute(
        "SELECT entry_id::text, user_id, seats FROM waitlist.entries "
        "WHERE event_id = $1::uuid AND section = $2 AND state = 'WAITING' "
        "ORDER BY joined_at, entry_id LIMIT 1 FOR UPDATE",
        event_id, section
    );
    if (rows.IsEmpty()) return std::nullopt;
    return Waiting{
        rows[0]["entry_id"].As<std::string>(),
        rows[0]["user_id"].As<std::string>(),
        rows[0]["seats"].As<int>(),
    };
}

struct Offer {
    std::string event_id;
    std::string section;
    std::string entry_id;
};

/// Предложение создаёт сам Waitlist, поэтому оно обязано существовать.
Offer FindOffer(pg::Transaction& trx, const std::string& offer_id, const std::string& event_id) {
    const auto rows = trx.Execute(
        "SELECT event_id::text, section, entry_id::text FROM waitlist.offers "
        "WHERE offer_id = $1::uuid AND event_id = $2::uuid",
        offer_id, event_id
    );
    if (rows.IsEmpty()) throw PermanentError(fmt::format("offer {} not found for event {}", offer_id, event_id));
    return {
        rows[0]["event_id"].As<std::string>(),
        rows[0]["section"].As<std::string>(),
        rows[0]["entry_id"].As<std::string>(),
    };
}

/// Очередь у существующего предложения есть всегда (FK entries -> queues).
bool LockOfferQueue(pg::Transaction& trx, const Offer& offer) {
    const auto closed = LockQueue(trx, offer.event_id, offer.section);
    if (!closed) throw PermanentError("queue of the offer not found");
    return *closed;
}

/// Удержание подтверждено: HOLD_REQUESTED -> OFFERED и уведомление WaitlistOfferCreated.
/// false: предложение уже не ждёт удержания (ответ применён или предложение закрыто).
bool ShowOffer(
    pg::Transaction& trx,
    const Offer& offer,
    const std::string& offer_id,
    const std::string& booking_id,
    const std::string& expires_at
) {
    const auto created = trx.Execute(
        "UPDATE waitlist.offers SET status = 'OFFERED', booking_id = $2::uuid, expires_at = $3::timestamptz "
        "WHERE offer_id = $1::uuid AND status = 'HOLD_REQUESTED' "
        "RETURNING jsonb_build_object('offer_id', offer_id, 'entry_id', entry_id, 'user_id', user_id, "
        "  'event_id', event_id, 'section', section, 'seat_ids', to_jsonb(seat_ids), "
        "  'booking_id', booking_id, 'expires_at', expires_at)",
        offer_id, booking_id, expires_at
    );
    if (created.IsEmpty()) return false;
    PutOutbox(trx, kSchema, "waitlist.offer.created", "WaitlistOfferCreated", offer.event_id, 1,
              created.AsSingleRow<json::Value>());
    return true;
}

// ---------- Обработчики сообщений ----------

void OnSalesOpened(pg::Transaction& trx, const json::Value& payload) {
    const auto event_id = Uuid(payload, "event_id");
    std::vector<std::string> sections;
    for (const auto& name : Array(payload["sections"], "sections")) {
        if (!name.IsString() || name.As<std::string>().empty()) throw PermanentError("section name is required");
        sections.push_back(name.As<std::string>());
    }
    // По одной очереди на секцию; повторное открытие снимает closed.
    trx.Execute(
        "INSERT INTO waitlist.queues (event_id, section) "
        "SELECT DISTINCT $1::uuid, s FROM unnest($2::text[]) AS s ORDER BY s "
        "ON CONFLICT (event_id, section) DO UPDATE SET closed = false",
        event_id, sections
    );
}

void OnSalesClosed(pg::Transaction& trx, const json::Value& payload) {
    const auto event_id = Uuid(payload, "event_id");
    const auto queues = trx.Execute(
        "SELECT section FROM waitlist.queues WHERE event_id = $1::uuid ORDER BY section FOR UPDATE", event_id
    );
    trx.Execute("UPDATE waitlist.queues SET closed = true WHERE event_id = $1::uuid", event_id);
    // Закрытая очередь отпускает весь пул.
    for (const auto& row : queues) Allocate(trx, event_id, row["section"].As<std::string>(), true);
}

void OnSeatsHanded(pg::Transaction& trx, const json::Value& payload) {
    const auto event_id = Uuid(payload, "event_id");
    const auto section = Text(payload, "section");
    const auto handoff_id = Uuid(payload, "handoff_id");
    SeatPairs seats;
    for (const auto& seat : Array(payload["seat_ids"], "seat_ids")) {
        if (!seat.IsString()) throw PermanentError("seat_id must be a UUID");
        seats.seat_ids.push_back(CheckUuid(seat.As<std::string>(), "seat_id"));
    }
    std::sort(seats.seat_ids.begin(), seats.seat_ids.end());
    seats.seat_ids.erase(std::unique(seats.seat_ids.begin(), seats.seat_ids.end()), seats.seat_ids.end());
    seats.handoff_ids.assign(seats.seat_ids.size(), handoff_id);

    const auto closed = LockQueue(trx, event_id, section);
    if (!closed) {
        // Очереди нет (продажи не открывались): места сразу обратно в продажу.
        if (!seats.seat_ids.empty()) SendRelease(trx, event_id, section, SeatPairsJson(seats));
        return;
    }
    // Пул пополняется до блокировки заявок: секцию целиком держит строка очереди.
    trx.Execute(
        "INSERT INTO waitlist.pool (event_id, section, seat_id, handoff_id) "
        "SELECT DISTINCT $1::uuid, $2, s, $3::uuid FROM unnest($4::uuid[]) AS s "
        "ON CONFLICT (event_id, seat_id) DO UPDATE SET handoff_id = EXCLUDED.handoff_id",
        event_id, section, handoff_id, seats.seat_ids
    );
    Allocate(trx, event_id, section, *closed);
}

void OnHoldConfirmed(pg::Transaction& trx, const json::Value& payload) {
    const auto offer_id = Uuid(payload, "offer_id");
    const auto booking_id = Uuid(payload, "booking_id");
    const auto expires_at = Text(payload, "expires_at");
    const auto offer = FindOffer(trx, offer_id, Uuid(payload, "event_id"));
    LockOfferQueue(trx, offer);
    // Не HOLD_REQUESTED: ответ уже применён или предложение закрыто раньше.
    ShowOffer(trx, offer, offer_id, booking_id, expires_at);
}

void OnHoldRejected(pg::Transaction& trx, const json::Value& payload) {
    const auto offer_id = Uuid(payload, "offer_id");
    const auto valid = ParseSeatPairs(payload, "valid_seats");
    const auto offer = FindOffer(trx, offer_id, Uuid(payload, "event_id"));
    const bool closed = LockOfferQueue(trx, offer);

    trx.Execute("SELECT 1 FROM waitlist.entries WHERE entry_id = $1::uuid FOR UPDATE", offer.entry_id);
    const auto rejected = trx.Execute(
        "UPDATE waitlist.offers SET status = 'REJECTED' "
        "WHERE offer_id = $1::uuid AND status = 'HOLD_REQUESTED' RETURNING 1",
        offer_id
    );
    if (rejected.IsEmpty()) return;  // ответ уже применён

    // Место в очереди сохраняется: joined_at не меняется.
    trx.Execute(
        "UPDATE waitlist.entries SET state = 'WAITING' WHERE entry_id = $1::uuid AND state = 'OFFERED'",
        offer.entry_id
    );
    // Обратно в пул только места этого предложения, которые Booking ещё держит
    // за очередью (valid_seats). Устаревшие выбрасываем: их вернёт новая передача.
    trx.Execute(
        "INSERT INTO waitlist.pool (event_id, section, seat_id, handoff_id) "
        "SELECT DISTINCT ON (v.s) o.event_id, o.section, v.s, v.h "
        "FROM waitlist.offers o, unnest($2::uuid[], $3::uuid[]) AS v(s, h) "
        "WHERE o.offer_id = $1::uuid AND v.s = ANY(o.seat_ids) "
        "ON CONFLICT (event_id, seat_id) DO UPDATE SET handoff_id = EXCLUDED.handoff_id",
        offer_id, valid.seat_ids, valid.handoff_ids
    );
    Allocate(trx, offer.event_id, offer.section, closed);
}

void OnBookingExpired(pg::Transaction& trx, const json::Value& payload) {
    const auto source = payload["source_offer_id"];
    if (source.IsMissing() || source.IsNull()) return;  // прямая покупка, не наша бронь
    const auto offer_id = Uuid(payload, "source_offer_id");
    const auto booking_id = Uuid(payload, "booking_id");
    const auto offer = FindOffer(trx, offer_id, Uuid(payload, "event_id"));
    LockOfferQueue(trx, offer);

    trx.Execute("SELECT 1 FROM waitlist.entries WHERE entry_id = $1::uuid FOR UPDATE", offer.entry_id);
    const auto status =
        trx.Execute("SELECT status FROM waitlist.offers WHERE offer_id = $1::uuid FOR UPDATE", offer_id)
            .AsSingleRow<std::string>();

    // HOLD_REQUESTED здесь значит, что OfferHoldConfirmed опаздывает (бронь по
    // предложению уже была и истекла). Применяем подтверждение по снимку брони,
    // чтобы у показанного предложения было уведомление offer, и сразу закрываем
    // его как OFFERED: запоздавший ответ потом ничего не изменит. Вернуть заявку
    // в WAITING нельзя: места этой брони уже ушли следующему новой передачей.
    if (status == "HOLD_REQUESTED") {
        ShowOffer(trx, offer, offer_id, booking_id, Text(payload, "expires_at"));
    }
    if (status == "OFFERED" || status == "HOLD_REQUESTED") {
        const auto expired = trx.Execute(
            "UPDATE waitlist.offers SET status = 'EXPIRED' WHERE offer_id = $1::uuid "
            "RETURNING jsonb_build_object('offer_id', offer_id, 'entry_id', entry_id, 'user_id', user_id, "
            "  'event_id', event_id, 'booking_id', booking_id)",
            offer_id
        );
        trx.Execute("UPDATE waitlist.entries SET state = 'EXPIRED' WHERE entry_id = $1::uuid", offer.entry_id);
        PutOutbox(trx, kSchema, "waitlist.offer.expired", "WaitlistOfferExpired", offer.event_id, 1,
                  expired.AsSingleRow<json::Value>());
    } else if (status == "ACCEPTED") {
        // Принял, но не оплатил. Заявка остаётся ACCEPTED.
        trx.Execute("UPDATE waitlist.offers SET status = 'LAPSED' WHERE offer_id = $1::uuid", offer_id);
    }
    // Места Booking вернёт новой передачей SeatsHandedToWaitlist.
}

}  // namespace

std::optional<bool> LockQueue(pg::Transaction& trx, const std::string& event_id, const std::string& section) {
    const auto rows = trx.Execute(
        "SELECT closed FROM waitlist.queues WHERE event_id = $1::uuid AND section = $2 FOR UPDATE",
        event_id, section
    );
    if (rows.IsEmpty()) return std::nullopt;
    return rows.AsSingleRow<bool>();
}

void Allocate(pg::Transaction& trx, const std::string& event_id, const std::string& section, bool closed) {
    // Строка очереди заблокирована: заявки, предложения и пул секции сейчас
    // меняет только эта транзакция. Блокировки: entries -> offers -> pool.
    for (;;) {
        const auto first = closed ? std::optional<Waiting>{} : FirstWaiting(trx, event_id, section);
        if (!first) {
            ReleasePool(trx, event_id, section);
            return;
        }
        const auto pool = trx.Execute(
            "SELECT seat_id::text, handoff_id::text FROM waitlist.pool "
            "WHERE event_id = $1::uuid AND section = $2 ORDER BY seat_id LIMIT $3",
            event_id, section, first->seats
        );
        // Мест меньше, чем просит первая: ждём. Меньшие заявки первую не обходят.
        if (pool.Size() < static_cast<std::size_t>(first->seats)) return;

        SeatPairs seats;
        for (const auto& row : pool) {
            seats.seat_ids.push_back(row["seat_id"].As<std::string>());
            seats.handoff_ids.push_back(row["handoff_id"].As<std::string>());
        }
        const auto request = trx.Execute(
                                    "INSERT INTO waitlist.offers "
                                    "  (offer_id, entry_id, event_id, section, user_id, seat_ids, seats, status) "
                                    "SELECT gen_random_uuid(), $1::uuid, $2::uuid, $3, $4, $5::uuid[], "
                                    "  jsonb_agg(jsonb_build_object('seat_id', s, 'handoff_id', h) ORDER BY s), "
                                    "  'HOLD_REQUESTED' "
                                    "FROM unnest($5::uuid[], $6::uuid[]) AS u(s, h) "
                                    "RETURNING jsonb_build_object('offer_id', offer_id, 'event_id', event_id, "
                                    "  'section', section, 'user_id', user_id, 'seat_ids', to_jsonb(seat_ids), "
                                    "  'seats', seats)",
                                    first->entry_id, event_id, section, first->user_id, seats.seat_ids,
                                    seats.handoff_ids
        )
                                 .AsSingleRow<json::Value>();
        trx.Execute("UPDATE waitlist.entries SET state = 'OFFERED' WHERE entry_id = $1::uuid", first->entry_id);
        trx.Execute(
            "DELETE FROM waitlist.pool WHERE event_id = $1::uuid AND seat_id = ANY($2::uuid[])",
            event_id, seats.seat_ids
        );
        PutOutbox(trx, kSchema, "booking.offer.hold", "HoldOfferRequested", event_id, 1, request);
    }
}

bool IsKnownType(std::string_view type) {
    return std::find(kKnownTypes.begin(), kKnownTypes.end(), type) != kKnownTypes.end();
}

void Apply(pg::Transaction& trx, const std::string& type, const json::Value& payload) {
    try {
        if (type == "TicketSalesOpened") return OnSalesOpened(trx, payload);
        if (type == "TicketSalesClosed") return OnSalesClosed(trx, payload);
        if (type == "SeatsHandedToWaitlist") return OnSeatsHanded(trx, payload);
        if (type == "OfferHoldConfirmed") return OnHoldConfirmed(trx, payload);
        if (type == "OfferHoldRejected") return OnHoldRejected(trx, payload);
        if (type == "BookingExpired") return OnBookingExpired(trx, payload);
    } catch (const json::Exception& e) {
        throw PermanentError(fmt::format("invalid payload: {}", e.what()));
    }
    throw PermanentError("unknown message type " + type);
}

}  // namespace ticketing::waitlist
