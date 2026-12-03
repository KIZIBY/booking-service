#pragma once

// Booking: места, квота и продажи, брони, возвраты. Компонент с бизнес-логикой
// и кэшем карты мест; HTTP-обработчики и получатель сообщений в main.cpp.

#include <atomic>
#include <chrono>
#include <optional>
#include <string>
#include <vector>

#include <userver/components/component_base.hpp>
#include <userver/concurrent/mutex_set.hpp>
#include <userver/formats/json/value.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/io/array_types.hpp>
#include <userver/storages/postgres/io/json_types.hpp>
#include <userver/storages/redis/client.hpp>
#include <userver/utils/periodic_task.hpp>
#include <userver/yaml_config/schema.hpp>

#include "common/http.hpp"
#include "common/messaging.hpp"

namespace ticketing {

namespace pg = us::storages::postgres;
namespace json = us::formats::json;
namespace redis = us::storages::redis;

/// Мероприятие под блокировкой.
struct LockedEvent {
    std::string sales_state;
    bool ahead{};  // starts_at > now
    int quota{};
    int capacity{};
    std::int64_t version{};
};

/// Бронь под блокировкой (мероприятие уже заблокировано раньше брони).
struct LockedBooking {
    std::string event_id;
    std::string user_id;
    std::string state;
    std::int64_t amount{};
    std::int64_t version{};
    std::optional<std::string> payment_id;
    std::optional<std::string> source_offer_id;
    bool alive{};  // expires_at > now
    bool ahead{};  // starts_at > now
    std::string sales_state;
};

class Booking final : public us::components::ComponentBase {
public:
    static constexpr std::string_view kName = "booking";

    Booking(const us::components::ComponentConfig& config, const us::components::ComponentContext& context);
    ~Booking() override;

    static us::yaml_config::Schema GetStaticConfigSchema();

    // Карта мест (самый нагруженный эндпоинт) и счётчики кэша.
    Reply SeatMap(const std::string& event_id);
    Reply Stats() const;

    // Квота и продажи.
    Reply SetQuota(const std::string& event_id, const json::Value& request);
    Reply OpenSales(const std::string& event_id);
    Reply CloseSales(const std::string& event_id);
    Reply GetSales(const std::string& event_id);

    // Брони.
    Reply Create(const std::string& user_id, const std::string& key, const json::Value& request);
    Reply List(const std::string& user_id, const std::string& limit, const std::string& cursor);
    Reply Get(const std::string& user_id, const std::string& booking_id);
    Reply Pay(const std::string& user_id, const std::string& key, const std::string& booking_id);
    Reply Cancel(const std::string& user_id, const std::string& booking_id);
    Reply Refund(const std::string& user_id, const std::string& key, const std::string& booking_id);

    /// Входящие сообщения (booking.inbound).
    void Handle(const Message& message);

private:
    // Входящие сообщения по типам.
    void OnEventPublished(const Message& message);
    void OnHoldOfferRequested(const Message& message);
    void OnSeatsReleaseAllowed(const Message& message);
    void OnOfferAccepted(const Message& message);
    void OnTicketsAnnulled(const Message& message);
    void OnTicketsAnnulRejected(const Message& message);
    void OnPaymentEvent(const Message& message);

    Reply LoadSeatMap(const std::string& event_id);

    /// Поднимает версию карты мест после COMMIT. Старый ключ умрёт по TTL.
    void Invalidate(const std::string& event_id);

    /// Фоновое освобождение просроченных удержаний.
    void ExpireHolds();
    void Expire(const std::string& booking_id);

    pg::Transaction Begin();

    static std::optional<LockedEvent> LockEvent(pg::Transaction& trx, const std::string& event_id);
    static std::optional<LockedBooking> LockBooking(pg::Transaction& trx, const std::string& booking_id);
    static json::Value Snapshot(pg::Transaction& trx, const std::string& booking_id);
    static json::Value SalesView(pg::Transaction& trx, const std::string& event_id);
    static void HandOff(pg::Transaction& trx, const std::string& booking_id, const std::string& event_id);

    pg::ClusterPtr pg_;
    redis::ClientPtr redis_;
    redis::CommandControl redis_cc_;
    const bool cache_enabled_;
    const std::chrono::milliseconds cache_ttl_;

    // Сроки из окружения, секунды.
    const double hold_ttl_;
    const double offer_ttl_;
    const double pay_after_accept_;

    us::concurrent::MutexSet<std::string> loading_;
    std::atomic<std::int64_t> hits_{0};
    std::atomic<std::int64_t> misses_{0};
    std::atomic<std::int64_t> db_reads_{0};
    us::utils::PeriodicTask expiry_;
};

/// UUID в каноническом виде (нижний регистр), как его отдаёт Postgres.
std::string Lower(std::string value);

}  // namespace ticketing
