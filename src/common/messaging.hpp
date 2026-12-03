#pragma once

// Общий код доставки сообщений: топология RabbitMQ, запись в outbox,
// получатель с повторами и DLQ, точки падения для хаос-теста.

#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

#include <userver/components/component_base.hpp>
#include <userver/formats/json/value.hpp>
#include <userver/storages/postgres/transaction.hpp>
#include <userver/urabbitmq/client.hpp>
#include <userver/urabbitmq/consumer_component_base.hpp>

namespace ticketing {

namespace us = userver;

inline constexpr std::string_view kExchange = "ticketing.events";
inline constexpr std::string_view kAuditQueue = "ticketing.audit";

// Входящая очередь каждого сервиса. Привязки к routing key объявлены в Topology.
inline constexpr std::string_view kPaymentsQueue = "payments.commands";
inline constexpr std::string_view kBookingQueue = "booking.inbound";
inline constexpr std::string_view kEventsQueue = "events.inbound";
inline constexpr std::string_view kWaitlistQueue = "waitlist.inbound";
inline constexpr std::string_view kTicketingQueue = "ticketing.inbound";
inline constexpr std::string_view kNotificationsQueue = "notifications.inbound";

/// Постоянная ошибка: повтор вернёт то же самое, сообщение уходит в DLQ сразу.
class PermanentError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

/// Сообщение сейчас обрабатывает другой экземпляр (аренда не истекла).
class BusyError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct Message {
    std::string message_id;
    std::string type;
    std::string aggregate_id;
    std::int64_t aggregate_version{0};
    us::formats::json::Value payload;
    std::string raw;  // исходное тело, например для полного inbox
};

/// Разбирает конверт. Битый JSON и незнакомая версия схемы: PermanentError.
Message ParseMessage(const std::string& body);

/// Отметка об обработке (processed) в <schema>.inbox в той же транзакции,
/// что и последствия. false: сообщение уже обработано, это дубль.
bool MarkProcessed(us::storages::postgres::Transaction& trx, std::string_view schema, const std::string& message_id);

/// Защита включена, пока переменная окружения не равна "off".
bool Enabled(const char* env_name);

/// С вероятностью CHAOS_PROBABILITY убивает процесс в указанной точке.
void ChaosPoint(std::string_view where);

/// Кладёт сообщение в <schema>.outbox той же транзакцией, что и бизнес-данные.
void PutOutbox(
    us::storages::postgres::Transaction& trx,
    std::string_view schema,
    std::string_view routing_key,
    std::string_view type,
    const std::string& aggregate_id,
    std::int64_t aggregate_version,
    const us::formats::json::Value& payload
);

/// Объявляет exchange и очереди. Все процессы делают это при старте (операции
/// идемпотентны), поэтому relay не может опубликовать в пустоту.
class Topology final : public us::components::ComponentBase {
public:
    static constexpr std::string_view kName = "topology";

    Topology(const us::components::ComponentConfig&, const us::components::ComponentContext&);

    std::shared_ptr<us::urabbitmq::Client> GetClient() const { return client_; }

private:
    std::shared_ptr<us::urabbitmq::Client> client_;
};

/// Получатель: разбирает конверт, делит ошибки на постоянные и временные.
/// Постоянные уходят в <queue>.dlq, временные в <queue>.wait.N с паузой.
class ReliableConsumer : public us::urabbitmq::ConsumerComponentBase {
public:
    ReliableConsumer(
        const us::components::ComponentConfig&,
        const us::components::ComponentContext&,
        std::string_view queue
    );

protected:
    virtual void Handle(const Message& message) = 0;

private:
    void Process(us::urabbitmq::ConsumedMessage consumed) final;

    std::shared_ptr<us::urabbitmq::Client> client_;
    const std::string queue_;
};

}  // namespace ticketing
