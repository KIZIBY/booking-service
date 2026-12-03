// Booking: HTTP API броней, квоты, продаж и карты мест, получатель входящих
// сообщений, фоновое освобождение просроченных удержаний.

#include <userver/clients/dns/component.hpp>
#include <userver/components/component_context.hpp>
#include <userver/components/minimal_server_component_list.hpp>
#include <userver/formats/json/serialize.hpp>
#include <userver/server/http/http_method.hpp>
#include <userver/server/http/http_request.hpp>
#include <userver/storages/postgres/component.hpp>
#include <userver/storages/redis/component.hpp>
#include <userver/storages/secdist/component.hpp>
#include <userver/storages/secdist/provider_component.hpp>
#include <userver/testsuite/testsuite_support.hpp>
#include <userver/urabbitmq/component.hpp>
#include <userver/utils/daemon_run.hpp>

#include "booking/booking.hpp"

namespace ticketing {

/// Все сообщения booking.inbound: оплата, публикация мероприятий, очередь
/// ожидания, аннулирование билетов.
class InboundConsumer final : public ReliableConsumer {
public:
    static constexpr std::string_view kName = "booking-consumer";

    InboundConsumer(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : ReliableConsumer(config, context, kBookingQueue), booking_(context.FindComponent<Booking>()) {}

private:
    void Handle(const Message& message) override { booking_.Handle(message); }

    Booking& booking_;
};

/// Один класс на все маршруты: маршрут различается по имени компонента.
class Api final : public JsonHandler {
public:
    Api(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : JsonHandler(config, context), booking_(context.FindComponent<Booking>()), route_(config.Name()) {}

private:
    Reply Handle(const us::server::http::HttpRequest& request) const override {
        if (route_ == "handler-stats") return booking_.Stats();
        if (route_ == "handler-bookings") return Bookings(request);

        // Нижний регистр: ключи кэша и инвалидации должны совпадать.
        const auto id = Lower(request.GetPathArg("id"));
        if (!IsUuid(id)) return Error(HttpStatus::kBadRequest, "id must be a UUID");
        if (route_ == "handler-seats") return booking_.SeatMap(id);
        if (route_ == "handler-sales") return booking_.GetSales(id);

        const auto& user = request.GetHeader("X-User-Id");
        if (user.empty()) return Error(HttpStatus::kUnauthorized, "X-User-Id is required");
        if (route_ == "handler-quota") return booking_.SetQuota(id, json::FromString(request.RequestBody()));
        if (route_ == "handler-sales-open") return booking_.OpenSales(id);
        if (route_ == "handler-sales-close") return booking_.CloseSales(id);
        if (route_ == "handler-get") return booking_.Get(user, id);
        if (route_ == "handler-cancel") return booking_.Cancel(user, id);

        const auto& key = request.GetHeader("Idempotency-Key");
        if (key.empty()) return Error(HttpStatus::kBadRequest, "Idempotency-Key is required");
        if (route_ == "handler-pay") return booking_.Pay(user, key, id);
        if (route_ == "handler-refund") return booking_.Refund(user, key, id);
        return Error(HttpStatus::kNotFound, "unknown route");
    }

    /// /bookings: GET список броней пользователя, POST новая бронь.
    Reply Bookings(const us::server::http::HttpRequest& request) const {
        const auto& user = request.GetHeader("X-User-Id");
        if (user.empty()) return Error(HttpStatus::kUnauthorized, "X-User-Id is required");
        if (request.GetMethod() == us::server::http::HttpMethod::kGet) {
            return booking_.List(user, request.GetArg("limit"), request.GetArg("cursor"));
        }
        const auto& key = request.GetHeader("Idempotency-Key");
        if (key.empty()) return Error(HttpStatus::kBadRequest, "Idempotency-Key is required");
        return booking_.Create(user, key, json::FromString(request.RequestBody()));
    }

    Booking& booking_;
    const std::string route_;
};

}  // namespace ticketing

int main(int argc, char* argv[]) {
    namespace us = userver;
    auto components = us::components::MinimalServerComponentList()
                          .Append<us::clients::dns::Component>()
                          .Append<us::components::TestsuiteSupport>()
                          .Append<us::components::Secdist>()
                          .Append<us::components::DefaultSecdistProvider>()
                          .Append<us::components::Postgres>("postgres-db")
                          .Append<us::components::Redis>("redis-cache")
                          .Append<us::components::RabbitMQ>("rabbit")
                          .Append<ticketing::Topology>()
                          .Append<ticketing::Booking>()
                          .Append<ticketing::InboundConsumer>();
    for (const auto* name :
         {"handler-seats", "handler-stats", "handler-sales", "handler-quota", "handler-sales-open",
          "handler-sales-close", "handler-bookings", "handler-get", "handler-pay", "handler-cancel",
          "handler-refund"}) {
        components.Append<ticketing::Api>(name);
    }
    return us::utils::DaemonMain(argc, argv, components);
}
