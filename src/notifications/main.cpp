// Notifications (заглушка): получает предложения очереди и выпуск билетов,
// «отправляет» уведомление строкой в notifications.sent и строкой в логе.

#include <userver/clients/dns/component.hpp>
#include <userver/components/component_context.hpp>
#include <userver/components/minimal_server_component_list.hpp>
#include <userver/formats/json/value.hpp>
#include <userver/logging/log.hpp>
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

namespace pg = us::storages::postgres;
namespace json = us::formats::json;

class NotificationsConsumer final : public ReliableConsumer {
public:
    static constexpr std::string_view kName = "notifications-consumer";

    NotificationsConsumer(
        const us::components::ComponentConfig& config,
        const us::components::ComponentContext& context
    )
        : ReliableConsumer(config, context, kNotificationsQueue),
          pg_(context.FindComponent<us::components::Postgres>("postgres-db").GetCluster()) {}

private:
    void Handle(const Message& message) override {
        const std::string kind = KindOf(message.type);
        if (!IsUuid(message.message_id)) throw PermanentError("message_id must be a UUID");
        if (!message.payload.IsObject()) throw PermanentError("payload must be an object");
        std::string user_id;
        try {
            user_id = message.payload["user_id"].As<std::string>();
        } catch (const json::Exception& e) {
            throw PermanentError(e.what());
        }
        if (user_id.empty()) throw PermanentError("user_id is empty");

        auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
        if (!MarkProcessed(trx, "notifications", message.message_id)) return;  // дубль
        trx.Execute(
            "INSERT INTO notifications.sent (message_id, kind, user_id, payload) "
            "VALUES ($1::uuid, $2, $3, $4::jsonb) ON CONFLICT (message_id) DO NOTHING",
            message.message_id, kind, user_id, message.payload
        );
        trx.Commit();
        // Строка в логе только после COMMIT: откат не оставляет «отправленного» следа.
        LOG_WARNING() << "notify " << user_id << ": " << kind;
    }

    static std::string KindOf(const std::string& type) {
        if (type == "WaitlistOfferCreated") return "offer";
        if (type == "WaitlistOfferExpired") return "offer_expired";
        if (type == "TicketIssued") return "tickets";
        throw PermanentError("unknown message type " + type);
    }

    pg::ClusterPtr pg_;
};

/// GET /notifications: уведомления пользователя, новые сверху, не больше 100.
class NotificationsHandler final : public JsonHandler {
public:
    static constexpr std::string_view kName = "handler-notifications";

    NotificationsHandler(
        const us::components::ComponentConfig& config,
        const us::components::ComponentContext& context
    )
        : JsonHandler(config, context),
          pg_(context.FindComponent<us::components::Postgres>("postgres-db").GetCluster()) {}

protected:
    Reply Handle(const us::server::http::HttpRequest& request) const override {
        const auto& user = request.GetHeader("X-User-Id");
        if (user.empty()) return Error(HttpStatus::kUnauthorized, "X-User-Id is required");
        // Даты через jsonb: формат как в payload сообщений (2026-12-01T12:00:00.123+00:00).
        const auto result = pg_->Execute(
            pg::ClusterHostType::kMaster,
            "SELECT jsonb_build_object('items', coalesce(jsonb_agg(n ORDER BY n.sent_at DESC, n.id DESC), "
            "'[]'::jsonb)) FROM ("
            "  SELECT id, message_id, kind, payload, sent_at FROM notifications.sent "
            "  WHERE user_id = $1 ORDER BY sent_at DESC, id DESC LIMIT 100) n",
            user
        );
        return Json(HttpStatus::kOk, result.AsSingleRow<json::Value>());
    }

private:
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
                                .Append<ticketing::NotificationsConsumer>()
                                .Append<ticketing::NotificationsHandler>();
    return us::utils::DaemonMain(argc, argv, components);
}
