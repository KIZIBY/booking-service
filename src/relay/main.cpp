// Relay: читает outbox своей схемы и публикует в RabbitMQ.
// Запускается в двух экземплярах, публикует тот, кто держит лок в <schema>.distlock.

#include <cstdlib>

#include <fmt/format.h>

#include <userver/clients/dns/component.hpp>
#include <userver/components/component_context.hpp>
#include <userver/components/minimal_server_component_list.hpp>
#include <userver/engine/sleep.hpp>
#include <userver/logging/log.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/component.hpp>
#include <userver/storages/postgres/dist_lock_component_base.hpp>
#include <userver/storages/secdist/component.hpp>
#include <userver/storages/secdist/provider_component.hpp>
#include <userver/testsuite/testsuite_support.hpp>
#include <userver/urabbitmq/component.hpp>
#include <userver/utils/daemon_run.hpp>
#include <userver/yaml_config/merge_schemas.hpp>

#include "common/messaging.hpp"

namespace ticketing {

namespace pg = us::storages::postgres;

class Relay final : public pg::DistLockComponentBase {
public:
    static constexpr std::string_view kName = "relay";

    Relay(const us::components::ComponentConfig& config, const us::components::ComponentContext& context)
        : DistLockComponentBase(config, context, DisableAutostartAtBase{}),
          pg_(context.FindComponent<us::components::Postgres>("postgres-db").GetCluster()),
          rabbit_(context.FindComponent<Topology>().GetClient()),
          schema_(config["schema"].As<std::string>()),
          instance_(std::getenv("INSTANCE") ? std::getenv("INSTANCE") : "relay") {
        AutostartDistLock();
    }

    ~Relay() override { StopDistLock(); }

    static us::yaml_config::Schema GetStaticConfigSchema() {
        return us::yaml_config::MergeSchemas<pg::DistLockComponentBase>(R"(
type: object
description: outbox relay
additionalProperties: false
properties:
    schema:
        type: string
        description: postgres schema with the outbox table
)");
    }

protected:
    void DoWork() override {
        LOG_WARNING() << instance_ << " became the leader for " << schema_;
        while (!IsCancelAdvised() && !us::engine::current_task::ShouldCancel()) {
            if (PublishBatch() == 0) {
                us::engine::InterruptibleSleepFor(std::chrono::milliseconds{100});
            }
        }
    }

private:
    std::size_t PublishBatch() {
        auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
        // Без SKIP LOCKED: если старый лидер ещё держит строки, новый ждёт,
        // и порядок событий не нарушается.
        const auto rows = trx.Execute(
            pg::Query{fmt::format(
                "SELECT id, routing_key, body::text FROM {}.outbox "
                "WHERE sent_at IS NULL ORDER BY id LIMIT 50 FOR UPDATE",
                schema_
            )}
        );
        const pg::Query mark{
            fmt::format("UPDATE {}.outbox SET sent_at = clock_timestamp(), sent_by = $2 WHERE id = $1", schema_)
        };
        // RELAY_MARK_AFTER_PUBLISH=off ломает защиту: сначала отметка и COMMIT,
        // потом публикация. Падение между ними теряет событие (для хаос-теста).
        const bool safe = Enabled("RELAY_MARK_AFTER_PUBLISH");
        if (!safe) {
            for (const auto& row : rows) trx.Execute(mark, row["id"].As<std::int64_t>(), instance_);
            trx.Commit();
            for (const auto& row : rows) {
                ChaosPoint("relay: marked, not published");
                Publish(row["routing_key"].As<std::string>(), row["body"].As<std::string>());
            }
            return rows.Size();
        }
        for (const auto& row : rows) {
            Publish(row["routing_key"].As<std::string>(), row["body"].As<std::string>());
            ChaosPoint("relay: published, not marked");
            trx.Execute(mark, row["id"].As<std::int64_t>(), instance_);
        }
        trx.Commit();
        return rows.Size();
    }

    void Publish(const std::string& routing_key, const std::string& body) {
        rabbit_->PublishReliable(
            us::urabbitmq::Exchange{std::string{kExchange}}, routing_key, body,
            us::urabbitmq::MessageType::kPersistent,
            us::engine::Deadline::FromDuration(std::chrono::seconds{2})
        );
    }

    pg::ClusterPtr pg_;
    std::shared_ptr<us::urabbitmq::Client> rabbit_;
    const std::string schema_;
    const std::string instance_;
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
                                .Append<ticketing::Relay>();
    return us::utils::DaemonMain(argc, argv, components);
}
