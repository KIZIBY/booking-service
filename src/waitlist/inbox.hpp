#pragma once

// Полный inbox Waitlist: receiver сохраняет сообщения из брокера в таблицу,
// workers применяют их по порядку внутри мероприятия.

#include <cstdint>
#include <string>

#include <userver/components/component_base.hpp>
#include <userver/concurrent/background_task_storage.hpp>
#include <userver/storages/postgres/postgres_fwd.hpp>
#include <userver/yaml_config/schema.hpp>

#include "common/messaging.hpp"

namespace ticketing {

/// Только INSERT в waitlist.inbox. Ack после COMMIT, обработка позже в workers.
class InboxReceiver final : public ReliableConsumer {
public:
    static constexpr std::string_view kName = "waitlist-receiver";

    InboxReceiver(const us::components::ComponentConfig&, const us::components::ComponentContext&);

private:
    void Handle(const Message& message) override;

    us::storages::postgres::ClusterPtr pg_;
};

/// N корутин: захват строки inbox, обработка и DONE в одной транзакции.
class InboxWorkers final : public us::components::ComponentBase {
public:
    static constexpr std::string_view kName = "waitlist-workers";

    InboxWorkers(const us::components::ComponentConfig&, const us::components::ComponentContext&);
    ~InboxWorkers() override;

    static us::yaml_config::Schema GetStaticConfigSchema();

private:
    void Loop();
    bool ProcessOne();
    /// Отменяет обработку до точки сохранения и записывает попытку (attempts, пауза, DEAD).
    void Fail(
        us::storages::postgres::Transaction& trx,
        std::int64_t id,
        const std::string& type,
        bool permanent,
        const std::string& error
    );

    us::storages::postgres::ClusterPtr pg_;
    // Последним полем: задачи останавливаются раньше, чем умирает то, что они используют.
    us::concurrent::BackgroundTaskStorage tasks_;
};

}  // namespace ticketing
