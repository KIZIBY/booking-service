#include "waitlist/inbox.hpp"

#include <algorithm>
#include <chrono>

#include <fmt/format.h>

#include <userver/components/component_config.hpp>
#include <userver/components/component_context.hpp>
#include <userver/engine/sleep.hpp>
#include <userver/engine/task/cancel.hpp>
#include <userver/formats/json/exception.hpp>
#include <userver/logging/log.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/component.hpp>
#include <userver/storages/postgres/exceptions.hpp>
#include <userver/storages/postgres/io/json_types.hpp>
#include <userver/yaml_config/merge_schemas.hpp>

#include "common/http.hpp"
#include "waitlist/logic.hpp"

namespace ticketing {

namespace {

namespace pg = us::storages::postgres;
namespace json = us::formats::json;

constexpr auto kIdlePause = std::chrono::milliseconds{100};
constexpr int kDefaultWorkers = 4;

// Следующее сообщение по порядку id. Более раннее незавершённое сообщение того
// же мероприятия (в работе, ждёт повтора или DEAD) держит все последующие.
const pg::Query kClaim{
    "SELECT i.id, i.type, i.payload FROM waitlist.inbox i "
    " WHERE i.status = 'NEW' AND i.next_attempt_at <= clock_timestamp() "
    "   AND NOT EXISTS (SELECT 1 FROM waitlist.inbox p "
    "                    WHERE p.aggregate_key = i.aggregate_key AND p.id < i.id AND p.status <> 'DONE') "
    " ORDER BY i.id LIMIT 1 FOR UPDATE SKIP LOCKED"
};

// Пауза 0.5 с * 2^(attempts-1) по новому attempts; в SET attempts ещё старый.
// DEAD держит все последующие сообщения мероприятия, снимается вручную:
// UPDATE waitlist.inbox SET status = 'NEW', attempts = 0 WHERE id = ...
const pg::Query kFail{
    "UPDATE waitlist.inbox SET attempts = attempts + 1, last_error = $3, "
    "  status = CASE WHEN $2 OR attempts + 1 >= 5 THEN 'DEAD' ELSE 'NEW' END, "
    "  next_attempt_at = clock_timestamp() + interval '500 milliseconds' * power(2, attempts) "
    "WHERE id = $1 AND status = 'NEW' RETURNING status, attempts"
};

}  // namespace

// ---------- Receiver ----------

InboxReceiver::InboxReceiver(
    const us::components::ComponentConfig& config,
    const us::components::ComponentContext& context
)
    : ReliableConsumer(config, context, kWaitlistQueue),
      pg_(context.FindComponent<us::components::Postgres>("postgres-db").GetCluster()) {}

void InboxReceiver::Handle(const Message& message) {
    if (!waitlist::IsKnownType(message.type)) throw PermanentError("unknown message type " + message.type);
    if (!IsUuid(message.message_id)) throw PermanentError("message_id must be a UUID");
    std::string event_id;
    try {
        event_id = message.payload["event_id"].As<std::string>();
    } catch (const json::Exception& e) {
        throw PermanentError(fmt::format("event_id is required: {}", e.what()));
    }
    if (!IsUuid(event_id)) throw PermanentError("event_id must be a UUID");

    // Дубль из брокера отсекает UNIQUE (message_id).
    pg_->Execute(
        pg::ClusterHostType::kMaster,
        "INSERT INTO waitlist.inbox (message_id, type, aggregate_key, payload) "
        "VALUES ($1::uuid, $2, $3::uuid, $4::jsonb) ON CONFLICT (message_id) DO NOTHING",
        message.message_id, message.type, event_id, message.payload
    );
    ChaosPoint("waitlist receiver: stored, not acked");
}

// ---------- Workers ----------

InboxWorkers::InboxWorkers(
    const us::components::ComponentConfig& config,
    const us::components::ComponentContext& context
)
    : ComponentBase(config, context),
      pg_(context.FindComponent<us::components::Postgres>("postgres-db").GetCluster()) {
    const int workers = std::max(1, config["workers"].As<int>(kDefaultWorkers));
    for (int i = 0; i < workers; ++i) {
        tasks_.CriticalAsyncDetach(fmt::format("waitlist-worker-{}", i), [this] { Loop(); });
    }
}

InboxWorkers::~InboxWorkers() { tasks_.CancelAndWait(); }

us::yaml_config::Schema InboxWorkers::GetStaticConfigSchema() {
    return us::yaml_config::MergeSchemas<us::components::ComponentBase>(R"(
type: object
description: waitlist inbox workers
additionalProperties: false
properties:
    workers:
        type: integer
        description: number of worker coroutines (default 4)
)");
}

void InboxWorkers::Loop() {
    while (!us::engine::current_task::ShouldCancel()) {
        bool busy = false;
        try {
            busy = ProcessOne();
        } catch (const std::exception& e) {
            if (us::engine::current_task::ShouldCancel()) break;
            LOG_LIMITED_WARNING() << "waitlist worker failed: " << e.what();
        }
        if (!busy) us::engine::InterruptibleSleepFor(kIdlePause);
    }
}

/// true: строка была захвачена (обработана или отложена), false: работы нет.
bool InboxWorkers::ProcessOne() {
    auto trx = pg_->Begin(pg::ClusterHostType::kMaster, {});
    const auto claimed = trx.Execute(kClaim);
    if (claimed.IsEmpty()) {
        trx.Commit();
        return false;
    }
    const auto id = claimed[0]["id"].As<std::int64_t>();
    const auto type = claimed[0]["type"].As<std::string>();

    bool permanent = false;
    std::string error;
    try {
        // Точка сохранения после захвата: при ошибке откатывается только
        // обработка, а строка inbox остаётся заблокированной до записи попытки.
        trx.Execute("SAVEPOINT apply");
        waitlist::Apply(trx, type, claimed[0]["payload"].As<json::Value>());
        trx.Execute("UPDATE waitlist.inbox SET status = 'DONE' WHERE id = $1", id);
        ChaosPoint("waitlist worker: processed, before commit");
        trx.Commit();
        return true;
    } catch (const PermanentError& e) {
        permanent = true;
        error = e.what();
    } catch (const pg::DataException& e) {
        // Битое значение в payload (дата, uuid): повтор даст то же самое.
        permanent = true;
        error = e.what();
    } catch (const std::exception& e) {
        // При остановке попытку не засчитываем: строка осталась NEW.
        if (us::engine::current_task::ShouldCancel()) throw;
        error = e.what();
    }
    Fail(trx, id, type, permanent, error);
    return true;
}

void InboxWorkers::Fail(
    pg::Transaction& trx,
    std::int64_t id,
    const std::string& type,
    bool permanent,
    const std::string& error
) {
    const auto status = [&] {
        try {
            // Пока строка заблокирована, другой worker не повторит сообщение
            // без паузы и не засчитает ту же попытку второй раз.
            trx.Execute("ROLLBACK TO SAVEPOINT apply");
            auto result = trx.Execute(kFail, id, permanent, error);
            trx.Commit();
            return result;
        } catch (const std::exception& e) {
            if (us::engine::current_task::ShouldCancel()) throw;
            // Транзакция непригодна (обрыв соединения, сбой COMMIT): откат и
            // запись попытки отдельной транзакцией.
            try {
                trx.Rollback();
            } catch (const std::exception&) {
                // Соединение уже закрыто, блокировки сняты вместе с ним.
            }
            return pg_->Execute(pg::ClusterHostType::kMaster, kFail, id, permanent, error);
        }
    }();
    if (status.IsEmpty()) return;  // COMMIT всё же прошёл
    if (status[0]["status"].As<std::string>() == "DEAD") {
        LOG_ERROR() << "waitlist inbox message " << id << " (" << type << ") is DEAD, the event is quarantined: "
                    << error;
    } else {
        LOG_WARNING() << "waitlist inbox message " << id << " (" << type << ") failed, attempt "
                      << status[0]["attempts"].As<int>() << ": " << error;
    }
}

}  // namespace ticketing
