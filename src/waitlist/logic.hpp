#pragma once

// Логика очереди ожидания: блокировка очереди, распределение мест пула и
// применение сообщений из inbox. Всё работает в транзакции вызывающего.

#include <optional>
#include <string>
#include <string_view>

#include <userver/formats/json/value.hpp>
#include <userver/storages/postgres/transaction.hpp>

#include "common/messaging.hpp"

namespace ticketing::waitlist {

inline constexpr std::string_view kSchema = "waitlist";

/// Блокирует строку очереди FOR UPDATE. nullopt: очереди нет, иначе признак closed.
std::optional<bool> LockQueue(
    us::storages::postgres::Transaction& trx,
    const std::string& event_id,
    const std::string& section
);

/// Распределение пула по заявкам FIFO. Строка очереди уже заблокирована.
void Allocate(
    us::storages::postgres::Transaction& trx,
    const std::string& event_id,
    const std::string& section,
    bool closed
);

/// Типы сообщений, которые принимает очередь ожидания.
bool IsKnownType(std::string_view type);

/// Применяет сообщение из inbox. PermanentError: повтор не поможет.
void Apply(
    us::storages::postgres::Transaction& trx,
    const std::string& type,
    const us::formats::json::Value& payload
);

}  // namespace ticketing::waitlist
