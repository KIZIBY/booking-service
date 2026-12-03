#pragma once

// Общее для HTTP API сервисов: ответ, ошибки, проверка UUID, базовый обработчик
// и идемпотентность запросов по заголовку Idempotency-Key.

#include <optional>
#include <string>
#include <string_view>

#include <userver/formats/json/value.hpp>
#include <userver/server/handlers/http_handler_base.hpp>
#include <userver/server/http/http_status.hpp>
#include <userver/storages/postgres/transaction.hpp>

namespace ticketing {

namespace us = userver;
using us::server::http::HttpStatus;

struct Reply {
    HttpStatus status{HttpStatus::kOk};
    std::string body;
};

/// {"error": text} с указанным статусом.
Reply Error(HttpStatus status, std::string_view text);

/// JSON-тело с указанным статусом.
Reply Json(HttpStatus status, const us::formats::json::Value& body);

/// Строгая проверка формата 8-4-4-4-12.
bool IsUuid(std::string_view value);

/// Базовый обработчик: наследник возвращает Reply, статус и Content-Type
/// выставляются здесь. Необработанное исключение превращается в 500.
class JsonHandler : public us::server::handlers::HttpHandlerBase {
public:
    using HttpHandlerBase::HttpHandlerBase;

    std::string HandleRequest(us::server::http::HttpRequest& request, us::server::request::RequestContext&)
        const final;

protected:
    virtual Reply Handle(const us::server::http::HttpRequest& request) const = 0;
};

/// Регистрирует ключ запроса до изменения бизнес-данных, в той же транзакции.
/// Тот же ключ и то же тело: вернуть сохранённый ответ. Другое тело: 409.
/// Отказ (4xx) тоже сохраняется, повтор не превращается в новую попытку.
/// Таблица <schema>.idempotency создаётся функцией create_idempotency.
template <typename Action>
Reply Idempotent(
    us::storages::postgres::Transaction& trx,
    std::string_view schema,
    const std::string& user_id,
    const std::string& operation,
    const std::string& key,
    const std::string& request,
    Action&& action
);

namespace impl {

/// nullopt: ключ новый и зарегистрирован. Иначе: ответ, который надо вернуть.
std::optional<Reply> ClaimIdempotencyKey(
    us::storages::postgres::Transaction& trx,
    std::string_view schema,
    const std::string& user_id,
    const std::string& operation,
    const std::string& key,
    const std::string& request
);

void SaveIdempotentReply(
    us::storages::postgres::Transaction& trx,
    std::string_view schema,
    const std::string& user_id,
    const std::string& operation,
    const std::string& key,
    const Reply& reply
);

}  // namespace impl

template <typename Action>
Reply Idempotent(
    us::storages::postgres::Transaction& trx,
    std::string_view schema,
    const std::string& user_id,
    const std::string& operation,
    const std::string& key,
    const std::string& request,
    Action&& action
) {
    if (auto saved = impl::ClaimIdempotencyKey(trx, schema, user_id, operation, key, request)) {
        return *saved;
    }
    Reply reply = action(trx);
    impl::SaveIdempotentReply(trx, schema, user_id, operation, key, reply);
    return reply;
}

}  // namespace ticketing
