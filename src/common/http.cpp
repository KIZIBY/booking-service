#include "common/http.hpp"

#include <cctype>

#include <fmt/format.h>

#include <userver/formats/json/serialize.hpp>
#include <userver/formats/json/value_builder.hpp>
#include <userver/logging/log.hpp>
#include <userver/server/http/http_request.hpp>
#include <userver/server/http/http_response.hpp>

namespace ticketing {

namespace json = us::formats::json;
namespace pg = us::storages::postgres;

Reply Error(HttpStatus status, std::string_view text) {
    json::ValueBuilder body;
    body["error"] = std::string{text};
    return {status, json::ToString(body.ExtractValue())};
}

Reply Json(HttpStatus status, const json::Value& body) { return {status, json::ToString(body)}; }

bool IsUuid(std::string_view value) {
    if (value.size() != 36) return false;
    for (std::size_t i = 0; i < value.size(); ++i) {
        const bool dash = i == 8 || i == 13 || i == 18 || i == 23;
        if (dash ? value[i] != '-' : !std::isxdigit(static_cast<unsigned char>(value[i]))) return false;
    }
    return true;
}

std::string JsonHandler::HandleRequest(us::server::http::HttpRequest& request, us::server::request::RequestContext&)
    const {
    Reply reply;
    try {
        reply = Handle(request);
    } catch (const json::Exception& e) {
        reply = Error(HttpStatus::kBadRequest, fmt::format("invalid JSON: {}", e.what()));
    }
    request.GetHttpResponse().SetStatus(reply.status);
    request.GetHttpResponse().SetContentType("application/json");
    return reply.body;
}

namespace impl {

std::optional<Reply> ClaimIdempotencyKey(
    pg::Transaction& trx,
    std::string_view schema,
    const std::string& user_id,
    const std::string& operation,
    const std::string& key,
    const std::string& request
) {
    const auto fresh = trx.Execute(
        pg::Query{fmt::format(
            "INSERT INTO {}.idempotency (user_id, operation, key, request_hash) "
            "VALUES ($1, $2, $3, md5($4)) ON CONFLICT DO NOTHING RETURNING 1",
            schema
        )},
        user_id, operation, key, request
    );
    if (!fresh.IsEmpty()) return std::nullopt;

    const auto found = trx.Execute(
        pg::Query{fmt::format(
            "SELECT request_hash = md5($4) AS same, status_code, response FROM {}.idempotency "
            "WHERE user_id = $1 AND operation = $2 AND key = $3",
            schema
        )},
        user_id, operation, key, request
    );
    const auto saved = found[0];
    if (!saved["same"].As<bool>()) {
        return Error(HttpStatus::kConflict, "Idempotency-Key was used with another request");
    }
    return Reply{
        static_cast<HttpStatus>(saved["status_code"].As<int>()),
        saved["response"].As<std::string>(),
    };
}

void SaveIdempotentReply(
    pg::Transaction& trx,
    std::string_view schema,
    const std::string& user_id,
    const std::string& operation,
    const std::string& key,
    const Reply& reply
) {
    trx.Execute(
        pg::Query{fmt::format(
            "UPDATE {}.idempotency SET status_code = $4, response = $5 "
            "WHERE user_id = $1 AND operation = $2 AND key = $3",
            schema
        )},
        user_id, operation, key, static_cast<int>(reply.status), reply.body
    );
}

}  // namespace impl

}  // namespace ticketing
