#pragma once

// HTTP API очереди ожидания: запись в очередь, список заявок и предложений,
// принятие предложения.

#include <string>

#include <userver/storages/postgres/postgres_fwd.hpp>

#include "common/http.hpp"

namespace ticketing {

/// POST /waitlist/entries — встать в очередь, GET — заявки пользователя.
class EntriesHandler final : public JsonHandler {
public:
    static constexpr std::string_view kName = "handler-entries";

    EntriesHandler(const us::components::ComponentConfig&, const us::components::ComponentContext&);

protected:
    Reply Handle(const us::server::http::HttpRequest& request) const override;

private:
    Reply Join(const us::server::http::HttpRequest& request, const std::string& user_id) const;
    Reply List(const std::string& user_id) const;

    us::storages::postgres::ClusterPtr pg_;
};

/// GET /waitlist/offers — предложения пользователя, новые сверху.
class OffersHandler final : public JsonHandler {
public:
    static constexpr std::string_view kName = "handler-offers";

    OffersHandler(const us::components::ComponentConfig&, const us::components::ComponentContext&);

protected:
    Reply Handle(const us::server::http::HttpRequest& request) const override;

private:
    us::storages::postgres::ClusterPtr pg_;
};

/// POST /waitlist/offers/{id}/accept — принять предложение.
class AcceptHandler final : public JsonHandler {
public:
    static constexpr std::string_view kName = "handler-offer-accept";

    AcceptHandler(const us::components::ComponentConfig&, const us::components::ComponentContext&);

protected:
    Reply Handle(const us::server::http::HttpRequest& request) const override;

private:
    us::storages::postgres::ClusterPtr pg_;
};

}  // namespace ticketing
