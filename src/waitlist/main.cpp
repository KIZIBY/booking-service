// Waitlist: очереди ожидания по секциям. Полный inbox (receiver + workers)
// сохраняет порядок сообщений по мероприятию, HTTP API для пользователей.

#include <userver/clients/dns/component.hpp>
#include <userver/components/minimal_server_component_list.hpp>
#include <userver/storages/postgres/component.hpp>
#include <userver/storages/secdist/component.hpp>
#include <userver/storages/secdist/provider_component.hpp>
#include <userver/testsuite/testsuite_support.hpp>
#include <userver/urabbitmq/component.hpp>
#include <userver/utils/daemon_run.hpp>

#include "common/messaging.hpp"
#include "waitlist/api.hpp"
#include "waitlist/inbox.hpp"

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
                                .Append<ticketing::InboxReceiver>()
                                .Append<ticketing::InboxWorkers>()
                                .Append<ticketing::EntriesHandler>()
                                .Append<ticketing::OffersHandler>()
                                .Append<ticketing::AcceptHandler>();
    return us::utils::DaemonMain(argc, argv, components);
}
