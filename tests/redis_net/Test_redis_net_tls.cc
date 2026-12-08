#include "TlsTestSupport.hpp"

#include <bbt/infra/redis/CoRedisCli.hpp>

#include <system_error>

using namespace tls_test;
namespace redis = bbt::infra::redis;

int main()
{
    return Run([] {
        Certificate identity;
        Host host;
        std::shared_ptr<net::ISource> source = std::make_shared<net::TlsSource>(host.client, identity.Client());
        std::shared_ptr<net::IAcceptor> acceptor = std::make_shared<net::TlsAcceptor>(host.server, identity.Server());
        auto client = redis::CoRedisCli::Create(source, host.Address());
        TLS_CHECK(client);
        const std::string command = "*2\r\n$3\r\nGET\r\n$3\r\ntls\r\n";
        auto peer = StartCo([&] {
            auto [error, connection] = acceptor->Accept(Until());
            TLS_CHECK(!error && connection && connection->Valid());
            TLS_CHECK(!connection->IsReleased());
            TLS_CHECK(ReadBytes(*connection, command.size()) == command);
            WriteBytes(*connection, std::string("$3\r\na\0b\r\n", 9));
            auto [tail, closed] = connection->CoRead(Until());

            /**
             * Immediate close skips TLS close_notify, so the peer sees an unauthenticated EOF.
             */
            TLS_CHECK(tail.Empty() && closed == std::errc::protocol_error);
            auto close = bbt::infra::CloseOptions::Immediate();
            close.wait_release = true;
            close.deadline = Until().deadline;
            TLS_CHECK(!connection->Close(close));
            TLS_CHECK(connection->IsReleased());
        });
        Take(StartCo([&] {
            bbt::infra::CallOptions call;
            call.deadline = Until().deadline;
            TLS_CHECK(bbt_co_await client.value()->Connect(call));
            auto response = bbt_co_await client.value()->Get("tls", call);
            TLS_CHECK(response && response.value() && *response.value() == std::string("a\0b", 3));
            TLS_CHECK(client.value()->Close());
        }));
        Take(std::move(peer));
    });
}
