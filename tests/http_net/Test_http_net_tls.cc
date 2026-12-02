#include "TlsTestSupport.hpp"

#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>

#include <csignal>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace tls_test;
namespace http = bbt::infra::http;

namespace {
void CheckHandshakePeer(const net::Address& address, const Certificate& identity, bool reset)
{
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context(SSL_CTX_new(TLS_client_method()), SSL_CTX_free);
    TLS_CHECK(context && SSL_CTX_load_verify_locations(context.get(), identity.cert.c_str(), nullptr) == 1);
    SSL_CTX_set_verify(context.get(), SSL_VERIFY_PEER, nullptr);
    std::unique_ptr<SSL, decltype(&SSL_free)> peer(SSL_new(context.get()), SSL_free);
    TLS_CHECK(peer && SSL_set1_host(peer.get(), "localhost") == 1);
    const auto fd = ::socket(AF_INET, SOCK_STREAM, 0);
    TLS_CHECK(fd >= 0);
    auto* bio = BIO_new_socket(fd, BIO_CLOSE);
    if (!bio)
        ::close(fd);
    TLS_CHECK(bio);
    SSL_set_bio(peer.get(), bio, bio);
    const sockaddr_in endpoint{AF_INET, htons(address.Port()), {htonl(INADDR_LOOPBACK)}, {}};
    TLS_CHECK(::connect(fd, reinterpret_cast<const sockaddr*>(&endpoint), sizeof(endpoint)) == 0);
    TLS_CHECK(::fcntl(fd, F_SETFL, O_NONBLOCK) == 0);
    const int first = SSL_connect(peer.get());
    TLS_CHECK(SSL_get_error(peer.get(), first) == SSL_ERROR_WANT_READ);

    /*
     * Observe the server's first handshake flight before stalling or resetting.
     */
    pollfd readable{fd, POLLIN, 0};
    TLS_CHECK(::poll(&readable, 1, 2000) == 1);
    char record_type = 0;
    TLS_CHECK(::recv(fd, &record_type, 1, MSG_PEEK) == 1 && record_type == SSL3_RT_HANDSHAKE);
    if (reset) {
        const linger abortive{1, 0};
        TLS_CHECK(::setsockopt(fd, SOL_SOCKET, SO_LINGER, &abortive, sizeof(abortive)) == 0);
        return;
    }

    std::this_thread::sleep_for(150ms);
    TLS_CHECK(::fcntl(fd, F_SETFL, 0) == 0);
    const timeval timeout{2, 0};
    TLS_CHECK(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
    TLS_CHECK(SSL_connect(peer.get()) == 1);
}

// clang-format off
}
// clang-format on

int main()
{
    std::signal(SIGPIPE, SIG_IGN);
    return Run([] {
        Certificate identity;
        Host host;
        std::shared_ptr<net::ISource> source = std::make_shared<net::TlsSource>(host.client, identity.Client());
        std::shared_ptr<net::IAcceptor> acceptor = std::make_shared<net::TlsAcceptor>(host.server, identity.Server());
        auto server = http::Server::Create(acceptor, [](auto, http::IncomingRequest request) {
            return bbt::infra::result<http::Response>::ok({200, {}, request.target});
        });
        TLS_CHECK(server && server.value()->Start());
        CheckHandshakePeer(host.Address(), identity, false);
        CheckHandshakePeer(host.Address(), identity, true);
        http::ClientOptions options;
        options.base_url = "http://127.0.0.1:" + std::to_string(host.Address().Port());
        auto client = http::Client::Create(source, options);
        TLS_CHECK(client);
        auto response = Take(StartCo([&] {
            bbt::infra::CallOptions call;
            call.deadline = Until().deadline;
            return bbt_co_await client.value()->Get("/tls", {}, call);
        }));
        TLS_CHECK(response && response.value().status_code == 200 && response.value().body == "/tls");
        TLS_CHECK(client.value()->Close(bbt::infra::CloseOptions::Immediate()));
        TLS_CHECK(server.value()->Close(bbt::infra::CloseOptions::Immediate()));
    });
}
