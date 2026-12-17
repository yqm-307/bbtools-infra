#include "TlsTestSupport.hpp"

#include <bbt/coroutine/sync/CoSignal.hpp>
#include <bbt/infra/rpc/CoRpcClient.hpp>
#include <bbt/infra/rpc/CoRpcServer.hpp>

#include <csignal>

#include <fcntl.h>
#include <netinet/in.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace tls_test;
namespace rpc = bbt::infra::rpc;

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
        Host listener;
        Host dialer(false);
        std::shared_ptr<net::ISource> listener_source =
            std::make_shared<net::TlsSource>(listener.client, identity.Client());
        std::shared_ptr<net::ISource> dialer_source =
            std::make_shared<net::TlsSource>(dialer.client, identity.Client());
        std::shared_ptr<net::IAcceptor> acceptor =
            std::make_shared<net::TlsAcceptor>(listener.server, identity.Server());
        const auto address = listener.Address();
        auto started = std::make_shared<std::promise<void>>();
        auto ready = started->get_future();
        auto admission = std::make_shared<std::promise<rpc::AdmissionItem>>();
        auto received = admission->get_future();
        co::sync::CoSignal peer_done;
        co::sync::CoSignal reply_done;

        /* 先写对端结果，再用 peer_done 发布给 RPC 所有者。 */
        bool peer_ok = false;
        auto rpc_done = StartCo([&, started = std::move(started), admission] {
            rpc::ClientOptions options;
            options.SetLocalIdentity("tls-client").SetTrustedNetworkPlaintext(true);
            auto client = rpc::CoRpcClient::Create(dialer_source, options);
            options.SetLocalIdentity("tls-server");
            auto owner = rpc::CoRpcClient::Create(listener_source, options);
            TLS_CHECK(client && owner);
            rpc::ServerOptions server_options;
            server_options.SetListenAddress(address);
            auto server = rpc::CoRpcServer::Create(
                acceptor,
                owner.value(),
                [admission](rpc::AdmissionItem&& item) {
                    admission->set_value(std::move(item));
                    return bbt::infra::result<void>::ok();
                },
                server_options);
            TLS_CHECK(server && server.value()->Start());
            started->set_value();
            TLS_CHECK(bbt_co_await peer_done.Wait(Until(10s)) == co::WaitStatus::Completed);
            if (!peer_ok)
                return;
            rpc::Request request("echo", "tls");
            request.SetRequestId("tls-1")
                .SetReply(rpc::ReplyMode::Required)
                .SetOrderingKey("tls")
                .SetSequence(1)
                .SetRequestSchema("req")
                .SetResponseSchema("resp");
            request.SetPayload({'t', 0, 's'});
            const auto target = "tcp://127.0.0.1:" + std::to_string(address.Port());
            bbt::infra::CallOptions call;
            call.deadline = Until().deadline;
            const auto response = bbt_co_await client.value()->Call(target, request, call);
            if (!response)
                throw std::runtime_error(response.error().message);
            TLS_CHECK(response.value().Payload() == request.Payload());
            TLS_CHECK(bbt_co_await reply_done.Wait(Until()) == co::WaitStatus::Completed);
            TLS_CHECK(server.value()->Close());
            TLS_CHECK(client.value()->Close());
            TLS_CHECK(owner.value()->Close());
        });

        /**
         * OpenSSL 对端的阻塞操作、future 等待和 Host 线程回收都留在原生侧。
         */
        try {
            Take(std::move(ready));
            CheckHandshakePeer(address, identity, false);
            CheckHandshakePeer(address, identity, true);
            peer_ok = true;
            peer_done.Notify();
            TLS_CHECK(received.wait_for(2s) == std::future_status::ready);
            Take(StartCo([item = received.get()]() mutable {
                TLS_CHECK(item.reply);
                auto response = rpc::Response::FromRequest(item.request);
                response.SetPayload(item.request.Payload());
                TLS_CHECK(bbt_co_await item.reply->Complete(std::move(response)));
                if (item.lease)
                    (void)item.lease->Release();
            }));
        } catch (...) {
            peer_done.Notify();
            reply_done.Notify();
            Take(std::move(rpc_done));
            throw;
        }
        reply_done.Notify();
        Take(std::move(rpc_done));
    });
}
