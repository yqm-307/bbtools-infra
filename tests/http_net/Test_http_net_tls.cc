#include "TlsTestSupport.hpp"

#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>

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

class ForwardedConnection final : public net::IConnection {
public:
    explicit ForwardedConnection(std::shared_ptr<net::IConnection> inner)
        : m_inner(std::move(inner))
    {
    }

    std::error_code CoRead(net::Buffer& out, const bbt::coroutine::WaitOptions& options) override
    {
        ++read_calls;
        return m_inner->CoRead(out, options);
    }

    std::error_code TryRead(net::Buffer& out) override { return m_inner->TryRead(out); }

    std::error_code AsyncWrite(std::string data) override { return m_inner->AsyncWrite(std::move(data)); }

    std::tuple<std::size_t, std::error_code> CoWrite(
        std::string data,
        const bbt::coroutine::WaitOptions& options) override
    {
        return m_inner->CoWrite(std::move(data), options);
    }

    std::error_code Close(const net::ConnectionCloseOptions& options = {}, std::error_code reason = {}) override
    {
        ++close_calls;
        return m_inner->Close(options, reason);
    }

    net::ConnectionStatus Status() const override { return m_inner->Status(); }

    std::atomic<unsigned> read_calls{0};
    std::atomic<unsigned> close_calls{0};

private:
    std::shared_ptr<net::IConnection> m_inner;
};

/**
 * 透明代理来源：只转发，物理能力与结果原样透传，不改变任何 adapter 语义。
 */
class ProxySource final : public net::ISource, public net::IPhysicalDialSource {
public:
    explicit ProxySource(std::shared_ptr<net::ISource> source)
        : m_source(std::move(source))
    {
    }

    net::ConnectionResult Connect(const net::Address& address, const bbt::coroutine::WaitOptions& options) override
    {
        return m_source->Connect(address, options);
    }

    bool SupportsTransportHandoff() const noexcept override
    {
        const auto* physical = dynamic_cast<const net::IPhysicalDialSource*>(m_source.get());
        return physical && physical->SupportsTransportHandoff();
    }

    net::PhysicalDialResult ConnectPhysical(
        const net::Address& address,
        const bbt::coroutine::WaitOptions& options,
        net::PhysicalDialReservation reservation) override
    {
        auto* physical = dynamic_cast<net::IPhysicalDialSource*>(m_source.get());
        if (!physical) {
            return {std::make_error_code(std::errc::operation_not_supported), {}, {}, {}};
        }
        auto forwarded_options = options;
        auto result = physical->ConnectPhysical(address, forwarded_options, std::move(reservation));
        ++physical_calls;
        auto forwarded = std::make_shared<ForwardedConnection>(std::move(result.connection));
        last_connection = forwarded;
        result.connection = std::move(forwarded);
        return result;
    }

    bool IsRunning() const noexcept override { return m_source->IsRunning(); }

    bool IsStopped() const noexcept override { return m_source->IsStopped(); }

    net::RoleDomain GetDomain() const noexcept override { return m_source->GetDomain(); }

    std::atomic<unsigned> physical_calls{0};
    std::weak_ptr<net::IConnection> last_connection;

private:
    std::shared_ptr<net::ISource> m_source;
};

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

        /* 成功路径同样经过透明代理包装：TLS 能力经代理透传，结果按能力交付。 */
        auto proxy = std::make_shared<ProxySource>(host.client);
        std::shared_ptr<net::ISource> source = std::make_shared<net::TlsSource>(proxy, identity.Client());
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
        TLS_CHECK(proxy->physical_calls.load() >= 1);
        auto business_connection = proxy->last_connection.lock();
        TLS_CHECK(business_connection);
        TLS_CHECK(!std::dynamic_pointer_cast<net::TcpConnectionHandle>(business_connection));
        auto forwarded = std::dynamic_pointer_cast<ForwardedConnection>(business_connection);
        TLS_CHECK(forwarded && forwarded->read_calls.load() > 0);
        TLS_CHECK(client.value()->Close(bbt::infra::CloseOptions::Immediate()));
        TLS_CHECK(forwarded->close_calls.load() > 0);
        std::cout << "tls proxy business connection=forwarded read=1 close=1 transport=preserved\n";
        TLS_CHECK(server.value()->Close(bbt::infra::CloseOptions::Immediate()));
    });
}
