#include "CancelTarget.hpp"
#include "TlsTestSupport.hpp"
#include "SocketIdentity.hpp"

#include <atomic>
#include <cerrno>
#include <csignal>

#include <netinet/in.h>
#include <openssl/ssl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>

using namespace tls_test;
using net::EngineTestAccess;
using net::NetErrc;
using std::errc;

namespace {
constexpr std::size_t kRecord = 16384;
constexpr std::size_t kOverhead = 29;
constexpr std::size_t kPartial = 13;

/* The selected TCP owner still sends the admitted prefix to the real peer. */
std::atomic<int> selected_fd{-1};
std::atomic<std::size_t> wire_bytes{0};
std::atomic<std::size_t> wire_budget{0};
std::atomic<unsigned> send_calls{0};
std::atomic<unsigned> encrypted_records{0};
std::atomic<int> send_failure{EAGAIN};
std::atomic<bool> cleartext_seen{false};
std::atomic<bool> saw_sni{false};

// clang-format off
}
// clang-format on

extern "C" ssize_t __real_sendmsg(int, const msghdr*, int);

extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr* message, int flags)
{
    if (fd != selected_fd.load())
        return __real_sendmsg(fd, message, flags);
    ++send_calls;
    const auto* first = static_cast<const unsigned char*>(message->msg_iov[0].iov_base);
    if (wire_bytes == 0 && first[0] != SSL3_RT_APPLICATION_DATA)
        cleartext_seen = true;
    auto remaining = wire_budget.load();
    if (remaining == 0) {
        errno = send_failure.load();
        return -1;
    }
    iovec iov[64];
    auto bounded = *message;
    bounded.msg_iov = iov;
    bounded.msg_iovlen = 0;
    for (std::size_t i = 0; i < message->msg_iovlen && remaining && i < std::size(iov); ++i) {
        auto slice = message->msg_iov[i];
        slice.iov_len = std::min(remaining, slice.iov_len);
        remaining -= slice.iov_len;
        iov[bounded.msg_iovlen++] = slice;
    }
    const auto sent = __real_sendmsg(fd, &bounded, flags);
    if (sent > 0) {
        wire_budget.fetch_sub(sent);
        wire_bytes.fetch_add(sent);
    }
    return sent;
}

extern "C" int __real_SSL_write(SSL*, const void*, int);

extern "C" int __wrap_SSL_write(SSL* ssl, const void* data, int length)
{
    if (selected_fd.load() >= 0)
        ++encrypted_records;
    return __real_SSL_write(ssl, data, length);
}

extern "C" int __real_SSL_do_handshake(SSL*);

extern "C" int __wrap_SSL_do_handshake(SSL* ssl)
{
    const auto count = __real_SSL_do_handshake(ssl);
    if (count == 1 && SSL_is_server(ssl)) {
        const auto* name = SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name);
        saw_sni = name && std::string_view(name) == "localhost";
    }
    return count;
}

namespace {
using bbt_net_test::SocketIdentity;

struct Pair {
    Certificate identity;
    Host listener;
    Host dialer{false};
    net::TlsSource tls_source{dialer.client, identity.Client()};
    net::TlsAcceptor tls_acceptor{listener.server, identity.Server()};
    net::ISource& source = tls_source;
    net::IAcceptor& acceptor = tls_acceptor;

    auto Connect()
    {
        auto pending = StartCo([&] { return acceptor.Accept(Until()); });
        auto client = Take(StartCo([&] { return source.Connect(listener.Address(), Until()); }));
        auto server = Take(std::move(pending));
        Delivered(client);
        Delivered(server);
        return std::make_pair(std::move(client), std::move(server));
    }
};

struct SendTap {
    explicit SendTap(Host& dialer, std::size_t budget, int error = EAGAIN)
    {
        const auto fd = EngineTestAccess::FirstConnectionFd(*dialer.engine);
        TLS_CHECK(fd >= 0);
        wire_bytes = 0;
        send_calls = 0;
        encrypted_records = 0;
        wire_budget = budget;
        send_failure = error;
        cleartext_seen = false;
        selected_fd = fd;
    }

    ~SendTap() { selected_fd = -1; }
};

void RejectRetry(net::IConnection& connection)
{
    const auto [count, error] = connection.CoWrite("forbidden retry", Until());
    TLS_CHECK(count == 0 && error);
    TLS_CHECK(connection.AsyncWrite("forbidden async retry"));
}

void Roundtrip()
{
    Pair pair;
    TLS_CHECK(pair.source.GetDomain().SameDomain(pair.dialer.client->GetDomain()));
    TLS_CHECK(pair.acceptor.GetDomain().SameDomain(pair.listener.server->GetDomain()));
    const auto [client, server] = pair.Connect();
    TLS_CHECK(saw_sni);
    SendTap tap(pair.dialer, 65536);
    const SocketIdentity dialed(EngineTestAccess::FirstConnectionFd(*pair.dialer.engine));
    TLS_CHECK(dialed.IsOpen());
    Take(StartCo([&] {
        std::string request(40000, 'x');
        request[16384] = '\0';
        WriteBytes(*std::get<1>(client), request);
        TLS_CHECK(ReadBytes(*std::get<1>(server), request.size()) == request);
        TLS_CHECK(wire_bytes == request.size() + 3 * kOverhead && !cleartext_seen);
        TLS_CHECK(!std::get<1>(server)->AsyncWrite("encrypted reply"));
        TLS_CHECK(ReadBytes(*std::get<1>(client), 15) == "encrypted reply");
        TLS_CHECK(
            std::get<1>(client)->Close(net::ConnectionCloseOptions::ObserveClosed(Until(30ms))) == errc::timed_out);
        TLS_CHECK(!std::get<1>(client)->IsClosed() && !std::get<1>(client)->IsReleased());
        TLS_CHECK(dialed.IsOpen());
        TLS_CHECK(
            std::get<1>(client)->Close(bbt::infra::CloseOptions::Graceful(Until().deadline)) == errc::invalid_argument);
        WriteBytes(*std::get<1>(client), "tail");
        TLS_CHECK(ReadBytes(*std::get<1>(server), 4) == "tail");
        Release(client);
        TLS_CHECK(dialed.IsClosed());
        auto [rest, eof] = std::get<1>(server)->CoRead(Until());
        TLS_CHECK(rest.Empty() && eof == errc::protocol_error);
        RejectRetry(*std::get<1>(server));
        Release(server);
    }));
}

void HandshakeRejected(std::string_view kind)
{
    Pair pair;
    Certificate other;
    auto options = pair.identity.Client();
    if (kind == "hostname")
        options.server_name = "wrong.test";
    if (kind == "trust")
        options.ca_file = other.cert;
    if (kind == "client_key") {
        options.certificate_chain_file = pair.identity.cert;
        options.private_key_file = other.key;
    }
    net::TlsSource source(pair.dialer.client, options);
    net::TlsAcceptor bad_key(pair.listener.server, {pair.identity.cert, other.key});
    auto pending = StartCo([&] { return (kind == "key" ? bad_key : pair.tls_acceptor).Accept(Until()); });
    auto client = Take(StartCo([&] { return source.Connect(pair.listener.Address(), Until()); }));
    auto server = Take(std::move(pending));
    TLS_CHECK(!std::get<1>(client));
    TLS_CHECK(!std::get<1>(server));
    if (kind == "key")
        TLS_CHECK(std::get<0>(server) == errc::invalid_argument);
    else
        TLS_CHECK(std::get<0>(client) == errc::protocol_error);
}

void HandshakeWait(bool cancel)
{
    Pair pair;
    auto client_options = pair.identity.Client();
    client_options.handshake_timeout = cancel ? 3s : 100ms;
    net::TlsSource source(pair.dialer.client, client_options);
    auto shutdown = std::make_shared<std::promise<void>>();
    auto resume = std::make_shared<std::promise<void>>();
    EngineTestAccess::SetShutdownBarrierOnce(*pair.dialer.engine, [shutdown, resume] {
        shutdown->set_value();
        if (resume->get_future().wait_for(4s) != std::future_status::ready)
            std::terminate();
    });
    auto caller = std::make_shared<std::promise<co::detail::Coroutine*>>();
    EngineTestAccess::ArmHook(
        *pair.dialer.engine,
        net::HookPoint::AfterDialSubmitBeforeAttach,
        [caller] { caller->set_value(g_bbt_tls_coroutine_co); },
        true);
    const auto started = std::chrono::steady_clock::now();
    auto connecting = StartCo([&] { return source.Connect(pair.listener.Address(), Until(3s)); });
    auto* coroutine = Take(caller->get_future());
    auto plain = Take(StartCo([&] { return pair.listener.server->Accept(Until()); }));
    Delivered(plain);
    Take(StartCo([&] {
        auto [hello, error] = std::get<1>(plain)->CoRead(Until());
        std::string bytes;
        hello.AppendTo(bytes);
        TLS_CHECK(!error && bytes.size() >= 5 && bytes.front() == SSL3_RT_HANDSHAKE);
    }));
    if (cancel)
        coroutine->RequestCancel();
    const auto failed = Take(std::move(connecting));
    Take(shutdown->get_future());
    SocketIdentity socket;
    try {
        TLS_CHECK(std::get<0>(failed) == (cancel ? errc::operation_canceled : errc::timed_out));
        if (!cancel) {
            const auto elapsed = std::chrono::steady_clock::now() - started;
            TLS_CHECK(elapsed >= 80ms && elapsed < 1s);
        }
        TLS_CHECK(!std::get<1>(failed));
        socket = SocketIdentity(EngineTestAccess::FirstConnectionFd(*pair.dialer.engine));
        TLS_CHECK(socket.IsOpen());
    } catch (...) {
        resume->set_value();
        throw;
    }
    resume->set_value();
    Await([&] { return EngineTestAccess::FirstConnectionFd(*pair.dialer.engine) == -1 && socket.IsClosed(); });
    Take(StartCo([&] {
        Release(plain);
        const auto deadline = Until(150ms);
        const auto extra = pair.acceptor.Accept(deadline);
        TLS_CHECK(std::get<0>(extra) == errc::timed_out && !std::get<1>(extra));
        TLS_CHECK(std::chrono::steady_clock::now() >= deadline.deadline);
    }));
}

class CloseGate final : public net::RawHandler {
public:
    std::promise<std::error_code> entered;
    std::promise<void> resume;

    void OnClose(std::shared_ptr<net::Connection>, std::error_code reason) override
    {
        if (!armed.exchange(false))
            return;
        entered.set_value(reason);
        if (resume.get_future().wait_for(4s) != std::future_status::ready)
            std::terminate();
    }

    std::atomic<bool> armed{false};
};

void MutualTls(std::string_view kind)
{
    Certificate server_identity;
    Certificate trusted_client("client.test");
    Certificate untrusted_client("client.test");
    const bool accepted = kind == "mtls_roundtrip";
    auto gate = std::make_shared<CloseGate>();
    Host listener(true, accepted ? nullptr : gate);

    /* A raw close handler on the listener excludes coroutine dialing on that Engine. */
    auto separate_dialer = accepted ? nullptr : std::make_unique<Host>(false);
    auto& dialer = separate_dialer ? *separate_dialer : listener;
    auto client_options = server_identity.Client();
    if (kind != "mtls_missing") {
        const auto& client_identity = kind == "mtls_untrusted" ? untrusted_client : trusted_client;
        client_options.certificate_chain_file = client_identity.cert;
        client_options.private_key_file = client_identity.key;
    }
    auto server_options = server_identity.Server();
    server_options.client_ca_file = trusted_client.cert;
    net::TlsSource tls_source(dialer.client, client_options);
    net::TlsAcceptor tls_acceptor(listener.server, server_options);
    net::ISource& source = tls_source;
    net::IAcceptor& acceptor = tls_acceptor;
    TLS_CHECK(source.GetDomain().SameDomain(dialer.client->GetDomain()));
    TLS_CHECK(acceptor.GetDomain().SameDomain(listener.server->GetDomain()));
    TLS_CHECK(source.GetDomain().SameDomain(acceptor.GetDomain()) == accepted);

    gate->armed = !accepted;
    const auto address = listener.Address();
    auto connecting = StartCo([&] { return source.Connect(address, Until()); });
    const auto server = Take(StartCo([&] { return acceptor.Accept(Until()); }));
    if (!accepted) {
        const auto reason = Take(gate->entered.get_future());
        try {
            TLS_CHECK(reason == errc::protocol_error && std::get<0>(server) == reason && !std::get<1>(server));
        } catch (...) {
            gate->resume.set_value();
            throw;
        }
        gate->resume.set_value();
        const auto client = Take(std::move(connecting));
        TLS_CHECK(std::get<0>(client) && !std::get<1>(client));
        return;
    }

    const auto client = Take(std::move(connecting));
    Delivered(client);
    Delivered(server);
    TLS_CHECK(saw_sni);
    Take(StartCo([&] {
        WriteBytes(*std::get<1>(client), "request");
        TLS_CHECK(ReadBytes(*std::get<1>(server), 7) == "request");
        WriteBytes(*std::get<1>(server), "reply");
        TLS_CHECK(ReadBytes(*std::get<1>(client), 5) == "reply");
        Release(client);
        const auto [tail, error] = std::get<1>(server)->CoRead(Until());
        TLS_CHECK(tail.Empty() && error == errc::protocol_error);
        TLS_CHECK(!std::get<1>(server)->Close(net::ConnectionCloseOptions::ObserveClosed(Until())));
        Release(server);
    }));
}

void WriteCase(std::string_view kind)
{
    Pair pair;
    const auto [client, server] = pair.Connect();
    const bool pressure = kind == "pressure_timeout" || kind == "pressure_cancel";
    const SocketIdentity dialed(EngineTestAccess::FirstConnectionFd(*pair.dialer.engine));
    TLS_CHECK(dialed.IsOpen());
    const bool cancel = kind == "pressure_cancel" || kind == "zero_cancel";
    const bool partial = kind == "partial";
    const bool deferred = kind == "deferred";
    const bool failure = kind == "zero_failure" || partial || deferred;
    const std::string complete(kRecord, 'a');
    const std::string payload = partial ? complete + std::string(kRecord, 'b') + "never sent" : "first record";
    const std::size_t prefix = partial ? kRecord + kOverhead + kPartial : 0;
    {
        SendTap tap(pair.dialer, prefix, failure && !deferred ? EPIPE : EAGAIN);
        if (pressure || deferred) {
            TLS_CHECK(!std::get<1>(client)->AsyncWrite("queued"));
            Await([] { return send_calls.load() != 0; });
        }
        if (pressure)
            TLS_CHECK(std::get<1>(client)->AsyncWrite("must not queue") == errc::no_buffer_space);
        if (deferred) {
            TLS_CHECK(!std::get<1>(client)->IsClosed() && !std::get<1>(client)->IsReleased());
            TLS_CHECK(dialed.IsOpen());
            send_failure = EPIPE;
        }

        co::detail::Coroutine* coroutine = nullptr;
        std::future<co::detail::Coroutine*> ready;
        if (cancel) {
            auto caller = std::make_shared<std::promise<co::detail::Coroutine*>>();
            ready = caller->get_future();
            EngineTestAccess::ArmHook(
                *pair.dialer.engine,
                net::HookPoint::AfterWriteRegistered,
                [caller] { caller->set_value(g_bbt_tls_coroutine_co); },
                true);
        }
        if (!deferred) {
            auto pending =
                StartCo([&] { return std::get<1>(client)->CoWrite(payload, Until(cancel || failure ? 3s : 100ms)); });
            if (cancel) {
                coroutine = Take(std::move(ready));
                Await([] { return send_calls.load() != 0; });
                coroutine->RequestCancel();
            }
            const auto [count, error] = Take(std::move(pending));
            TLS_CHECK(error == (cancel ? errc::operation_canceled : failure ? errc::broken_pipe : errc::timed_out));
            TLS_CHECK(count == (partial ? complete.size() : 0));
        }
        TLS_CHECK(wire_bytes == prefix && !cleartext_seen);
        TLS_CHECK(encrypted_records == (partial ? 2u : 1u));
        if (pressure) {
            TLS_CHECK(!std::get<1>(client)->IsClosed() && !std::get<1>(client)->IsReleased());
            TLS_CHECK(dialed.IsOpen());
            wire_budget = 65536;
            Take(StartCo([&] {
                WriteBytes(*std::get<1>(client), "reused");
                TLS_CHECK(ReadBytes(*std::get<1>(server), 12) == "queuedreused");
                Release(client);
                TLS_CHECK(dialed.IsClosed());
                Release(server);
            }));
            TLS_CHECK(wire_bytes == 12 + 2 * kOverhead);
            TLS_CHECK(encrypted_records == 2);
            return;
        }
        Take(StartCo([&] {
            TLS_CHECK(!std::get<1>(client)->Close(net::ConnectionCloseOptions::ObserveClosed(Until())));
            RejectRetry(*std::get<1>(client));
            TLS_CHECK(wire_bytes == prefix);
            if (partial)
                TLS_CHECK(ReadBytes(*std::get<1>(server), complete.size()) == complete);
            auto [tail, error] = std::get<1>(server)->CoRead(Until());
            TLS_CHECK(tail.Empty() && error && error != errc::timed_out);
            Release(client);
            TLS_CHECK(dialed.IsClosed());
            Release(server);
            TLS_CHECK(wire_bytes == prefix);
            TLS_CHECK(encrypted_records == (partial ? 2u : 1u));
        }));
    }
    const auto [fresh, peer] = pair.Connect();
    Take(StartCo([&] {
        WriteBytes(*std::get<1>(fresh), "fresh");
        TLS_CHECK(ReadBytes(*std::get<1>(peer), 5) == "fresh");
        Release(fresh);
        Release(peer);
    }));
}

void BadPeerThenGoodPeer()
{
    Pair pair;
    const auto address = pair.listener.Address();
    const sockaddr_in peer_address{AF_INET, htons(address.Port()), {htonl(INADDR_LOOPBACK)}, {}};
    const auto peer_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    TLS_CHECK(peer_fd >= 0);
    TLS_CHECK(::connect(peer_fd, reinterpret_cast<const sockaddr*>(&peer_address), sizeof(peer_address)) == 0);
    auto bad_wait = StartCo([&] { return pair.acceptor.Accept(Until()); });
    ::close(peer_fd);
    const auto bad = Take(std::move(bad_wait));
    TLS_CHECK(!std::get<1>(bad) && std::get<0>(bad) == errc::protocol_error);

    const auto [client, server] = pair.Connect();
    Take(StartCo([&] {
        WriteBytes(*std::get<1>(client), "after-bad-peer");
        TLS_CHECK(ReadBytes(*std::get<1>(server), 14) == "after-bad-peer");
        Release(client);
        Release(server);
    }));
}

void ReleaseFence()
{
    Certificate identity;
    auto gate = std::make_shared<CloseGate>();
    Host listener(true, gate);
    Host dialer(false);
    net::TlsAcceptor acceptor(listener.server, identity.Server());
    net::TlsSource source(dialer.client, identity.Client());
    auto connecting = StartCo([&] { return source.Connect(listener.Address(), Until()); });
    auto server = Take(StartCo([&] { return acceptor.Accept(Until()); }));
    auto client = Take(std::move(connecting));
    Delivered(client);
    Delivered(server);
    auto registered = bbt_net_test::ObserveRegistration(*dialer.engine, net::HookPoint::AfterCloseRegistered);
    bbt_net_test::CancelTarget target;
    auto waiting = StartCo(target.Protect(
        [conn = std::get<1>(client)] { return conn->Close(net::ConnectionCloseOptions::ObserveClosed(Until())); }));
    TLS_CHECK(registered.wait_for(3s) == std::future_status::ready);
    target.RequestCancel();
    TLS_CHECK(Take(std::move(waiting)) == errc::operation_canceled);
    Take(StartCo([&] {
        WriteBytes(*std::get<1>(client), "alive");
        TLS_CHECK(ReadBytes(*std::get<1>(server), 5) == "alive");
    }));

    const SocketIdentity socket(EngineTestAccess::FirstConnectionFd(*listener.engine));
    TLS_CHECK(socket.IsOpen());
    SendTap tap(listener, 0, EPIPE);
    gate->armed = true;
    auto writing = StartCo([&] { return std::get<1>(server)->CoWrite("retire", Until()); });
    const auto reason = Take(gate->entered.get_future());
    try {
        TLS_CHECK(reason == errc::broken_pipe);
        TLS_CHECK(std::get<1>(server)->IsClosed());
        TLS_CHECK(socket.IsClosed());

        /**
         * OnClose runs after the fd closes, but before the owner publishes release.
         */
        TLS_CHECK(!std::get<1>(server)->IsReleased());
        Take(StartCo(
            [&] { TLS_CHECK(!std::get<1>(server)->Close(net::ConnectionCloseOptions::ObserveClosed(Until()))); }));
        TLS_CHECK(!std::get<1>(server)->Close({}, std::make_error_code(errc::permission_denied)));
        const auto [count, error] = Take(std::move(writing));
        TLS_CHECK(count == 0 && error == errc::broken_pipe);
        const auto calls = send_calls.load();
        Take(StartCo([&] { RejectRetry(*std::get<1>(server)); }));
        TLS_CHECK(send_calls == calls && wire_bytes == 0);
    } catch (...) {
        gate->resume.set_value();
        throw;
    }
    gate->resume.set_value();
    Take(StartCo([&] {
        Release(client);
        Release(server);
        TLS_CHECK(socket.IsClosed());
    }));
}

void PeerAlert()
{
    Pair pair;

    struct Socket {
        int fd = ::socket(AF_INET, SOCK_STREAM, 0);

        ~Socket()
        {
            if (fd >= 0)
                ::close(fd);
        }
    } socket;

    TLS_CHECK(socket.fd >= 0);
    timeval limit{3, 0};
    TLS_CHECK(::setsockopt(socket.fd, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit)) == 0);
    TLS_CHECK(::setsockopt(socket.fd, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)) == 0);
    const sockaddr_in address{AF_INET, htons(pair.listener.Address().Port()), {htonl(INADDR_LOOPBACK)}, {}};
    TLS_CHECK(::connect(socket.fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0);
    auto pending = StartCo([&] { return pair.acceptor.Accept(Until()); });
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context(SSL_CTX_new(TLS_client_method()), SSL_CTX_free);
    TLS_CHECK(context && SSL_CTX_set_max_proto_version(context.get(), TLS1_2_VERSION) == 1);
    TLS_CHECK(SSL_CTX_load_verify_locations(context.get(), pair.identity.cert.c_str(), nullptr) == 1);
    SSL_CTX_set_verify(context.get(), SSL_VERIFY_PEER, nullptr);
    std::unique_ptr<SSL, decltype(&SSL_free)> peer(SSL_new(context.get()), SSL_free);
    TLS_CHECK(peer && SSL_set_fd(peer.get(), socket.fd) == 1);
    TLS_CHECK(SSL_set1_host(peer.get(), "localhost") == 1 && SSL_connect(peer.get()) == 1);
    const auto server = Take(std::move(pending));
    Delivered(server);
    TLS_CHECK(SSL_write(peer.get(), "tail", 4) == 4);
    TLS_CHECK(SSL_shutdown(peer.get()) == 0);

    /**
     * Keep TCP open so only the authenticated close_notify can explain EOF.
     */
    Take(StartCo([&] {
        TLS_CHECK(ReadBytes(*std::get<1>(server), 4) == "tail");
        auto [tail, error] = std::get<1>(server)->CoRead(Until());
        TLS_CHECK(tail.Empty() && error == NetErrc::Eof);
        RejectRetry(*std::get<1>(server));
        Release(server);
    }));
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    return Run([&] {
        TLS_CHECK(argc == 2);
        std::signal(SIGPIPE, SIG_IGN);
        const std::string_view test = argv[1];
        if (test == "roundtrip")
            Roundtrip();
        else if (test == "hostname" || test == "trust" || test == "key" || test == "client_key")
            HandshakeRejected(test);
        else if (test == "mtls_roundtrip" || test == "mtls_untrusted" || test == "mtls_missing")
            MutualTls(test);
        else if (test == "handshake_timeout" || test == "handshake_cancel")
            HandshakeWait(test == "handshake_cancel");
        else if (test == "bad_peer_then_good")
            BadPeerThenGoodPeer();
        else if (test == "release_fence")
            ReleaseFence();
        else if (test == "peer_alert")
            PeerAlert();
        else if (
            test == "pressure_timeout" || test == "pressure_cancel" || test == "zero_timeout" || test == "zero_cancel"
            || test == "zero_failure" || test == "partial" || test == "deferred")
            WriteCase(test);
        else
            TLS_CHECK(false);
    });
}
