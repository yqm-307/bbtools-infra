#include "CancelTarget.hpp"
#include "ObserveSendmsg.hpp"
#include "SlowReaderStaircase.hpp"
#include "TlsTestSupport.hpp"
#include "SocketIdentity.hpp"

#include <atomic>
#include <cerrno>
#include <charconv>
#include <csignal>
#include <cstdint>
#include <exception>
#include <fcntl.h>
#include <iterator>
#include <mutex>
#include <optional>
#include <poll.h>
#include <sstream>
#include <string_view>
#include <utility>
#include <vector>

#include <netinet/in.h>
#include <openssl/ssl.h>
#include <sys/socket.h>
#if defined(__linux__)
#include <sys/syscall.h>
#endif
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
std::atomic<unsigned> injected_eagain{0};
std::atomic<unsigned> encrypted_records{0};
std::atomic<int> send_failure{EAGAIN};
std::atomic<bool> pace_injected_eagain{false};
std::atomic<bool> cleartext_seen{false};
std::atomic<bool> saw_sni{false};
thread_local unsigned local_ssl_writes = 0;

/* The slow-reader case observes the original syscall, separate from SendTap injection. */
std::atomic<int> pressure_fd{-1};

std::atomic<unsigned> pressure_calls{0};
std::atomic<unsigned> pressure_eagain{0};
std::atomic<std::size_t> pressure_wire{0};

// clang-format off
}
// clang-format on

extern "C" ssize_t __real_sendmsg(int, const msghdr*, int);

extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr* message, int flags)
{
    if (fd == pressure_fd.load()) {
        return bbt_net_test::ObserveSendmsg(
            __real_sendmsg, fd, message, flags, pressure_fd, [](ssize_t sent, bool blocked) {
                ++pressure_calls;
                if (sent > 0)
                    pressure_wire.fetch_add(sent);
                else if (blocked)
                    ++pressure_eagain;
            });
    }
    if (fd != selected_fd.load())
        return __real_sendmsg(fd, message, flags);
    const auto* first = static_cast<const unsigned char*>(message->msg_iov[0].iov_base);
    if (wire_bytes == 0 && first[0] != SSL3_RT_APPLICATION_DATA)
        cleartext_seen = true;
    ++send_calls;
    auto remaining = wire_budget.load();
    if (remaining == 0) {
#if defined(__linux__) && defined(SYS_nanosleep)

        /**
         * Injected EAGAIN leaves the socket writable, so pace readiness retries.
         * This holds the TCP write lock and delays the shared owner: functional progress, not performance.
         * Use the syscall on this native thread because the runtime hooks libc nanosleep.
         */
        if (pace_injected_eagain.load()) {
            const timespec delay{0, 1000000};
            (void)::syscall(SYS_nanosleep, &delay, nullptr);
            ++injected_eagain;
        }
#endif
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
    ++local_ssl_writes;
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
using ConnectionPair = std::pair<net::ConnectionResult, net::ConnectionResult>;

struct Pair {
    Certificate identity;
    Host listener;
    Host dialer{false};
    net::TlsSource tls_source{dialer.client, identity.Client()};
    net::TlsAcceptor tls_acceptor{listener.server, identity.Server()};
    net::ISource& source = tls_source;
    net::IAcceptor& acceptor = tls_acceptor;

    ConnectionPair ConnectResults()
    {
        net::ConnectionResult client;

        /* Each task owns its TLS wrapper and lower role, not a reference to Pair. */
        auto pending = StartCo([role = tls_acceptor]() mutable { return role.Accept(Until()); });

        try {
            client = Take(StartCo([role = tls_source, address = listener.Address()]() mutable {
                return role.Connect(address, Until());
            }));
        } catch (...) {
            try {
                (void)Take(std::move(pending));
            } catch (...) {
            }

            /**
             * Preserve the client exception if the already-started accept also failed.
             */
            throw;
        }
        auto server = Take(std::move(pending));
        return {std::move(client), std::move(server)};
    }

    auto Connect()
    {
        auto result = ConnectResults();
        Delivered(result.first);
        Delivered(result.second);
        return result;
    }
};

struct SendTap {
    explicit SendTap(Host& dialer, std::size_t budget, int error = EAGAIN) :
        SendTap(EngineTestAccess::FirstConnectionFd(*dialer.engine), budget, error)
    {
    }

    SendTap(int fd, std::size_t budget, int error, bool pace = false)
    {
        TLS_CHECK(fd >= 0);
        wire_bytes = 0;
        send_calls = 0;
        injected_eagain = 0;
        encrypted_records = 0;
        wire_budget = budget;
        send_failure = error;
        pace_injected_eagain = pace;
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
        TLS_CHECK(!std::get<1>(client)->IsClosed() && dialed.IsOpen());
        WriteBytes(*std::get<1>(client), "tail");
        TLS_CHECK(ReadBytes(*std::get<1>(server), 4) == "tail");
        Release(client);
        auto [rest, eof] = std::get<1>(server)->CoRead(Until());
        TLS_CHECK(rest.Empty() && eof == errc::protocol_error);
        RejectRetry(*std::get<1>(server));
        Release(server);
    }));
    pair.dialer.Stop();
    TLS_CHECK(dialed.IsClosed());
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

struct StalledTransport {
    net::ConnectionResult plain;
    SocketIdentity dialed;
    SocketIdentity accepted;
};

void ObserveClientHello(net::IConnection& plain)
{
    Take(StartCo([&] {
        std::string bytes;
        const auto deadline = Until();
        while (bytes.size() < 6) {
            auto [chunk, error] = plain.CoRead(deadline);
            TLS_CHECK(!error && !chunk.Empty());
            chunk.AppendTo(bytes);
        }
        const auto record_size = (static_cast<unsigned char>(bytes[3]) << 8) | static_cast<unsigned char>(bytes[4]);
        TLS_CHECK(
            bytes[0] == SSL3_RT_HANDSHAKE && bytes[1] == 3 && record_size >= 4 && bytes[5] == SSL3_MT_CLIENT_HELLO);
    }));
}

template <class CheckResult>
StalledTransport InterruptHandshake(Pair& pair, bool cancel, std::chrono::milliseconds timeout, CheckResult check)
{
    auto client_options = pair.identity.Client();
    client_options.handshake_timeout = timeout;
    net::TlsSource source(pair.dialer.client, client_options);
    const auto address = pair.listener.Address();
    auto shutdown = std::make_shared<std::promise<void>>();
    auto resume = std::make_shared<std::promise<void>>();

    struct ResumeOnExit {
        std::promise<void>& resume;

        ~ResumeOnExit() { resume.set_value(); }
    } release_barrier{*resume};

    EngineTestAccess::SetShutdownBarrierOnce(*pair.dialer.engine, [shutdown, resume] {
        shutdown->set_value();
        if (resume->get_future().wait_for(4s) != std::future_status::ready)
            std::terminate();
    });

    struct BorrowedCaller {
        std::mutex mutex;
        co::detail::Coroutine* active = nullptr;
    };

    auto caller = std::make_shared<BorrowedCaller>();
    if (cancel)
        EngineTestAccess::ArmHook(
            *pair.dialer.engine,
            net::HookPoint::AfterDialSubmitBeforeAttach,
            [caller] {
                std::lock_guard lock(caller->mutex);
                caller->active = g_bbt_tls_coroutine_co;
            },
            true);

    const auto started = std::chrono::steady_clock::now();
    const auto deadline = Until(3s);

    /**
     * Serialize cancellation with coroutine exit without parking a runtime worker.
     */
    auto connecting = StartCo([&] {
        struct ClearOnExit {
            BorrowedCaller& caller;
            ~ClearOnExit()
            {
                std::lock_guard lock(caller.mutex);
                caller.active = nullptr;
            }
        } clear{*caller};
        return source.Connect(address, deadline);
    });
    StalledTransport transport;
    std::exception_ptr observation_error;
    std::chrono::steady_clock::duration hello_elapsed{};
    try {

        /**
         * The plain server exclusively consumes this TCP accept and never replies to TLS.
         */
        transport.plain = Take(StartCo([&] { return pair.listener.server->Accept(Until()); }));
        Delivered(transport.plain);
        transport.accepted = SocketIdentity(EngineTestAccess::FirstConnectionFd(*pair.listener.engine));
        TLS_CHECK(transport.accepted.IsOpen());
        ObserveClientHello(*std::get<1>(transport.plain));
        hello_elapsed = std::chrono::steady_clock::now() - started;
        if (cancel) {
            std::lock_guard lock(caller->mutex);
            TLS_CHECK(caller->active);
            caller->active->RequestCancel();
        }
    } catch (...) {
        observation_error = std::current_exception();
    }
    const auto failed = Take(std::move(connecting));
    if (observation_error)
        std::rethrow_exception(observation_error);
    check(failed, started, hello_elapsed);
    Take(shutdown->get_future());
    transport.dialed = SocketIdentity(EngineTestAccess::FirstConnectionFd(*pair.dialer.engine));
    TLS_CHECK(transport.dialed.IsOpen());
    return transport;
}

template <class CheckResult> void CheckEmptyTlsAccept(Pair& pair, CheckResult check)
{
    Take(StartCo([&] {
        const auto deadline = Until(150ms);
        const auto extra = pair.acceptor.Accept(deadline);
        check(extra, deadline.deadline);
    }));
}

void HandshakeWait(bool cancel)
{
    Pair pair;
    std::chrono::steady_clock::time_point started;
    const auto transport =
        InterruptHandshake(pair, cancel, cancel ? 3s : 100ms, [&](const auto& failed, auto at, auto) {
            started = at;
            TLS_CHECK(std::get<0>(failed) == (cancel ? errc::operation_canceled : errc::timed_out));
            TLS_CHECK(!std::get<1>(failed));
        });
    if (!cancel) {
        const auto elapsed = std::chrono::steady_clock::now() - started;
        TLS_CHECK(elapsed >= 80ms && elapsed < 1s);
    }
    Await(
        [&] { return EngineTestAccess::FirstConnectionFd(*pair.dialer.engine) == -1 && transport.dialed.IsClosed(); });
    Take(StartCo([&] { Release(transport.plain); }));
    CheckEmptyTlsAccept(pair, [](const auto& extra, auto deadline) {
        TLS_CHECK(std::get<0>(extra) == errc::timed_out && !std::get<1>(extra));
        TLS_CHECK(std::chrono::steady_clock::now() >= deadline);
    });
}

constexpr std::string_view kExchange = "exchange:";
constexpr std::string_view kTlsOps[] = {"", "reclaim_failed", "no_delivery", "connect", kExchange, "reclaim_good"};

bool ParseUint64(std::string_view text, std::uint64_t& value)
{
    if (text.empty())
        return false;
    const auto end = text.data() + text.size();
    const auto [ptr, error] = std::from_chars(text.data(), end, value);
    return error == std::errc{} && ptr == end;
}

bool ReadTlsHistory(std::string_view mode, std::string_view input, std::vector<std::string>& ops)
{
    std::uint64_t seed{};
    if (mode == "--seed") {
        if (!ParseUint64(input, seed))
            return false;
        for (auto name : kTlsOps)
            ops.emplace_back(name);
        ops.front() = seed % 2 == 0 ? "cancel" : "timeout";
        ops[4] += std::to_string(seed);
        return true;
    }

    if (mode != "--replay" || input.size() > 256)
        return false;
    std::istringstream stream{std::string(input)};
    for (std::string token; stream >> token;) {
        const auto step = ops.size();
        if (step >= std::size(kTlsOps))
            return false;
        if (step == 0) {
            if (token != "cancel" && token != "timeout")
                return false;
        } else if (kTlsOps[step] == kExchange) {
            if (std::string_view(token).substr(0, kExchange.size()) != kExchange)
                return false;
            const auto bytes = std::string_view(token).substr(kExchange.size());
            if (!ParseUint64(bytes, seed) || bytes != std::to_string(seed))
                return false;
        } else if (token != kTlsOps[step]) {
            return false;
        }
        ops.push_back(std::move(token));
    }

    /**
     * Each nonempty prefix is safe: no incomplete coroutine call or held barrier crosses a step.
     */
    return !ops.empty();
}

void TlsExpect(bool condition, const char* id)
{

    /**
     * Run emits the exception only after the fixture unwinds. TLS_CHECK/Await/Take
     * failures and process timeouts do not carry a shrinkable model signature.
     */
    if (!condition)
        throw std::runtime_error(std::string("STATEFUL_FAILURE ") + id);
}

void CheckReclaimed(Host& host, const SocketIdentity& socket, const char* id)
{

    /**
     * Registry removal follows owner release; check the actual socket identities
     * as well, without stopping either engine or relying on a reused fd number.
     */
    Await([&] { return EngineTestAccess::ConnectionCount(*host.engine) == 0; });
    TlsExpect(socket.IsClosed(), id);
}

void ExecuteTlsHistory(const std::vector<std::string>& ops)
{
    Pair pair;
    StalledTransport stalled;
    ConnectionPair good;
    SocketIdentity dialed, accepted;
    std::size_t completed = 0;
    for (std::string_view op : ops) {
        if (op == "cancel" || op == "timeout") {
            const bool cancel = op == "cancel";
            const auto timeout = cancel ? 3s : 500ms;
            const auto expected = cancel ? errc::operation_canceled : errc::timed_out;

            /**
             * Keep ClientHello, interruption, result, and barrier release in one
             * op: shrinking must not leave a borrowed caller or paused owner live.
             */
            stalled = InterruptHandshake(pair, cancel, timeout, [&](const auto& failed, auto started, auto hello) {
                TLS_CHECK(cancel || hello < timeout);
                TlsExpect(!std::get<1>(failed), "tls.handshake.delivered");
                TlsExpect(std::get<0>(failed) == expected, cancel ? "tls.cancel.error" : "tls.timeout.error");

                /* A timeout at the outer dial deadline is not evidence of the TLS timer. */
                const auto elapsed = std::chrono::steady_clock::now() - started;

                TLS_CHECK(cancel || elapsed < 3s);
                TlsExpect(cancel || elapsed >= timeout, "tls.timeout.early");
            });
        } else if (op == "reclaim_failed") {

            /**
             * Peer close must not be what makes the failed dialer retire its socket.
             */
            CheckReclaimed(pair.dialer, stalled.dialed, "tls.failed.dialer_socket");
            Take(StartCo([&] { Release(stalled.plain); }));
            CheckReclaimed(pair.listener, stalled.accepted, "tls.failed.peer_socket");
            std::get<1>(stalled.plain).reset();
        } else if (op == "no_delivery") {
            CheckEmptyTlsAccept(pair, [](const auto& extra, auto deadline) {
                TlsExpect(!std::get<1>(extra), "tls.accept.delivered");
                TlsExpect(std::get<0>(extra) == errc::timed_out, "tls.accept.error");
                TlsExpect(std::chrono::steady_clock::now() >= deadline, "tls.accept.early_timeout");
            });
        } else if (op == "connect") {
            saw_sni = false;
            good = pair.ConnectResults();
            const auto check = [](const auto& result, const char* id) {
                const auto& [error, connection] = result;
                TLS_CHECK(error != errc::timed_out);
                TlsExpect(!error && connection && connection->Valid(), id);
            };
            check(good.first, "tls.recovery.client");
            check(good.second, "tls.recovery.server");
            TlsExpect(saw_sni, "tls.recovery.server_handshake");
            dialed = SocketIdentity(EngineTestAccess::FirstConnectionFd(*pair.dialer.engine));
            accepted = SocketIdentity(EngineTestAccess::FirstConnectionFd(*pair.listener.engine));
            TLS_CHECK(dialed.IsOpen() && accepted.IsOpen());
        } else if (op.substr(0, kExchange.size()) == kExchange) {
            const std::string payload(op.substr(kExchange.size()));
            Take(StartCo([&] {
                WriteBytes(*std::get<1>(good.first), payload);
                TlsExpect(ReadBytes(*std::get<1>(good.second), payload.size()) == payload, "tls.recovery.bytes");
            }));
        } else if (op == "reclaim_good") {
            Take(StartCo([&] {
                Release(good.first);
                Release(good.second);
            }));
            CheckReclaimed(pair.dialer, dialed, "tls.recovery.dialer_socket");
            CheckReclaimed(pair.listener, accepted, "tls.recovery.peer_socket");
        }
        std::cout << "STATEFUL_STEP " << ++completed << ' ' << op << std::endl;
    }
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
            TLS_CHECK(!std::get<1>(client)->IsClosed());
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
            TLS_CHECK(!std::get<1>(client)->IsClosed());
            TLS_CHECK(dialed.IsOpen());
            wire_budget = 65536;
            Take(StartCo([&] {
                WriteBytes(*std::get<1>(client), "reused");
                TLS_CHECK(ReadBytes(*std::get<1>(server), 12) == "queuedreused");
                Release(client);
                Release(server);
            }));
            TLS_CHECK(wire_bytes == 12 + 2 * kOverhead);
            TLS_CHECK(encrypted_records == 2);
            pair.dialer.Stop();
            TLS_CHECK(dialed.IsClosed());
            return;
        }
        Take(StartCo([&] {
            RejectRetry(*std::get<1>(client));
            TLS_CHECK(wire_bytes == prefix);
            if (partial)
                TLS_CHECK(ReadBytes(*std::get<1>(server), complete.size()) == complete);
            auto [tail, error] = std::get<1>(server)->CoRead(Until());
            TLS_CHECK(tail.Empty() && error && error != errc::timed_out);
            Release(client);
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
    pair.dialer.Stop();
    TLS_CHECK(dialed.IsClosed());
}

#if defined(__linux__) && defined(SYS_nanosleep)
struct MixedTlsFast {
    using Clock = std::chrono::steady_clock;
    static constexpr auto kSlot = 200ms;
    static constexpr unsigned kFrame = 64;

    Pair pair;
    const char* phase = "setup";
    unsigned persistent = 0;
    unsigned churn = 0;
    unsigned reclaimed = 0;
    unsigned capacity_rejected = 0;
    unsigned concurrent_writer_rejected = 0;
    std::size_t healthy_bytes_each_way = 0;
    std::size_t recovered_bytes = 0;

    void Report(const char* status) const
    {
        std::cerr << "mixed TLS " << status << " phase=" << phase << " persistent=" << persistent << " churn=" << churn
                  << " churn_reclaimed=" << reclaimed << " healthy_bytes_each_way=" << healthy_bytes_each_way
                  << " injected_eagain=" << injected_eagain << " capacity_rejected=" << capacity_rejected
                  << " concurrent_writer_rejected=" << concurrent_writer_rejected
                  << " recovered_plaintext_bytes=" << recovered_bytes << " selected_ciphertext_bytes=" << wire_bytes
                  << std::endl;
    }

    bool OwnerCounts(std::size_t expected) const
    {
        return EngineTestAccess::ConnectionCount(*pair.dialer.engine) == expected
               && EngineTestAccess::ConnectionCount(*pair.listener.engine) == expected;
    }

    void Exchange(const ConnectionPair& lane, std::string frame)
    {
        Take(StartCo([lane, frame = std::move(frame)] {
            auto& client = *std::get<1>(lane.first);
            auto& server = *std::get<1>(lane.second);
            WriteBytes(client, frame);
            TLS_CHECK(ReadBytes(server, frame.size()) == frame);
            const std::string reply(frame.rbegin(), frame.rend());
            WriteBytes(server, reply);
            TLS_CHECK(ReadBytes(client, reply.size()) == reply);
        }));
    }

    void Mix(const ConnectionPair& stable, unsigned slots)
    {
        const auto first_persistent = persistent;
        const auto first_churn = churn;
        for (unsigned slot = 0; slot < slots; ++slot) {
            const auto end = Clock::now() + kSlot;
            std::string frame(kFrame, 's');
            frame.front() = static_cast<char>(persistent);
            Exchange(stable, frame);
            ++persistent;
            healthy_bytes_each_way += frame.size();

            if (slot % 2 == 0) {
                const auto short_lived = pair.Connect();
                ++churn;
                TLS_CHECK(OwnerCounts(3));
                frame.back() = 'c';
                Exchange(short_lived, frame);
                healthy_bytes_each_way += frame.size();
                Release(short_lived.first);
                Release(short_lived.second);

                /**
                 * Verify owner removal before dialing again, with both other lanes still live.
                 */
                Await([&] { return OwnerCounts(2); });
                TLS_CHECK(std::get<1>(short_lived.first)->IsClosed() && std::get<1>(short_lived.second)->IsClosed());
                ++reclaimed;
            }
            TLS_CHECK(Clock::now() < end);

            /**
             * No catch-up bursts.
             */
            std::this_thread::sleep_until(end);
        }
        TLS_CHECK(persistent - first_persistent == slots && churn - first_churn == slots / 2 && reclaimed == churn);
        Report("complete");
    }

    void RequireWriteRejection(net::IConnection& client)
    {
        const auto before = local_ssl_writes;
        TLS_CHECK(client.AsyncWrite(std::string(kFrame, '!')) == errc::no_buffer_space);

        /**
         * AsyncWrite is synchronous; unrelated SSL writes on workers don't count.
         */
        TLS_CHECK(local_ssl_writes == before);
    }

    void Run()
    {
        const auto slow = pair.Connect();
        TLS_CHECK(OwnerCounts(1));
        const int fd = EngineTestAccess::FirstConnectionFd(*pair.dialer.engine);
        const SocketIdentity dialed(fd), accepted(EngineTestAccess::FirstConnectionFd(*pair.listener.engine));
        TLS_CHECK(dialed.IsOpen() && accepted.IsOpen());
        const auto stable = pair.Connect();
        TLS_CHECK(OwnerCounts(2));
        const auto client = std::get<1>(slow.first);
        const auto server = std::get<1>(slow.second);
        std::string payload(kFrame, 'p');
        payload.front() = '\0';

        /**
         * Same stream and frame size while unpressured.
         */
        Exchange(slow, payload);

        phase = "normal";
        Report("begin");
        const auto started = Clock::now();
        Mix(stable, 10);

        phase = "injected_pressure";

        /**
         * Fault injection on the pre-selected socket only, not kernel saturation.
         */
        SendTap tap(fd, 0, EAGAIN, true);
        const auto before = local_ssl_writes;
        TLS_CHECK(!client->AsyncWrite(payload));
        TLS_CHECK(local_ssl_writes == before + 1);
        Await([] { return injected_eagain.load() != 0; });
        TLS_CHECK(wire_bytes == 0 && !cleartext_seen);
        RequireWriteRejection(*client);
        ++capacity_rejected;
        Report("active_record");
        const auto pressure_started = Clock::now();
        Mix(stable, 30);
        RequireWriteRejection(*client);
        ++capacity_rejected;
        TLS_CHECK(wire_bytes == 0 && !cleartext_seen && client->Status().write == net::AcceptanceState::Open);
        TLS_CHECK(dialed.IsOpen() && accepted.IsOpen());
        const auto window = Clock::now() - started;
        std::cerr << "mixed TLS fast_window_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(window).count() << " pressure_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - pressure_started).count()
                  << std::endl;
        TLS_CHECK(window >= 5s && window <= 10s);

        phase = "recovery";
        const auto recovery_started = Clock::now();
        wire_budget = 2 * (payload.size() + kOverhead);
        const auto replay = std::string(payload.rbegin(), payload.rend());
        Take(StartCo([client, server, payload, replay] {
            TLS_CHECK(ReadBytes(*server, payload.size()) == payload);

            /**
             * New admission and send receipt on the same stream.
             */
            WriteBytes(*client, replay);

            TLS_CHECK(ReadBytes(*server, replay.size()) == replay);
        }));
        TLS_CHECK(dialed.IsOpen() && accepted.IsOpen() && wire_budget == 0);
        TLS_CHECK(wire_bytes == 2 * (payload.size() + kOverhead));
        TLS_CHECK(Clock::now() - recovery_started < 2s);
        recovered_bytes = payload.size() + replay.size();
        std::cerr << "mixed TLS recovery_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - recovery_started).count()
                  << std::endl;
        Report("complete");

        phase = "loaded_close";
        const auto sent = wire_bytes.load();
        const auto blocked = injected_eagain.load();
        auto pending = StartCo([client, payload] { return client->CoWrite(payload, Until()); });
        Await([&] { return injected_eagain.load() > blocked; });

        /**
         * CoWrite owns the TLS writer gate; this rejection does not probe the transport record slot.
         */
        RequireWriteRejection(*client);
        ++concurrent_writer_rejected;
        TLS_CHECK(wire_bytes == sent && pending.wait_for(0ms) == std::future_status::timeout);
        Report("active_record");

        /**
         * The writer's owner closes first; the live peer cannot supply the cancel cause.
         */
        TLS_CHECK(!pair.dialer.engine->Close());
        pair.dialer.loop.join();
        const auto [count, error] = Take(std::move(pending));
        TLS_CHECK(count == 0 && error == errc::operation_canceled && wire_bytes == sent);
        const auto status = client->Status();
        TLS_CHECK(status.closed && status.write == net::AcceptanceState::Closed && status.close_reason == error);
        const auto after = local_ssl_writes;
        TLS_CHECK(client->AsyncWrite("after owner close") == error && local_ssl_writes == after);
        pair.listener.Stop();
        TLS_CHECK(!pair.dialer.run_error && pair.dialer.engine->Phase() == net::EnginePhase::Stopped);
        TLS_CHECK(!pair.listener.run_error && pair.listener.engine->Phase() == net::EnginePhase::Stopped);
        TLS_CHECK(OwnerCounts(0) && dialed.IsClosed() && accepted.IsClosed());
        std::cerr << "mixed TLS loaded_write_n=" << count << " loaded_write_error=" << error.message()
                  << " engines_stopped=2 selected_sockets_reclaimed=2" << std::endl;
        Report("PASS");
    }
};

void MixedWorkloadFast()
{
    MixedTlsFast test;
    try {
        test.Run();
    } catch (...) {
        test.Report("FAIL");
        throw;
    }
}
#endif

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

        TLS_CHECK(!std::get<1>(server)->Close(std::make_error_code(errc::permission_denied)));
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

struct NativeTlsPeer {
    struct Socket {
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);

        ~Socket()
        {
            if (fd >= 0)
                ::close(fd);
        }
    } socket;

    std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, SSL_free};

    net::ConnectionResult Connect(Host& host, net::TlsAcceptor acceptor, const Certificate& identity, int rcvbuf = 0)
    {
        TLS_CHECK(socket.fd >= 0);
        const timeval limit{3, 0};
        TLS_CHECK(::setsockopt(socket.fd, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit)) == 0);
        TLS_CHECK(::setsockopt(socket.fd, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)) == 0);
        if (rcvbuf > 0)
            TLS_CHECK(::setsockopt(socket.fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf)) == 0);
        const sockaddr_in address{AF_INET, htons(host.Address().Port()), {htonl(INADDR_LOOPBACK)}, {}};
        TLS_CHECK(::connect(socket.fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0);
        std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context(SSL_CTX_new(TLS_client_method()), SSL_CTX_free);
        TLS_CHECK(context && SSL_CTX_set_max_proto_version(context.get(), TLS1_2_VERSION) == 1);
        TLS_CHECK(SSL_CTX_load_verify_locations(context.get(), identity.cert.c_str(), nullptr) == 1);
        SSL_CTX_set_verify(context.get(), SSL_VERIFY_PEER, nullptr);
        ssl.reset(SSL_new(context.get()));
        TLS_CHECK(ssl && SSL_set_fd(ssl.get(), socket.fd) == 1 && SSL_set1_host(ssl.get(), "localhost") == 1);
        auto pending = StartCo([role = std::move(acceptor)]() mutable { return role.Accept(Until()); });
        const int handshake = SSL_connect(ssl.get());
        const auto server = Take(std::move(pending));
        TLS_CHECK(handshake == 1 && SSL_version(ssl.get()) == TLS1_2_VERSION);
        Delivered(server);
        return server;
    }
};

void PeerAlert()
{
    Certificate identity;
    Host listener;
    NativeTlsPeer peer;
    const auto server = peer.Connect(listener, net::TlsAcceptor(listener.server, identity.Server()), identity);
    TLS_CHECK(SSL_write(peer.ssl.get(), "tail", 4) == 4);
    TLS_CHECK(SSL_shutdown(peer.ssl.get()) == 0);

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

struct KernelPressureTap {
    KernelPressureTap()
    {
        TLS_CHECK(selected_fd.load() < 0 && pressure_fd.load() < 0);
        pressure_calls = 0;
        pressure_eagain = 0;
        pressure_wire = 0;
    }

    explicit KernelPressureTap(int fd) :
        KernelPressureTap()
    {
        Select(fd);
    }

    void Select(int fd)
    {
        TLS_CHECK(fd >= 0 && pressure_fd.load() < 0);
        pressure_fd = fd;
    }

    ~KernelPressureTap() { pressure_fd = -1; }
};

struct SlowReaderPressure {
    using Clock = bbt_net_test::StaircaseClock;
    static constexpr auto kRecoveryWindow = 3s;
    static constexpr std::size_t kWireRecord = kRecord + kOverhead;
    static constexpr unsigned kPressureTicks = bbt_net_test::kStaircaseTicks;
    static constexpr std::size_t kReservedOfferBytes = (1 + kPressureTicks) * kRecord;
    const bool staircase;
    const unsigned generation = 0;
    const std::size_t offer_limit = staircase ? 8 * 1024 * 1024 : 512 * 1024;
    std::optional<KernelPressureTap> generation_tap = std::nullopt;
    const char* stage = "setup";
    std::size_t offered = 0;
    unsigned admitted = 0;
    unsigned capacity_rejected = 0;
    unsigned healthy = 0;
    std::size_t drained = 0;

    const char* Name() const { return staircase ? "slow_reader_staircase" : "slow_reader_pressure"; }

    void Report(const char* result) const
    {
        std::cerr << Name() << ' ' << result << " stage=" << stage;
        if (generation)
            std::cerr << " generation=" << generation << " async_offer_ceiling_plain=" << offer_limit;
        std::cerr << " async_offered_plain=" << offered << " async_admitted=" << admitted
                  << " capacity_rejected=" << capacity_rejected << " healthy_roundtrips=" << healthy
                  << " drained_plain=" << drained << " sendmsg_calls=" << pressure_calls.load()
                  << " kernel_eagain=" << pressure_eagain.load() << " ciphertext_sent=" << pressure_wire.load()
                  << std::endl;
    }

    static int SocketBuffer(int fd, int option)
    {
        int value = 0;
        socklen_t size = sizeof(value);
        TLS_CHECK(::getsockopt(fd, SOL_SOCKET, option, &value, &size) == 0 && size == sizeof(value) && value > 0);
        return value;
    }

    static void SetNonblocking(NativeTlsPeer& peer)
    {
        const int fd = peer.socket.fd;
        const int flags = ::fcntl(fd, F_GETFL);
        TLS_CHECK(flags >= 0 && ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0);
    }

    /**
     * Staircase peers only. Keep even native SSL I/O inside the absolute
     * phase deadline, without parking a connection owner or injecting EAGAIN.
     */
    template <class Operation> static int NativeIo(NativeTlsPeer& peer, Clock::time_point deadline, Operation operation)
    {
        for (;;) {
            TLS_CHECK(Clock::now() < deadline);
            const auto count = operation(peer.ssl.get());
            if (count > 0)
                return count;
            const auto error = SSL_get_error(peer.ssl.get(), count);
            if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE)
                return count;
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
            TLS_CHECK(remaining > 0ms);
            pollfd descriptor{peer.socket.fd, static_cast<short>(error == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT), 0};
            const int ready = ::poll(&descriptor, 1, static_cast<int>(remaining.count()));
            TLS_CHECK(ready > 0 || (ready < 0 && errno == EINTR));
        }
    }

    static void ReadExact(
        NativeTlsPeer& peer,
        std::string_view expected,
        Clock::time_point deadline = Until().deadline,
        bool nonblocking = false)
    {
        char buf[4096];
        while (!expected.empty()) {
            TLS_CHECK(std::chrono::steady_clock::now() < deadline);
            const auto read = [&](SSL* ssl) {
                return SSL_read(ssl, buf, std::min(sizeof(buf), expected.size()));
            };
            const auto got = nonblocking ? NativeIo(peer, deadline, read) : read(peer.ssl.get());
            if (got <= 0)
                std::cerr << "SSL_read error=" << SSL_get_error(peer.ssl.get(), got)
                          << " remaining_plain=" << expected.size() << std::endl;
            TLS_CHECK(got > 0 && std::string_view(buf, got) == expected.substr(0, got));
            expected.remove_prefix(got);
        }
    }

    static void Exchange(
        NativeTlsPeer& peer,
        const std::shared_ptr<net::IConnection>& conn,
        const std::string& frame,
        std::optional<Clock::time_point> deadline = std::nullopt)
    {
        const auto write = [&](SSL* ssl) {
            return SSL_write(ssl, frame.data(), frame.size());
        };
        TLS_CHECK(
            (deadline ? NativeIo(peer, *deadline, write) : write(peer.ssl.get())) == static_cast<int>(frame.size()));
        const std::string reply(frame.rbegin(), frame.rend());
        if (deadline) {
            const co::WaitOptions limit{*deadline};
            auto response = StartCo([conn, frame, reply, limit] {
                std::string received;
                while (received.size() < frame.size()) {
                    auto [part, error] = conn->CoRead(limit);
                    TLS_CHECK(!error && !part.Empty());
                    part.AppendTo(received);
                }
                TLS_CHECK(received == frame);
                const auto [count, error] = conn->CoWrite(reply, limit);
                TLS_CHECK(!error && count == reply.size());
            });
            ReadExact(peer, reply, *deadline, true);
            TLS_CHECK(response.wait_until(*deadline) == std::future_status::ready);
            response.get();
            TLS_CHECK(Clock::now() < *deadline);
            return;
        }
        auto response = StartCo([conn, frame, reply] {
            TLS_CHECK(ReadBytes(*conn, frame.size()) == frame);
            WriteBytes(*conn, reply);
        });
        ReadExact(peer, reply);
        Take(std::move(response));
    }

    void OfferWhileHeld(net::IConnection& conn, std::size_t end)
    {
        if (staircase)
            TLS_CHECK(pressure_wire.load() < end);
        TLS_CHECK(offered + kRecord <= offer_limit);
        offered += kRecord;
        const auto encrypted = local_ssl_writes;
        TLS_CHECK(conn.AsyncWrite(std::string(kRecord, '!')) == errc::no_buffer_space);
        TLS_CHECK(local_ssl_writes == encrypted && pressure_wire.load() < end);
        ++capacity_rejected;
    }

    std::string Fill(net::IConnection& conn, std::size_t initial_wire)
    {

        /* No CoWrite (nor any other TLS operation) on this stream during admission. */
        const auto deadline = Until().deadline;

        std::string expected;
        std::size_t end = initial_wire;
        const auto fill_limit = staircase ? offer_limit - kReservedOfferBytes : offer_limit;
        while (offered + kRecord <= fill_limit && std::chrono::steady_clock::now() < deadline) {
            std::string record(kRecord, static_cast<char>(admitted + 1));
            record.replace(0, 4, "\0TLS", 4);

            /**
             * Distinguish records across the low byte wrap.
             */
            if (staircase)
                record[4] = static_cast<char>(admitted >> 8);

            const auto before = pressure_eagain.load();
            offered += record.size();
            const auto error = conn.AsyncWrite(record);

            /**
             * A full syscall receipt can briefly precede owner settlement.
             */
            if (error == errc::no_buffer_space) {
                std::this_thread::sleep_for(1ms);
                continue;
            }
            TLS_CHECK(!error);
            ++admitted;
            expected += record;
            end += kWireRecord;
            while (std::chrono::steady_clock::now() < deadline && pressure_eagain.load() == before
                   && pressure_wire.load() < end)
                std::this_thread::sleep_for(1ms);
            if (pressure_wire.load() == end)
                continue;

            if (staircase) {
                TLS_CHECK(pressure_eagain.load() > before);
                if (!bbt_net_test::QualifyStaircaseHold([] { return pressure_wire.load(); }, end, deadline)) {
                    std::cerr << Name() << " generation=" << generation
                              << " transient_block_resolved ciphertext=" << end << std::endl;
                    continue;
                }
            } else {
                TLS_CHECK(pressure_eagain.load() > before && pressure_wire.load() < end);
            }
            stage = staircase ? "saturated" : "capacity";
            OfferWhileHeld(conn, end);
            if (staircase)
                TLS_CHECK(Clock::now() < deadline);
            return expected;
        }
        throw std::runtime_error("no stuck AsyncWrite within bounded real-pressure offers");
    }

    void Run()
    {

        /**
         * Member outlives the local Host on success and failure.
         */
        if (staircase)
            generation_tap.emplace();

        Certificate identity;
        Host listener;
        net::TlsAcceptor acceptor(listener.server, identity.Server());
        NativeTlsPeer slow;
        auto conn = std::get<1>(slow.Connect(listener, acceptor, identity, staircase ? 0 : 8192));
        TLS_CHECK(listener.engine->CountConnections() == 1);
        const int fd = EngineTestAccess::FirstConnectionFd(*listener.engine);
        const SocketIdentity accepted(fd), native(slow.socket.fd);
        TLS_CHECK(accepted.IsOpen() && native.IsOpen());
        if (staircase) {
            std::cerr << Name() << " default_sndbuf=" << SocketBuffer(fd, SO_SNDBUF)
                      << " default_rcvbuf=" << SocketBuffer(slow.socket.fd, SO_RCVBUF) << std::endl;
        } else {
            const int sndbuf = 16384;
            TLS_CHECK(::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf)) == 0);
        }
        std::optional<KernelPressureTap> tap;
        if (staircase) {
            generation_tap->Select(fd);
            SetNonblocking(slow);
        } else {
            tap.emplace(fd);
        }

        stage = "normal";
        const std::string normal("request\0TLS", 11);
        Exchange(slow, conn, normal, staircase ? std::optional{Until().deadline} : std::nullopt);
        const auto normal_wire = pressure_wire.load();
        TLS_CHECK(normal_wire == 11 + kOverhead);
        NativeTlsPeer steady;
        auto healthy_conn = std::get<1>(steady.Connect(listener, acceptor, identity));
        TLS_CHECK(listener.engine->CountConnections() == 2);
        if (staircase)
            SetNonblocking(steady);

        stage = staircase ? "ramp" : "fill_async";
        const auto expected = Fill(*conn, normal_wire);
        const auto full_wire = normal_wire + admitted * kWireRecord;
        if (staircase) {
            const auto sent = pressure_wire.load();
            TLS_CHECK(sent < full_wire);
            std::cerr << Name() << " held_record_wire_remaining=" << full_wire - sent << std::endl;
        }
        Report("active_record");
        stage = staircase ? "overload" : "healthy_under_pressure";

        /**
         * Fill advances only after the preceding record's full wire receipt.
         * No reads on this stream and no further admission while below full_wire.
         */
        if (staircase) {
            const auto pressure = bbt_net_test::PaceStaircase([&](unsigned tick, Clock::time_point deadline) {
                OfferWhileHeld(*conn, full_wire);
                Exchange(steady, healthy_conn, std::string(256, 'a' + tick), deadline);
                TLS_CHECK(pressure_wire.load() < full_wire);
                ++healthy;
            });
            TLS_CHECK(healthy == kPressureTicks && capacity_rejected == 1 + kPressureTicks);
            std::cerr << Name() << " generation=" << generation << " pressure_ticks=" << healthy
                      << " held_pressure_ms=" << pressure.count() << std::endl;
        } else {
            for (; healthy < 3; ++healthy) {
                Exchange(steady, healthy_conn, std::string(256, 'a' + healthy));
                TLS_CHECK(pressure_wire.load() < full_wire);
            }
        }
        TLS_CHECK(conn->Status().write == net::AcceptanceState::Open && accepted.IsOpen());
        if (staircase)
            Report("overload_complete");

        /**
         * Stop all overload offers, resume reads, then replay the same normal work on this stream.
         */
        stage = staircase ? "reduce_and_drain" : "recovery";
        const auto recovery_start = std::chrono::steady_clock::now();
        const auto recovery_deadline = recovery_start + kRecoveryWindow;
        ReadExact(slow, expected, recovery_deadline, staircase);
        drained = expected.size();
        Await([&] {
            if (staircase)
                TLS_CHECK(std::chrono::steady_clock::now() < recovery_deadline);
            return pressure_wire.load() >= full_wire;
        });
        TLS_CHECK(pressure_wire.load() == full_wire);
        stage = "recovery";

        /* The exact reply also detects any bytes queued by a rejected AsyncWrite. */
        const std::string reuse = staircase ? normal : "reuse after drain";

        Exchange(slow, conn, reuse, staircase ? std::optional{recovery_deadline} : std::nullopt);
        TLS_CHECK(pressure_wire.load() == full_wire + reuse.size() + kOverhead);
        if (staircase) {
            const auto recovered_at = std::chrono::steady_clock::now();
            TLS_CHECK(recovered_at < recovery_deadline);
            std::cerr << Name() << " recovery_ms="
                      << std::chrono::duration_cast<std::chrono::milliseconds>(recovered_at - recovery_start).count()
                      << std::endl;
        }
        Report("recovered");

        stage = "loaded_close";
        const auto before_wire = pressure_wire.load();
        const auto before_eagain = pressure_eagain.load();

        /*
         * No native SSL reads during this CoWrite. The goal is completion/prefix
         * accounting, not a second capacity probe through the TLS writer gate.
         */
        auto pending = StartCo([conn, limit = offer_limit] { return conn->CoWrite(std::string(limit, 'z'), Until()); });

        Await([&] { return pressure_eagain.load() > before_eagain; });
        TLS_CHECK(pending.wait_for(0ms) == std::future_status::timeout && accepted.IsOpen() && native.IsOpen());
        Report("before_close");
        TLS_CHECK(!listener.engine->Close());
        listener.loop.join();
        const auto [count, error] = Take(std::move(pending));
        const auto ciphertext = pressure_wire.load() - before_wire;
        const auto calls_at_stop = pressure_calls.load();
        const auto status = conn->Status();
        std::cerr << Name() << " loaded_offered_plain=" << offer_limit << " loaded_plain_n=" << count
                  << " loaded_ciphertext=" << ciphertext
                  << " loaded_kernel_eagain=" << pressure_eagain.load() - before_eagain << " write_error=" << error
                  << " close_reason=" << status.close_reason << " engine_run_error=" << listener.run_error
                  << " engine_stopped=" << (listener.engine->Phase() == net::EnginePhase::Stopped)
                  << " accepted_reclaimed=" << accepted.IsClosed() << " native_open=" << native.IsOpen() << std::endl;
        TLS_CHECK(error == errc::operation_canceled && count == (ciphertext / kWireRecord) * kRecord);
        TLS_CHECK(count > 0 && count < offer_limit && count < ciphertext);
        TLS_CHECK(status.closed && status.write == net::AcceptanceState::Closed && status.close_reason == error);
        const auto encrypted = local_ssl_writes;
        TLS_CHECK(conn->AsyncWrite("after owner close") == error && local_ssl_writes == encrypted);
        const auto retry = Take(StartCo([conn] { return conn->CoWrite("after owner close", Until()); }));
        TLS_CHECK(std::get<0>(retry) == 0 && std::get<1>(retry) == error);
        TLS_CHECK(pressure_calls.load() == calls_at_stop);
        TLS_CHECK(!listener.run_error && listener.engine->Phase() == net::EnginePhase::Stopped);
        TLS_CHECK(listener.engine->CountConnections() == 0 && accepted.IsClosed() && native.IsOpen());
        Report("PASS");
    }
};

void SlowReader(bool staircase, unsigned generation = 0)
{
    SlowReaderPressure test{staircase, generation};
    try {
        test.Run();
    } catch (...) {
        test.Report("FAIL");
        throw;
    }
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    const std::string_view mode = argc > 1 ? argv[1] : "";
    if (mode.substr(0, 2) == "--") {
        std::vector<std::string> ops;
        if (argc != 3 || !ReadTlsHistory(mode, argv[2], ops)) {
            std::cerr << "invalid TLS stateful input: use --seed UINT64 or --replay 'operation ...'\n";
            return 2;
        }
        std::cout << "STATEFUL_TRACE";
        for (const auto& op : ops)
            std::cout << ' ' << op;
        std::cout << std::endl;
        std::signal(SIGPIPE, SIG_IGN);
        return Run([&] { ExecuteTlsHistory(ops); });
    }
#if defined(__linux__) && defined(SYS_nanosleep)
    if (argc == 2 && mode == "mixed_workload_fast") {
        g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
        std::signal(SIGPIPE, SIG_IGN);
        return Run(MixedWorkloadFast);
    }
#endif
    if (argc == 2 && mode == "slow_reader_staircase") {
        g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
        std::signal(SIGPIPE, SIG_IGN);

        /**
         * Warm the runtime's lazy poller descriptors before sampling. No Engine exists yet.
         */
        return Run([] {
            Take(StartCo([] { bbtco_sleep(1); }));
            bbt_net_test::RunStaircaseGenerations(
                "TLS slow_reader_staircase", [](unsigned generation) { SlowReader(true, generation); });
        });
    }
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
        else if (test == "slow_reader_pressure")
            SlowReader(false);
        else if (
            test == "pressure_timeout" || test == "pressure_cancel" || test == "zero_timeout" || test == "zero_cancel"
            || test == "zero_failure" || test == "partial" || test == "deferred")
            WriteCase(test);
        else
            TLS_CHECK(false);
    });
}
