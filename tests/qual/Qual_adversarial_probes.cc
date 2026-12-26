#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/common/Codec.hpp>
#include <bbt/infra/common/PositionalCodec.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/config/FileSource.hpp>
#include <bbt/infra/config/MemorySource.hpp>
#include <bbt/infra/config/Value.hpp>
#include <bbt/infra/config/Watch.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/net/TlsAcceptor.hpp>
#include <bbt/infra/net/TlsSource.hpp>
#include <bbt/infra/redis/Client.hpp>
#include <bbt/infra/rpc/Client.hpp>
#include <bbt/infra/rpc/Server.hpp>
#include <bbt/infra/rpc/SessionCodec.hpp>

#ifdef BBT_QUAL_HAS_MONGO
#include <bbt/infra/mongo/Bson.hpp>
#endif

#ifdef BBT_QUAL_HAS_MCP
#include <bbt/infra/mcp/HttpTransport.hpp>
#include <bbt/infra/mcp/JsonValue.hpp>
#include <bbt/infra/mcp/Server.hpp>
#include <bbt/infra/mcp/StdioTransport.hpp>
#include <bbt/infra/mcp/detail/Protocol.hpp>
#endif

#ifdef BBT_QUAL_HAS_CONSUL
#include <bbt/infra/consul/Client.hpp>
#endif

#include "../net/ProcessRuntimeTestMain.hpp"
#include "../net/TlsTestSupport.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

namespace {

namespace co = bbt::co;
using namespace bbt::infra;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

struct CaseFailure {
    std::string detail;
};

void Require(bool ok, const std::string& msg)
{
    if (!ok) {
        throw CaseFailure{msg};
    }
}

net::Address Loopback(std::uint16_t port = 0)
{
    std::error_code ec;
    auto addr = net::Address::Ip("127.0.0.1", port, ec);
    Require(!ec, "loopback_address_failed");
    return addr;
}

CallOptions CallAfter(std::chrono::milliseconds d = 3000ms)
{
    return {Clock::now() + d};
}

co::Deadline TimeAfter(std::chrono::milliseconds d = 3000ms)
{
    return Clock::now() + d;
}

co::WaitOptions WaitAfter(std::chrono::milliseconds d = 3000ms)
{
    return {Clock::now() + d};
}

class RawTcpListener {
public:
    RawTcpListener()
    {
        m_fd = ::socket(AF_INET, SOCK_STREAM, 0);
        Require(m_fd >= 0, "raw_listener_socket");
        int one = 1;
        (void)::setsockopt(m_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        Require(::bind(m_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0, "raw_listener_bind");
        Require(::listen(m_fd, 16) == 0, "raw_listener_listen");
        socklen_t len = sizeof(addr);
        Require(::getsockname(m_fd, reinterpret_cast<sockaddr*>(&addr), &len) == 0, "raw_listener_getsockname");
        m_port = ntohs(addr.sin_port);
    }

    ~RawTcpListener()
    {
        if (m_fd >= 0) {
            ::close(m_fd);
        }
    }

    std::uint16_t Port() const noexcept { return m_port; }

    int Accept(int timeout_ms = 3000) const
    {
        pollfd pfd{m_fd, POLLIN, 0};
        if (::poll(&pfd, 1, timeout_ms) <= 0) {
            return -1;
        }
        int fd = ::accept(m_fd, nullptr, nullptr);
        if (fd >= 0) {
            const int fl = ::fcntl(fd, F_GETFL, 0);
            if (fl >= 0 && (fl & O_NONBLOCK) != 0) {
                (void)::fcntl(fd, F_SETFL, fl & ~O_NONBLOCK);
            }
        }
        return fd;
    }

private:
    int m_fd = -1;
    std::uint16_t m_port = 0;
};

int ConnectRawTcp(std::uint16_t port, int timeout_ms = 2000)
{
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }
    timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
    (void)::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    (void)::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

bool SendAllRaw(int fd, std::string_view data)
{
    std::size_t off = 0;
    while (off < data.size()) {
        const ssize_t n = ::send(fd, data.data() + off, data.size() - off, MSG_NOSIGNAL);
        if (n <= 0) {
            return false;
        }
        off += static_cast<std::size_t>(n);
    }
    return true;
}

std::string RecvSomeRaw(int fd, std::size_t max_bytes = 4096)
{
    std::string out(max_bytes, '\0');
    const ssize_t n = ::recv(fd, out.data(), out.size(), 0);
    if (n <= 0) {
        return {};
    }
    out.resize(static_cast<std::size_t>(n));
    return out;
}

void YieldPause(std::chrono::milliseconds d = 1ms)
{
    if (co::IsInCoroutineContext()) {
        (void)bbt_co_await bbtco_sleep(d.count());
    } else {
        std::this_thread::sleep_for(d);
    }
}

void JoinNonBlocking(std::thread& t, const std::atomic_bool& done)
{
    while (!done.load(std::memory_order_acquire)) {
        YieldPause(1ms);
    }
    if (t.joinable()) {
        t.join();
    }
}

struct ScopedJoin {
    std::thread& t;
    const std::atomic_bool& done;

    ~ScopedJoin()
    {
        if (t.joinable()) {
            JoinNonBlocking(t, done);
        }
    }
};

class QualEngineHost {
public:
    std::shared_ptr<net::Engine> engine = net::Engine::Create(nullptr);
    std::shared_ptr<net::TcpClient> source = std::make_shared<net::TcpClient>(engine);

    void Start(bool listen = true, std::size_t outbound_bytes = 1024 * 1024, int sndbuf = 0)
    {
        acceptor_ = std::make_shared<net::TcpServer>(engine);
        net::EngineConfig cfg;
        cfg.runtime_progress = net::RuntimeProgress::Independent;
        cfg.options.num_event_loop = 1;
        cfg.options.max_outbound_bytes = outbound_bytes;
        cfg.options.socket_send_buffer = sndbuf;
        if (listen) {
            Require(!acceptor_->EnableAcceptHandoff(32), "enable_handoff");
            cfg.listen_addresses = {Loopback()};
        }
        returned_.store(false, std::memory_order_release);
        runner_ = std::thread([this, cfg] {
            run_err_ = engine->Run(cfg);
            if (engine->Phase() == net::EnginePhase::Closing) {
                (void)engine->FinalizeNative();
            }
            returned_.store(true, std::memory_order_release);
        });
        const auto end = Clock::now() + 3s;
        while (engine->Phase() != net::EnginePhase::Running) {
            if (engine->Phase() == net::EnginePhase::Stopped || returned_.load() || Clock::now() >= end) {
                Close();
                Require(false, "engine_start_failed:" + run_err_.message());
            }
            YieldPause(1ms);
        }
    }

    std::shared_ptr<net::TcpServer> Acceptor() const { return acceptor_; }

    std::uint16_t Port() const
    {
        std::vector<net::Address> addrs;
        Require(!engine->LocalAddresses(addrs) && !addrs.empty(), "engine_local_addr");
        return addrs[0].Port();
    }

    void Close()
    {
        if (runner_.joinable()) {
            (void)engine->Close();
            JoinNonBlocking(runner_, returned_);
        }
    }

    ~QualEngineHost() { Close(); }

private:
    std::shared_ptr<net::TcpServer> acceptor_;
    std::error_code run_err_;
    std::atomic_bool returned_{false};
    std::thread runner_;
};

void CaseCommonPositionalUtf8AndBounds()
{
    const std::vector<std::vector<std::uint8_t>> bad_utf8 = {
        {0xc0, 0xaf},
        {0xed, 0xa0, 0x80},
        {0xf4, 0x90, 0x80, 0x80},
        {0xe2, 0x82},
        {0x80},
    };
    for (const auto& s : bad_utf8) {
        Require(!Codec<std::string>::Decode(s), "Codec<string> accepted invalid UTF-8");
    }

    const auto sample_tup = std::make_tuple(std::int64_t{42}, std::string{"hello"}, true);
    auto encoded = rpc::EncodeTuple(sample_tup, std::make_index_sequence<3>{});
    Require(bool(encoded), "EncodeTuple failed");
    std::vector<std::uint8_t> truncated(encoded.value().begin(), encoded.value().end() - 1);
    Require(
        !rpc::DecodeTuple<std::int64_t, std::string, bool>(truncated, std::make_index_sequence<3>{}),
        "DecodeTuple accepted truncated input");
    std::vector<std::uint8_t> with_trailing = encoded.value();
    with_trailing.push_back('X');
    Require(
        !rpc::DecodeTuple<std::int64_t, std::string, bool>(with_trailing, std::make_index_sequence<3>{}),
        "DecodeTuple accepted trailing garbage");

    for (const auto& s : bad_utf8) {
        const std::string bad_str(reinterpret_cast<const char*>(s.data()), s.size());
        auto enc_bad = rpc::EncodeTuple(std::make_tuple(bad_str), std::make_index_sequence<1>{});
        Require(
            !bool(enc_bad) && enc_bad.error().code == ErrorCode::ProtocolError,
            "PositionalCodec<string> EncodeTuple accepted invalid UTF-8");

        std::vector<std::uint8_t> framed;
        rpc::PutU32(framed, 1);
        framed.push_back(static_cast<std::uint8_t>(rpc::WireType::String));
        rpc::PutU32(framed, static_cast<std::uint32_t>(s.size()));
        framed.insert(framed.end(), s.begin(), s.end());

        auto dec_bad = rpc::DecodeTuple<std::string>(framed, std::make_index_sequence<1>{});
        Require(
            !bool(dec_bad) && dec_bad.error().code == ErrorCode::ProtocolError,
            "PositionalCodec<string> DecodeTuple accepted invalid UTF-8");
        auto dec_at_bad = rpc::DecodeAt<std::string>(framed, 0);
        Require(
            !bool(dec_at_bad) && dec_at_bad.error().code == ErrorCode::ProtocolError,
            "PositionalCodec<string> DecodeAt accepted invalid UTF-8");
    }

    const std::vector<std::uint8_t> raw_bytes{0xed, 0xa0, 0x80};
    auto enc_raw = rpc::EncodeTuple(std::make_tuple(raw_bytes), std::make_index_sequence<1>{});
    Require(bool(enc_raw), "PositionalCodec<bytes> EncodeTuple failed on raw binary");
    auto dec_raw = rpc::DecodeTuple<std::vector<std::uint8_t>>(enc_raw.value(), std::make_index_sequence<1>{});
    Require(bool(dec_raw) && std::get<0>(dec_raw.value()) == raw_bytes, "PositionalCodec<bytes> roundtrip mismatch");
}

void CaseConfigFingerprintCollision()
{
    auto v1 = config::Value::FromMap({{"a", "1\nb=2"}});
    auto v2 = config::Value::FromMap({{"a", "1"}, {"b", "2"}});
    Require(
        v1.Fingerprint() != v2.Fingerprint(),
        "Value::Fingerprint collision between {\"a\":\"1\\nb=2\"} and {\"a\":\"1\",\"b\":\"2\"}: " + v1.Fingerprint());
}

void CaseRpcMetadataAmplificationBound()
{
    std::vector<std::uint8_t> wire;
    wire.push_back(0x08);
    wire.push_back(0x03);
    const std::uint8_t entry[] = {0x62, 0x06, 0x0a, 0x01, 'k', 0x12, 0x01, 'v'};
    wire.reserve(2 + 5000 * sizeof(entry));
    for (int i = 0; i < 5000; ++i) {
        wire.insert(wire.end(), entry, entry + sizeof(entry));
    }
    auto res = rpc::DecodeSessionFrame(wire.data(), wire.size());
    Require(!bool(res), "DecodeSessionFrame accepted 5000 metadata entries");

    std::vector<std::uint8_t> unknown_field = {0x08, 0x03, 0xb0, 0x09, 0x01};
    auto ures = rpc::DecodeSessionFrame(unknown_field.data(), unknown_field.size());
    Require(!bool(ures), "DecodeSessionFrame accepted frame with reserved field 150");
}

void CaseRpcSmallFrameCoalescedPipeline()
{
    rpc::SessionFrame hello;
    hello.kind = rpc::FrameKind::Hello;
    hello.peer_identity = "peer-a";
    hello.session_epoch = 1;
    hello.connection_nonce = 7;
    auto frame = rpc::EncodeFramedSessionFrame(hello, 1024);
    Require(bool(frame), "encode small frame failed");
    std::vector<std::uint8_t> coalesced;
    while (coalesced.size() <= 2400) {
        coalesced.insert(coalesced.end(), frame.value().begin(), frame.value().end());
    }
    rpc::SessionFrameDecoder decoder(1024);
    auto feed = decoder.Feed(coalesced.data(), coalesced.size());
    Require(
        bool(feed),
        feed ? std::string{}
             : "SessionFrameDecoder rejected valid coalesced frames in one chunk (max_frame_bytes=1024, chunk="
                   + std::to_string(coalesced.size()) + "): " + feed.error().message);
}

#ifdef BBT_QUAL_HAS_MONGO
void CaseMongoBsonFromJsonMalformed()
{
    const std::vector<std::string> malformed = {
        "",
        "[]",
        "[1,2,3]",
        "{}{}",
        "{\"a\":1} trailing",
        "{\"a\":",
        std::string("{\"a\":\"x\0y\"}", 11),
        "{\"a\":1,}",
        "not json",
        "{\"x\":{\"$numberLong\":\"999999999999999999999999999999\"}}",
    };
    for (const auto& m : malformed) {
        auto res = mongo::Document::FromJson(m);
        Require(!bool(res), "Document::FromJson accepted malformed JSON: " + m.substr(0, 32));
    }
    std::string deep(200, '{');
    for (int i = 0; i < 200; ++i) {
        deep += "\"a\":";
    }
    deep += "1";
    deep += std::string(200, '}');
    (void)mongo::Document::FromJson(deep);
}
#endif

#ifdef BBT_QUAL_HAS_CONSUL
void CaseConsulUrlAndTokenBounds()
{
    const std::vector<std::string> bad_urls = {
        "",
        "https://127.0.0.1:8500",
        "http://localhost:8500",
        "http://10.0.0.1:8500",
        "http://169.254.169.254:80",
        "http://127.0.0.1:0",
        "http://127.0.0.1:70000",
        "http://127.0.0.1:8500/v1/agent",
        "http://127.0.0.1:8500?x=1",
        "http://127.0.0.1:8500#frag",
    };
    for (const auto& u : bad_urls) {
        consul::Options opts;
        opts.agent_url = u;
        auto res = consul::Client::Create(nullptr, opts);
        Require(!bool(res), "consul accepted bad agent_url: " + u);
    }
}
#endif

static void (*g_active_runtime_fn)() = nullptr;
static bool g_runtime_failed = false;
static std::string g_runtime_detail;

int RuntimeMainTask()
{
    try {
        g_active_runtime_fn();
        return 0;
    } catch (const CaseFailure& f) {
        g_runtime_failed = true;
        g_runtime_detail = f.detail;
        return 1;
    } catch (const std::exception& e) {
        g_runtime_failed = true;
        g_runtime_detail = std::string("exception:") + e.what();
        return 1;
    }
}

int RunWithRuntime(void (*fn)())
{
    std::signal(SIGPIPE, SIG_IGN);
    g_active_runtime_fn = fn;
    g_runtime_failed = false;
    g_runtime_detail.clear();
    co::RuntimeOptions opts;
    opts.initial_workers = 4;
    opts.default_stack = co::StackRequest{256 * 1024, true};
    auto end = co::RuntimeMain::Run(&RuntimeMainTask, nullptr, opts);
    if (g_runtime_failed) {
        std::cerr << "DETAIL " << g_runtime_detail << "\n";
        return 1;
    }
    if (end.terminal != co::RuntimeMain::Terminal::MainReturned || end.exit_code != 0) {
        std::cerr << "DETAIL runtime_exit=" << end.exit_code << "\n";
        return 1;
    }
    return 0;
}

void CaseHttpSmugglingAndMalformed()
{
    QualEngineHost host;
    host.Start(true);
    std::atomic_int handler_hits{0};
    std::atomic_bool bad_host_reached{false};

    http::ServerOptions sopts;
    sopts.limits.max_header_bytes = 4096;
    sopts.limits.max_body_bytes = 4096;
    sopts.limits.incoming_timeout = 1000ms;
    sopts.max_target_bytes = 1024;

    auto server_res = http::Server::Create(
        host.Acceptor(),
        [&](IncomingCallContext, http::IncomingRequest req) -> result<http::Response> {
            handler_hits.fetch_add(1);
            for (const auto& h : req.headers) {
                if ((h.first == "Host" || h.first == "host")
                    && (h.second == "evil:0" || h.second == "999.999.999.999")) {
                    bad_host_reached.store(true);
                }
            }
            return result<http::Response>::ok(http::Response{200, {}, "ok"});
        },
        sopts);
    Require(bool(server_res), "http_server_create");
    auto server = std::move(server_res.value());
    Require(bool(server->Start()), "http_server_start");
    const auto port = host.Port();

    const std::vector<std::pair<std::string, std::string>> must_reject = {
        {"cl_te_smuggle",
         "POST /s HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"},
        {"dup_cl", "POST /s HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\nab"},
        {"bare_lf", "GET /s HTTP/1.1\nHost: 127.0.0.1\n\n"},
        {"obs_fold", "GET /s HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Foo: a\r\n b\r\n\r\n"},
        {"missing_host", "GET /s HTTP/1.1\r\n\r\n"},
        {"dup_host", "GET /s HTTP/1.1\r\nHost: 127.0.0.1\r\nHost: 127.0.0.2\r\n\r\n"},
        {"expect_header", "POST /s HTTP/1.1\r\nHost: 127.0.0.1\r\nExpect: 100-continue\r\nContent-Length: 0\r\n\r\n"},
        {"upgrade_header", "GET /s HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\n\r\n"},
        {"oversized_header", "GET /s HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Big: " + std::string(5000, 'A') + "\r\n\r\n"},
        {"oversized_body",
         "POST /s HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 5000\r\n\r\n" + std::string(5000, 'B')},
    };
    std::vector<std::string> findings;
    for (const auto& [name, wire] : must_reject) {
        const int before = handler_hits.load();
        int fd = ConnectRawTcp(port);
        Require(fd >= 0, "connect_" + name);
        (void)SendAllRaw(fd, wire);
        auto resp = RecvSomeRaw(fd);
        ::close(fd);
        if (handler_hits.load() != before) {
            findings.push_back("reached_handler:" + name);
        } else if (!resp.empty() && resp.find("HTTP/1.1 4") != 0 && resp.find("HTTP/1.1 5") != 0) {
            findings.push_back("non_4xx:" + name);
        }
    }

    {
        int fd = ConnectRawTcp(port);
        Require(fd >= 0, "connect_bad_host");
        (void)SendAllRaw(fd, "GET /x HTTP/1.1\r\nHost: evil:0\r\n\r\n");
        (void)RecvSomeRaw(fd);
        ::close(fd);
    }

    (void)bbt_co_await server->Shutdown(TimeAfter(3000ms));
    server.reset();
    host.Close();
    if (bad_host_reached.load()) {
        findings.push_back("ValidHost_accepted_port_0(Server.cc:130)");
    }
    if (!findings.empty()) {
        std::string joined;
        for (std::size_t i = 0; i < findings.size(); ++i) {
            if (i > 0) {
                joined += "; ";
            }
            joined += findings[i];
        }
        Require(false, "HTTP smuggling/header validation gaps: " + joined);
    }
}

void CaseHttpSlowlorisHeaderTimeout()
{
    QualEngineHost host;
    host.Start(true);
    http::ServerOptions sopts;
    sopts.limits.incoming_timeout = 350ms;
    auto server_res = http::Server::Create(
        host.Acceptor(),
        [](IncomingCallContext, http::IncomingRequest) -> result<http::Response> {
            return result<http::Response>::ok(http::Response{200, {}, "ok"});
        },
        sopts);
    Require(bool(server_res), "http_slowloris_server");
    auto server = std::move(server_res.value());
    Require(bool(server->Start()), "http_slowloris_start");
    const auto port = host.Port();

    std::atomic_bool closed_boundedly{false};
    std::atomic_bool attacker_done{false};
    std::thread attacker([&]() {
        int fd = ConnectRawTcp(port, 1500);
        if (fd < 0) {
            attacker_done.store(true, std::memory_order_release);
            return;
        }
        (void)SendAllRaw(fd, "GET /slow HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Slow: ");
        const auto t0 = Clock::now();
        while (Clock::now() - t0 < 2000ms) {
            std::this_thread::sleep_for(80ms);
            char b = 'a';
            const ssize_t s = ::send(fd, &b, 1, MSG_NOSIGNAL);
            char rbuf[64];
            const ssize_t r = ::recv(fd, rbuf, sizeof(rbuf), MSG_DONTWAIT);
            if (s <= 0 || r == 0
                || (r > 0
                    && std::string_view(rbuf, static_cast<std::size_t>(r)).find("408") != std::string_view::npos)) {
                closed_boundedly.store(true);
                break;
            }
        }
        ::close(fd);
        attacker_done.store(true, std::memory_order_release);
    });
    ScopedJoin attacker_guard{attacker, attacker_done};

    http::ClientOptions copts;
    copts.base_url = "http://127.0.0.1:" + std::to_string(port);
    copts.SetTimeout(1000ms);
    auto cli_res = http::Client::Create(host.source, copts);
    Require(bool(cli_res), "http_healthy_cli");
    auto cli = std::move(cli_res.value());
    auto res = bbt_co_await cli->Get("/ok", {}, CallAfter(1500ms));
    Require(bool(res) && res.value().status_code == 200, "healthy_client_blocked_by_slowloris");

    JoinNonBlocking(attacker, attacker_done);
    (void)bbt_co_await cli->Shutdown(TimeAfter(2000ms));
    cli.reset();
    (void)bbt_co_await server->Shutdown(TimeAfter(2000ms));
    server.reset();
    host.Close();
    Require(closed_boundedly.load(), "slowloris_connection_not_reaped_within_2s");
}

class DelayedStreamBody final : public http::ResponseBody {
public:
    bbt_co_async result<http::StreamStart> Start(const co::WaitOptions&) override
    {
        http::StreamStart st;
        st.mode = http::StreamStart::Mode::Chunked;
        st.status_code = 200;
        st.first_chunk = "chunk0-";
        return result<http::StreamStart>::ok(std::move(st));
    }

    bbt_co_async result<std::optional<std::string>> Next(const co::WaitOptions&) override
    {
        if (m_cancelled.load() || m_step >= 3) {
            return result<std::optional<std::string>>::ok(std::nullopt);
        }
        (void)bbt_co_await bbtco_sleep(200);
        if (m_cancelled.load()) {
            return result<std::optional<std::string>>::err(MakeError(ErrorCode::Cancelled, "cancelled"));
        }
        ++m_step;
        return result<std::optional<std::string>>::ok("part" + std::to_string(m_step));
    }

    void Cancel() noexcept override { m_cancelled.store(true); }

private:
    int m_step = 0;
    std::atomic_bool m_cancelled{false};
};

void CaseHttpStreamingLifetimeTruncation()
{
    QualEngineHost host;
    host.Start(true);
    http::ServerOptions sopts;
    sopts.limits.incoming_timeout = 300ms;
    http::StreamingOptions st_opts;
    st_opts.max_stream_lifetime = 2500ms;
    st_opts.stream_write_timeout = 1000ms;

    auto server_res = http::Server::CreateStreaming(
        host.Acceptor(),
        [](IncomingCallContext, http::IncomingRequest) -> result<http::ServerReply> {
            return result<http::ServerReply>::ok(http::ServerReply{std::make_shared<DelayedStreamBody>()});
        },
        sopts,
        st_opts);
    Require(bool(server_res), "stream_server_create");
    auto server = std::move(server_res.value());
    Require(bool(server->Start()), "stream_server_start");

    http::ClientOptions copts;
    copts.base_url = "http://127.0.0.1:" + std::to_string(host.Port());
    copts.SetTimeout(3000ms);
    auto cli_res = http::Client::Create(host.source, copts);
    Require(bool(cli_res), "stream_client_create");
    auto cli = std::move(cli_res.value());

    auto res = bbt_co_await cli->Get("/stream", {}, CallAfter(3000ms));
    const bool ok = bool(res) && res.value().status_code == 200 && res.value().body == "chunk0-part1part2part3";
    const std::string detail = bool(res)
                                   ? ("status=" + std::to_string(res.value().status_code) + " body=" + res.value().body)
                                   : ("err=" + res.error().message);

    (void)bbt_co_await cli->Shutdown(TimeAfter(2000ms));
    cli.reset();
    (void)bbt_co_await server->Shutdown(TimeAfter(2000ms));
    server.reset();
    host.Close();
    Require(ok, "streaming_truncated_by_incoming_timeout (Server.cc:1713): " + detail);
}

void CaseHttpClientOver1MiBTcpWrite()
{
    QualEngineHost host;
    host.Start(true, 1024 * 1024);
    http::ServerOptions sopts;
    sopts.limits.max_body_bytes = 4 * 1024 * 1024;
    auto server_res = http::Server::Create(
        host.Acceptor(),
        [](IncomingCallContext, http::IncomingRequest req) -> result<http::Response> {
            return result<http::Response>::ok(http::Response{200, {}, std::to_string(req.body.size())});
        },
        sopts);
    Require(bool(server_res), "big_http_server");
    auto server = std::move(server_res.value());
    Require(bool(server->Start()), "big_http_start");

    http::ClientOptions copts;
    copts.base_url = "http://127.0.0.1:" + std::to_string(host.Port());
    copts.SetTimeout(3000ms);
    auto cli_res = http::Client::Create(host.source, copts);
    Require(bool(cli_res), "big_http_cli");
    auto cli = std::move(cli_res.value());

    std::string payload(1200 * 1024, 'Z');
    auto res =
        bbt_co_await cli->Post("/big", http::RequestBody{payload, "application/octet-stream"}, {}, CallAfter(3000ms));
    const bool ok = bool(res) && res.value().status_code == 200 && res.value().body == std::to_string(payload.size());
    const std::string detail = bool(res) ? ("status=" + std::to_string(res.value().status_code)) : res.error().message;

    (void)bbt_co_await cli->Shutdown(TimeAfter(2000ms));
    cli.reset();
    (void)bbt_co_await server->Shutdown(TimeAfter(2000ms));
    server.reset();
    host.Close();
    Require(ok, "http_client_over_1mib_tcp_write_failed (Http11.cc:144): " + detail);
}

void CaseTlsInvalidCertAndSanReject()
{
    tls_test::Certificate server_cert("wrong-host.example");
    tls_test::Certificate other_ca("other-ca.example");
    QualEngineHost srv_host;
    QualEngineHost cli_host;
    srv_host.Start(true);
    cli_host.Start(false);

    auto acceptor = std::make_shared<net::TlsAcceptor>(srv_host.Acceptor(), server_cert.Server());
    auto accept_task_done = std::make_shared<std::atomic_bool>(false);
    auto stop_accept = std::make_shared<std::atomic_bool>(false);
    bbtco [acceptor, stop_accept, accept_task_done]() {
        for (int i = 0; i < 4 && !stop_accept->load(std::memory_order_acquire); ++i) {
            auto [aerr, conn] = bbt_co_await acceptor->Accept(WaitAfter(1200ms));
            if (!aerr && conn) {
                (void)conn->Close();
            }
        }
        accept_task_done->store(true, std::memory_order_release);
    };

    struct AcceptGuard {
        std::shared_ptr<std::atomic_bool> stop;
        std::shared_ptr<std::atomic_bool> done;
        QualEngineHost& srv;
        bool settled = false;

        void Finish()
        {
            if (settled) {
                return;
            }
            stop->store(true, std::memory_order_release);

            /**
             * Close the server engine first so any pending Accept() wakes promptly.
             */
            (void)srv.engine->Close();
            const auto wait_end = Clock::now() + 5s;
            while (!done->load(std::memory_order_acquire) && Clock::now() < wait_end) {
                YieldPause(2ms);
            }
            settled = done->load(std::memory_order_acquire);
            srv.Close();
        }

        ~AcceptGuard() { Finish(); }
    } accept_guard{stop_accept, accept_task_done, srv_host};

    const auto target = Loopback(srv_host.Port());

    {
        net::TlsClientOptions bad_san{"expected.example", server_cert.cert};
        auto src = std::make_shared<net::TlsSource>(cli_host.source, bad_san);
        auto [cerr, c] = bbt_co_await src->Connect(target, WaitAfter(1500ms));
        Require(bool(cerr) && !c, "TLS client accepted mismatched SAN");
    }

    {
        net::TlsClientOptions bad_ca{"wrong-host.example", other_ca.cert};
        auto src = std::make_shared<net::TlsSource>(cli_host.source, bad_ca);
        auto [cerr, c] = bbt_co_await src->Connect(target, WaitAfter(1500ms));
        Require(bool(cerr) && !c, "TLS client accepted untrusted CA");
    }

    {
        int fd = ConnectRawTcp(srv_host.Port());
        Require(fd >= 0, "tls_raw_garbage_connect");
        (void)SendAllRaw(fd, "GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        (void)bbt_co_await bbtco_sleep(50);
        ::close(fd);
    }

    {
        int fd = ConnectRawTcp(srv_host.Port());
        Require(fd >= 0, "tls_trunc_connect");
        const std::string trunc("\x16\x03\x01\x00\x20\x01\x00", 7);
        (void)SendAllRaw(fd, trunc);
        ::close(fd);
    }

    accept_guard.Finish();
    cli_host.Close();
    Require(accept_guard.settled, "tls_accept_task_did_not_settle");
}

void CaseRpcOver1MiBFrameTcp()
{
    QualEngineHost srv_host;
    QualEngineHost cli_host;
    srv_host.Start(true, 1024 * 1024);
    cli_host.Start(false, 1024 * 1024);

    rpc::ClientOptions srv_owner_opts;
    srv_owner_opts.SetLocalIdentity("srv-big").SetTrustedNetworkPlaintext(true);
    auto srv_owner_res = rpc::CoRpcClient::Create(srv_host.source, srv_owner_opts);
    Require(bool(srv_owner_res), "rpc_srv_owner");
    auto srv_owner = std::move(srv_owner_res.value());

    rpc::ServerOptions sopts;
    sopts.SetListenAddress(Loopback());
    auto server_res = rpc::CoRpcServer::Create(
        srv_host.Acceptor(),
        srv_owner,
        [](rpc::AdmissionItem&&) { return result<void>::err(MakeError(ErrorCode::InvalidArgument, "unused")); },
        sopts);
    Require(bool(server_res), "rpc_srv_create");
    auto server = std::move(server_res.value());
    Require(
        bool(server->RegisterRpc(
            "qual/big",
            [](rpc::Request req) -> result<rpc::Response> {
                auto resp = rpc::Response::FromRequest(req);
                resp.SetPayload({'O', 'K'});
                return result<rpc::Response>::ok(std::move(resp));
            })),
        "rpc_register");
    Require(bool(server->Start()), "rpc_srv_start");

    rpc::ClientOptions cli_opts;
    cli_opts.SetLocalIdentity("cli-big").SetTrustedNetworkPlaintext(true);
    auto cli_res = rpc::CoRpcClient::Create(cli_host.source, cli_opts);
    Require(bool(cli_res), "rpc_cli_create");
    auto cli = std::move(cli_res.value());

    rpc::Request req("qual", "big");
    req.SetRequestId("qual-big-1")
        .SetRequestSchema("req")
        .SetResponseSchema("resp")
        .SetReply(rpc::ReplyMode::Required)
        .SetTraffic(rpc::TrafficClass::Service)
        .SetPayload(std::vector<std::uint8_t>(1300 * 1024, 0x42));
    const std::string target = "tcp://127.0.0.1:" + std::to_string(srv_host.Port());
    auto res = bbt_co_await cli->Call(target, std::move(req), CallAfter(3000ms));
    const bool ok = bool(res);
    const std::string detail = ok ? "ok" : res.error().message;

    (void)bbt_co_await cli->Shutdown(TimeAfter(2000ms));
    cli.reset();
    (void)bbt_co_await server->Shutdown(TimeAfter(2000ms));
    server.reset();
    (void)bbt_co_await srv_owner->Shutdown(TimeAfter(2000ms));
    srv_owner.reset();
    cli_host.Close();
    srv_host.Close();
    Require(ok, "rpc_over_1mib_frame_killed_session (Tcp.cc:81-98): " + detail);
}

void CaseRpcHandshakeNonceMismatch()
{
    RawTcpListener raw_srv;
    std::atomic_bool peer_sent_bad_ack{false};
    std::atomic_bool peer_done{false};
    std::thread peer([&]() {
        int fd = raw_srv.Accept(3000);
        if (fd < 0) {
            peer_done.store(true, std::memory_order_release);
            return;
        }
        std::uint8_t hdr[4]{};
        if (::recv(fd, hdr, 4, MSG_WAITALL) == 4) {
            const std::uint32_t len = rpc::DecodeFramePrefix(hdr);
            if (len > 0 && len <= 65536) {
                std::vector<std::uint8_t> body(len);
                if (::recv(fd, body.data(), len, MSG_WAITALL) == static_cast<ssize_t>(len)) {
                    auto hello = rpc::DecodeSessionFrame(body.data(), body.size());
                    if (bool(hello)) {
                        rpc::SessionFrame srv_hello;
                        srv_hello.kind = rpc::FrameKind::Hello;
                        srv_hello.peer_identity = "a-server";
                        srv_hello.session_epoch = 1;
                        srv_hello.connection_nonce = 0x12345678ULL;
                        rpc::SessionFrame ack;
                        ack.kind = rpc::FrameKind::HelloAck;
                        ack.peer_identity = "a-server";
                        ack.session_epoch = 1;
                        ack.connection_nonce = hello.value().connection_nonce ^ 0xdeadbeefULL;
                        auto enc1 = rpc::EncodeFramedSessionFrame(srv_hello);
                        auto enc2 = rpc::EncodeFramedSessionFrame(ack);
                        if (bool(enc1) && bool(enc2)) {
                            (void)SendAllRaw(
                                fd,
                                std::string_view(
                                    reinterpret_cast<const char*>(enc1.value().data()), enc1.value().size()));
                            (void)SendAllRaw(
                                fd,
                                std::string_view(
                                    reinterpret_cast<const char*>(enc2.value().data()), enc2.value().size()));
                            peer_sent_bad_ack.store(true);

                            /**
                             * Wait briefly to see whether client erroneously accepts handshake & sends HelloAck/Request.
                             */
                            std::this_thread::sleep_for(400ms);
                        }
                    }
                }
            }
        }
        ::close(fd);
        peer_done.store(true, std::memory_order_release);
    });
    ScopedJoin peer_guard{peer, peer_done};

    QualEngineHost host;

    QualEngineHost cli_host;
    cli_host.Start(false);
    rpc::ClientOptions copts;
    copts.SetLocalIdentity("z-client").SetTrustedNetworkPlaintext(true);
    auto cli_res = rpc::CoRpcClient::Create(cli_host.source, copts);
    Require(bool(cli_res), "rpc_nonce_cli");
    auto cli = std::move(cli_res.value());

    rpc::Request req("qual", "ping");
    req.SetRequestId("qual-nonce-1")
        .SetRequestSchema("req")
        .SetResponseSchema("resp")
        .SetReply(rpc::ReplyMode::Required)
        .SetTraffic(rpc::TrafficClass::Service);
    const std::string target = "tcp://127.0.0.1:" + std::to_string(raw_srv.Port());
    auto res = bbt_co_await cli->Call(target, std::move(req), CallAfter(1000ms));
    const bool rejected_protocol = !bool(res) && res.error().code == ErrorCode::ProtocolError;
    const std::string detail =
        bool(res) ? "unexpected_ok"
                  : ("code=" + std::to_string(static_cast<int>(res.error().code)) + " msg=" + res.error().message);

    JoinNonBlocking(peer, peer_done);
    (void)bbt_co_await cli->Shutdown(TimeAfter(2000ms));
    cli.reset();
    cli_host.Close();
    Require(peer_sent_bad_ack.load(), "peer_did_not_send_bad_ack");
    Require(
        rejected_protocol,
        "outbound_handshake_did_not_reject_wrong_nonce (!i_own_epoch, Handshake.cc:314-345): " + detail);
}

void CaseRedisResp3AttrPushOverflow()
{
    RawTcpListener raw_redis;
    std::atomic_bool peer_done{false};
    std::atomic_int peer_stage{0};
    std::thread peer([&]() {
        int fd = raw_redis.Accept(3000);
        if (fd < 0) {
            peer_stage.store(-1);
            peer_done.store(true, std::memory_order_release);
            return;
        }
        peer_stage.store(1);
        timeval tv{2, 0};
        (void)::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        (void)::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        auto hello_req = RecvSomeRaw(fd, 4096);
        if (hello_req.empty()) {
            peer_stage.store(-2);
            ::close(fd);
            peer_done.store(true, std::memory_order_release);
            return;
        }
        peer_stage.store(2);
        (void)SendAllRaw(fd, "%2\r\n+server\r\n+redis\r\n$5\r\nproto\r\n:3\r\n");

        auto cmd_req = RecvSomeRaw(fd, 4096);
        if (!cmd_req.empty()) {
            peer_stage.store(3);
            std::string burst = "|1\r\n+meta\r\n+tag\r\n$2\r\nok\r\n";
            for (int i = 0; i < 66; ++i) {
                burst += ">2\r\n+invalidate\r\n*1\r\n$1\r\nk\r\n";
            }
            (void)SendAllRaw(fd, burst);
            std::this_thread::sleep_for(200ms);
        }
        ::close(fd);
        peer_done.store(true, std::memory_order_release);
    });
    ScopedJoin peer_guard{peer, peer_done};

    QualEngineHost host;
    host.Start(false);
    redis::RedisHandshake hs;
    hs.protocol = redis::RedisProtocol::Resp3;
    auto cli_res = redis::CoRedisCli::Create(host.source, Loopback(raw_redis.Port()), hs);
    Require(bool(cli_res), "redis_resp3_create");
    auto cli = std::move(cli_res.value());
    auto conn_res = bbt_co_await cli->Connect(CallAfter(2000ms));
    if (!bool(conn_res)) {
        Require(
            false, "redis_resp3_connect(stage=" + std::to_string(peer_stage.load()) + "):" + conn_res.error().message);
    }

    bool threw_variant = false;
    std::string detail;
    try {
        auto get_res = bbt_co_await cli->Get("k", CallAfter(2000ms));
        if (!bool(get_res)) {
            detail = "err=" + get_res.error().message;
        } else if (!get_res.value().has_value() || *get_res.value() != "ok") {
            detail = "wrong_value";
        } else {
            detail = "ok";
        }
    } catch (const std::exception& e) {
        threw_variant = true;
        detail = std::string("threw:") + e.what();
    }

    (void)cli->Close();
    cli.reset();
    JoinNonBlocking(peer, peer_done);
    host.Close();
    Require(!threw_variant && detail == "ok", "resp3_attr_push_overflow_bug (Client.cc:1059-1068): " + detail);
}

#ifdef BBT_QUAL_HAS_MCP
void CaseMcpHttpHostBypass()
{
    QualEngineHost host;
    host.Start(true);
    mcp::ServerOptions sopts;
    auto server_res = mcp::McpServer::Create(sopts);
    Require(bool(server_res), "mcp_server_create");
    auto server = std::move(server_res.value());
    Require(bool(server->Start()), "mcp_server_start");

    mcp::McpHttpOptions hopts;
    hopts.allowed_hosts = {"localhost"};
    auto transport_res = mcp::McpHttpTransport::Create(server, host.Acceptor(), hopts);
    Require(bool(transport_res), "mcp_http_create");
    auto transport = std::move(transport_res.value());
    Require(bool(transport->Start()), "mcp_http_start");

    int fd = ConnectRawTcp(host.Port());
    Require(fd >= 0, "mcp_http_connect");
    const std::string body = R"({"jsonrpc":"2.0","id":1,"method":"ping"})";
    const std::string wire = "POST /mcp HTTP/1.1\r\n"
                             "Host: localhost:0\r\n"
                             "Accept: application/json, text/event-stream\r\n"
                             "Content-Type: application/json\r\n"
                             "Content-Length: "
                             + std::to_string(body.size()) + "\r\n\r\n" + body;
    const bool sent = SendAllRaw(fd, wire);
    std::string resp(4096, '\0');
    const ssize_t n = sent ? ::recv(fd, resp.data(), resp.size(), 0) : -1;
    const int recv_errno = (sent && n < 0) ? errno : 0;
    const bool closed_reject = sent && ((n == 0) || (n < 0 && recv_errno == ECONNRESET));
    resp.resize(n > 0 ? static_cast<std::size_t>(n) : 0);
    ::close(fd);

    (void)bbt_co_await transport->Shutdown(TimeAfter(2000ms));
    transport.reset();
    (void)server->Close();
    server.reset();
    host.Close();

    Require(
        sent && (closed_reject || resp.find("HTTP/1.1 421") == 0 || resp.find("HTTP/1.1 400") == 0),
        "McpHttpTransport HostOk + Server ValidHost accepted invalid Host port 'localhost:0' (HttpTransport.cc:564-608): "
            + (!sent ? std::string("send_failed")
                     : (n < 0 ? ("recv_errno=" + std::to_string(recv_errno)) : resp.substr(0, 80))));
}

void CaseMcpStdioOversizedLineTruncation()
{
    int in_pipe[2]{-1, -1};
    int out_pipe[2]{-1, -1};
    Require(::pipe(in_pipe) == 0 && ::pipe(out_pipe) == 0, "stdio_pipes");

    mcp::ServerOptions sopts;
    sopts.max_message_bytes = 256;
    auto server_res = mcp::McpServer::Create(sopts);
    Require(bool(server_res), "mcp_stdio_srv");
    auto server = std::move(server_res.value());
    Require(bool(server->Start()), "mcp_stdio_srv_start");

    mcp::StdioOptions io_opts;
    io_opts.stdin_fd = in_pipe[0];
    io_opts.stdout_fd = out_pipe[1];
    io_opts.max_line_bytes = 128;
    auto transport_res = mcp::McpStdioTransport::Start(server, io_opts);
    Require(bool(transport_res), "mcp_stdio_start");
    auto transport = std::move(transport_res.value());

    const std::string oversized =
        std::string(R"({"jsonrpc":"2.0","id":7,"method":"ping"})") + std::string(200, ' ') + "\n";
    (void)::write(in_pipe[1], oversized.data(), oversized.size());
    ::close(in_pipe[1]);

    (void)bbt_co_await bbtco_sleep(150);
    (void)bbt_co_await transport->Shutdown(TimeAfter(2000ms));
    transport.reset();
    (void)server->Close();
    server.reset();

    ::close(out_pipe[1]);
    std::string reply(4096, '\0');
    const ssize_t n = ::read(out_pipe[0], reply.data(), reply.size());
    if (n > 0) {
        reply.resize(static_cast<std::size_t>(n));
    } else {
        reply.clear();
    }
    ::close(in_pipe[0]);
    ::close(out_pipe[0]);

    Require(
        reply.find("-32700") != std::string::npos,
        "StdioTransport silently truncated & executed oversized line instead of -32700 (StdioTransport.cc:636): "
            + reply.substr(0, 120));
}
#endif

#ifdef BBT_QUAL_HAS_CONSUL
void CaseConsulOffCoroutineDtorCleanup()
{
    QualEngineHost host;
    host.Start(false);

    http::ClientOptions hopts;
    hopts.base_url = "http://127.0.0.1:8500";
    auto hcli_res = http::Client::Create(host.source, hopts);
    Require(bool(hcli_res), "consul_http_create");
    auto hcli = std::move(hcli_res).value();
    consul::Options opts;
    opts.agent_url = "http://127.0.0.1:8500";
    auto cli_res = consul::Client::Create(hcli, opts);
    Require(bool(cli_res), "consul_create");
    auto client = std::move(cli_res.value());
    Require(client.use_count() == 1 && !hcli->IsClosed(), "consul_dtor_requires_last_handle_and_open_http");

    bool native_close_rejected = false;
    std::atomic_bool closer_done{false};
    std::thread native_closer([&, client = std::move(client)]() mutable {
        const auto closed = client->Close();
        native_close_rejected =
            !closed && closed.error().code == ErrorCode::InvalidContext && !client->IsClosed() && !hcli->IsClosed();
        client.reset();
        closer_done.store(true, std::memory_order_release);
    });
    ScopedJoin closer_guard{native_closer, closer_done};
    JoinNonBlocking(native_closer, closer_done);

    Require(native_close_rejected, "consul::Client::Close() must reject native calls without sealing");
    const auto deadline = Clock::now() + 2s;
    while (!hcli->IsClosed() && Clock::now() < deadline) {
        YieldPause(1ms);
    }
    Require(hcli->IsClosed(), "native Consul destruction did not close the retained HTTP client");
}
#endif

struct CaseEntry {
    const char* name;
    const char* track;
    bool needs_runtime;
    void (*fn)();
};

const std::vector<CaseEntry>& Registry()
{
    static const std::vector<CaseEntry> kCases = {
        {"common.positional_utf8_and_bounds", "stable", false, &CaseCommonPositionalUtf8AndBounds},
        {"config.fingerprint_collision", "stable", false, &CaseConfigFingerprintCollision},
        {"rpc.metadata_amplification_bound", "stable", false, &CaseRpcMetadataAmplificationBound},
        {"rpc.small_frame_coalesced_pipeline", "stable", false, &CaseRpcSmallFrameCoalescedPipeline},
#ifdef BBT_QUAL_HAS_MONGO
        {"mongo.bson_from_json_malformed", "stable", false, &CaseMongoBsonFromJsonMalformed},
#endif
#ifdef BBT_QUAL_HAS_CONSUL
        {"consul.url_and_token_bounds", "experimental", false, &CaseConsulUrlAndTokenBounds},
#endif
        {"http.smuggling_and_malformed", "stable", true, &CaseHttpSmugglingAndMalformed},
        {"http.slowloris_header_timeout", "stable", true, &CaseHttpSlowlorisHeaderTimeout},
        {"http.streaming_lifetime_truncation", "stable", true, &CaseHttpStreamingLifetimeTruncation},
        {"http.client_over_1mib_tcp_write", "stable", true, &CaseHttpClientOver1MiBTcpWrite},
        {"tls.invalid_cert_and_san_reject", "stable", true, &CaseTlsInvalidCertAndSanReject},
        {"rpc.over_1mib_frame_tcp", "stable", true, &CaseRpcOver1MiBFrameTcp},
        {"rpc.handshake_nonce_mismatch", "stable", true, &CaseRpcHandshakeNonceMismatch},
        {"redis.resp3_attr_push_overflow", "stable", true, &CaseRedisResp3AttrPushOverflow},
#ifdef BBT_QUAL_HAS_MCP
        {"mcp.http_host_bypass", "experimental", true, &CaseMcpHttpHostBypass},
        {"mcp.stdio_oversized_line_truncation", "experimental", true, &CaseMcpStdioOversizedLineTruncation},
#endif
#ifdef BBT_QUAL_HAS_CONSUL
        {"consul.off_coroutine_dtor_cleanup", "experimental", true, &CaseConsulOffCoroutineDtorCleanup},
#endif
    };
    return kCases;
}

static std::string g_interop_cert_path;

void RunInteropServer()
{
    tls_test::Certificate cert("localhost");
    {
        std::error_code copy_ec;
        std::filesystem::copy_file(
            cert.cert, g_interop_cert_path, std::filesystem::copy_options::overwrite_existing, copy_ec);
        Require(!copy_ec, "interop_cert_copy");
    }

    QualEngineHost http_host;
    QualEngineHost tls_host;
    http_host.Start(true);
    tls_host.Start(true);

    auto http_srv_res = http::Server::Create(
        http_host.Acceptor(), [](IncomingCallContext, http::IncomingRequest req) -> result<http::Response> {
            if (req.target == "/echo") {
                return result<http::Response>::ok(http::Response{200, {{"X-Echo-Method", req.method}}, req.body});
            }
            if (req.target == "/ping") {
                return result<http::Response>::ok(http::Response{200, {{"Content-Type", "text/plain"}}, "pong"});
            }
            return result<http::Response>::ok(http::Response{404, {}, "not-found"});
        });
    Require(bool(http_srv_res), "interop_http_create");
    auto http_srv = std::move(http_srv_res.value());
    Require(bool(http_srv->Start()), "interop_http_start");

    auto tls_acc = std::make_shared<net::TlsAcceptor>(tls_host.Acceptor(), cert.Server());
    auto stop_tls = std::make_shared<std::atomic_bool>(false);
    auto tls_done = std::make_shared<std::atomic_bool>(false);
    bbtco [tls_acc, stop_tls, tls_done]() {
        while (!stop_tls->load(std::memory_order_acquire)) {
            auto [aerr, conn] = bbt_co_await tls_acc->Accept(WaitAfter(250ms));
            if (aerr || !conn) {
                continue;
            }
            net::Buffer buf;
            const auto rerr = conn->CoRead(buf, WaitAfter(1000ms));
            if (!rerr) {
                std::string reply = "TLS_ECHO:" + buf.CopyTo();
                (void)conn->CoWrite(std::move(reply), WaitAfter(1000ms));
            }
            (void)conn->Close();
        }
        tls_done->store(true, std::memory_order_release);
    };

    std::printf("INTEROP_READY %u %u\n", http_host.Port(), tls_host.Port());
    std::fflush(stdout);

    /* Wait until parent closes stdin (bounded 20s max). */
    std::atomic_bool stdin_closed{false};
    std::thread waiter([&]() {
        char ch = 0;
        while (::read(STDIN_FILENO, &ch, 1) > 0) {
        }
        stdin_closed.store(true, std::memory_order_release);
    });
    ScopedJoin waiter_guard{waiter, stdin_closed};
    const auto end = Clock::now() + 20s;
    while (!stdin_closed.load(std::memory_order_acquire) && Clock::now() < end) {
        YieldPause(10ms);
    }

    stop_tls->store(true, std::memory_order_release);
    (void)tls_host.engine->Close();
    const auto tend = Clock::now() + 5s;
    while (!tls_done->load(std::memory_order_acquire) && Clock::now() < tend) {
        YieldPause(5ms);
    }
    const bool tls_settled = tls_done->load(std::memory_order_acquire);
    (void)bbt_co_await http_srv->Shutdown(TimeAfter(2000ms));
    http_srv.reset();
    http_host.Close();
    tls_host.Close();
    Require(tls_settled, "interop_tls_task_did_not_settle");
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    if (argc == 3 && std::strcmp(argv[1], "--interop-server") == 0) {
        g_interop_cert_path = argv[2];
        return bbt_net_test::RunTestProcessExit([]() -> int { return RunWithRuntime(&RunInteropServer); });
    }
    if (argc == 2 && std::strcmp(argv[1], "--list") == 0) {
        for (const auto& c : Registry()) {
            std::printf("%s\t%s\t%s\n", c.name, c.track, c.needs_runtime ? "runtime" : "pure");
        }
        return 0;
    }
    if (argc != 2) {
        std::cerr << "usage: Qual_adversarial_probes <--list | case_name>\n";
        return 2;
    }
    const std::string_view target = argv[1];
    for (const auto& c : Registry()) {
        if (target == c.name) {
            if (!c.needs_runtime) {
                try {
                    c.fn();
                    std::printf("QUAL_CASE %s %s PASS ok\n", c.name, c.track);
                    return 0;
                } catch (const CaseFailure& f) {
                    std::printf("QUAL_CASE %s %s FAIL %s\n", c.name, c.track, f.detail.c_str());
                    return 1;
                } catch (const std::exception& e) {
                    std::printf("QUAL_CASE %s %s FAIL exception:%s\n", c.name, c.track, e.what());
                    return 1;
                }
            }
            return bbt_net_test::RunTestProcessExit([&]() -> int {
                const int rc = RunWithRuntime(c.fn);
                std::printf("QUAL_CASE %s %s %s\n", c.name, c.track, rc == 0 ? "PASS" : "FAIL");
                std::fflush(stdout);
                std::fflush(stderr);
                return rc;
            });
        }
    }
    std::cerr << "unknown case: " << target << "\n";
    return 2;
}
