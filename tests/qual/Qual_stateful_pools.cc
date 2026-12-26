#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/redis/Pool.hpp>
#include <bbt/infra/rpc/Client.hpp>
#include <bbt/infra/rpc/Server.hpp>

#include "../net/ProcessRuntimeTestMain.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

namespace co = bbt::co;
using namespace bbt::infra;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

struct ModelFail {
    std::string signature;
};

void Expect(bool cond, const std::string& sig)
{
    if (!cond) {
        throw ModelFail{sig};
    }
}

net::Address Loopback(std::uint16_t port = 0)
{
    std::error_code ec;
    auto addr = net::Address::Ip("127.0.0.1", port, ec);
    Expect(!ec, "env.loopback");
    return addr;
}

CallOptions CallAfter(std::chrono::milliseconds d = 2000ms)
{
    return {Clock::now() + d};
}

co::Deadline TimeAfter(std::chrono::milliseconds d = 2000ms)
{
    return Clock::now() + d;
}

class MiniRedisPeer {
public:
    MiniRedisPeer()
    {
        m_listen = ::socket(AF_INET, SOCK_STREAM, 0);
        Expect(m_listen >= 0, "redis_peer.socket");
        int one = 1;
        (void)::setsockopt(m_listen, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        Expect(::bind(m_listen, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0, "redis_peer.bind");
        Expect(::listen(m_listen, 16) == 0, "redis_peer.listen");
        socklen_t len = sizeof(addr);
        Expect(::getsockname(m_listen, reinterpret_cast<sockaddr*>(&addr), &len) == 0, "redis_peer.name");
        m_port = ntohs(addr.sin_port);
        m_thread = std::thread([this] { Serve(); });
    }

    ~MiniRedisPeer() { Stop(); }

    void Stop()
    {
        m_stop.store(true);
        if (m_listen >= 0) {
            ::shutdown(m_listen, SHUT_RDWR);
            ::close(m_listen);
            m_listen = -1;
        }
        while (!m_done.load(std::memory_order_acquire)) {
            if (co::IsInCoroutineContext()) {
                (void)bbt_co_await bbtco_sleep(1);
            } else {
                std::this_thread::sleep_for(1ms);
            }
        }
        if (m_thread.joinable()) {
            m_thread.join();
        }
    }

    std::uint16_t Port() const noexcept { return m_port; }

    void DropNext(bool v) noexcept { m_drop_next.store(v); }

private:
    void Serve()
    {
        std::vector<int> clients;
        while (!m_stop.load()) {
            std::vector<pollfd> pfds;
            pfds.push_back({m_listen, POLLIN, 0});
            for (int cfd : clients) {
                pfds.push_back({cfd, POLLIN, 0});
            }
            if (::poll(pfds.data(), pfds.size(), 50) <= 0) {
                continue;
            }
            const std::size_t existing = clients.size();
            if (pfds[0].revents & POLLIN) {
                int fd = ::accept(m_listen, nullptr, nullptr);
                if (fd >= 0) {
                    const int fl = ::fcntl(fd, F_GETFL, 0);
                    if (fl >= 0 && (fl & O_NONBLOCK) != 0) {
                        (void)::fcntl(fd, F_SETFL, fl & ~O_NONBLOCK);
                    }
                    clients.push_back(fd);
                }
            }
            char buf[512];
            for (std::size_t i = existing; i > 0; --i) {
                const std::size_t idx = i - 1;
                if (!(pfds[idx + 1].revents & (POLLIN | POLLHUP | POLLERR))) {
                    continue;
                }
                const int cfd = clients[idx];
                const ssize_t n = ::recv(cfd, buf, sizeof(buf), 0);
                if (n <= 0 || m_drop_next.exchange(false)) {
                    ::close(cfd);
                    clients.erase(clients.begin() + static_cast<std::ptrdiff_t>(idx));
                    continue;
                }
                const char* pong = "+PONG\r\n";
                if (::send(cfd, pong, 7, MSG_NOSIGNAL) != 7) {
                    ::close(cfd);
                    clients.erase(clients.begin() + static_cast<std::ptrdiff_t>(idx));
                }
            }
        }
        for (int cfd : clients) {
            ::close(cfd);
        }
        m_done.store(true, std::memory_order_release);
    }

    int m_listen = -1;
    std::uint16_t m_port = 0;
    std::atomic_bool m_stop{false};
    std::atomic_bool m_drop_next{false};
    std::atomic_bool m_done{false};
    std::thread m_thread;
};

class Host {
public:
    std::shared_ptr<net::Engine> engine = net::Engine::Create(nullptr);
    std::shared_ptr<net::TcpClient> source = std::make_shared<net::TcpClient>(engine);

    void Start()
    {
        acceptor_ = std::make_shared<net::TcpServer>(engine);
        Expect(!acceptor_->EnableAcceptHandoff(32), "host.handoff");
        net::EngineConfig cfg;
        cfg.runtime_progress = net::RuntimeProgress::Independent;
        cfg.options.num_event_loop = 1;
        cfg.listen_addresses = {Loopback()};
        returned_.store(false, std::memory_order_release);
        runner_ = std::thread([this, cfg] {
            err_ = engine->Run(cfg);
            if (engine->Phase() == net::EnginePhase::Closing) {
                (void)engine->FinalizeNative();
            }
            returned_.store(true, std::memory_order_release);
        });
        const auto end = Clock::now() + 3s;
        while (engine->Phase() != net::EnginePhase::Running) {
            Expect(
                engine->Phase() != net::EnginePhase::Stopped && !returned_.load() && Clock::now() < end, "host.start");
            if (co::IsInCoroutineContext()) {
                (void)bbt_co_await bbtco_sleep(1);
            } else {
                std::this_thread::sleep_for(1ms);
            }
        }
    }

    std::shared_ptr<net::TcpServer> Acceptor() const { return acceptor_; }

    std::uint16_t Port() const
    {
        std::vector<net::Address> addrs;
        Expect(!engine->LocalAddresses(addrs) && !addrs.empty(), "host.port");
        return addrs[0].Port();
    }

    void Close()
    {
        if (runner_.joinable()) {
            (void)engine->Close();
            while (!returned_.load(std::memory_order_acquire)) {
                if (co::IsInCoroutineContext()) {
                    (void)bbt_co_await bbtco_sleep(1);
                } else {
                    std::this_thread::sleep_for(1ms);
                }
            }
            runner_.join();
        }
    }

    ~Host() { Close(); }

private:
    std::shared_ptr<net::TcpServer> acceptor_;
    std::error_code err_;
    std::atomic_bool returned_{false};
    std::thread runner_;
};

std::vector<std::string> GenerateOps(std::uint64_t seed, bool negative)
{
    static constexpr const char* kPalette[] = {
        "http_get",
        "http_cancel_short",
        "rpc_call",
        "rpc_send",
        "redis_ping",
        "redis_drop_ping",
        "check_invariants",
    };
    std::mt19937_64 rng(seed);
    const std::size_t n = 10 + (rng() % 8);
    std::vector<std::string> ops;
    ops.reserve(n + 2);
    for (std::size_t i = 0; i < n; ++i) {
        ops.emplace_back(kPalette[rng() % (sizeof(kPalette) / sizeof(kPalette[0]))]);
    }
    if (negative) {
        ops.push_back("inject_synthetic_fault");
    }
    ops.push_back("stop");
    return ops;
}

std::vector<std::string> SplitTrace(std::string_view line)
{
    std::vector<std::string> out;
    std::istringstream iss{std::string(line)};
    std::string tok;
    while (iss >> tok) {
        out.push_back(std::move(tok));
    }
    return out;
}

static std::vector<std::string> g_ops;

int StatefulWork()
{
    int exit_code = 0;
    Host web_host;
    Host rpc_host;
    MiniRedisPeer redis_peer;
    std::shared_ptr<http::Server> http_srv;
    std::shared_ptr<http::Client> http_cli;
    std::shared_ptr<rpc::CoRpcClient> rpc_owner;
    std::shared_ptr<rpc::CoRpcServer> rpc_srv;
    std::shared_ptr<rpc::CoRpcClient> rpc_cli;
    std::shared_ptr<redis::CoRedisPool> redis_pool;
    bool stopped = false;

    try {
        web_host.Start();
        rpc_host.Start();

        http::ServerOptions hs_opts;
        auto http_srv_res = http::Server::Create(
            web_host.Acceptor(),
            [](IncomingCallContext, http::IncomingRequest req) -> result<http::Response> {
                if (req.target == "/slow") {
                    (void)bbt_co_await bbtco_sleep(60);
                }
                return result<http::Response>::ok(http::Response{200, {}, "ok"});
            },
            hs_opts);
        Expect(bool(http_srv_res), "setup.http_srv");
        http_srv = std::move(http_srv_res.value());
        Expect(bool(http_srv->Start()), "setup.http_srv_start");

        http::ClientOptions hc_opts;
        hc_opts.base_url = "http://127.0.0.1:" + std::to_string(web_host.Port());
        hc_opts.limits.max_connections = 2;
        hc_opts.limits.max_keepalive_connections = 2;
        hc_opts.SetTimeout(1500ms);
        auto http_cli_res = http::Client::Create(web_host.source, hc_opts);
        Expect(bool(http_cli_res), "setup.http_cli");
        http_cli = std::move(http_cli_res.value());

        rpc::ClientOptions rso;
        rso.SetLocalIdentity("sf-srv").SetTrustedNetworkPlaintext(true);
        auto rpc_owner_res = rpc::CoRpcClient::Create(rpc_host.source, rso);
        Expect(bool(rpc_owner_res), "setup.rpc_owner");
        rpc_owner = std::move(rpc_owner_res.value());

        rpc::ServerOptions rs_opts;
        rs_opts.SetListenAddress(Loopback());
        auto rpc_srv_res = rpc::CoRpcServer::Create(
            rpc_host.Acceptor(), rpc_owner, [](rpc::AdmissionItem&&) { return result<void>::ok(); }, rs_opts);
        Expect(bool(rpc_srv_res), "setup.rpc_srv");
        rpc_srv = std::move(rpc_srv_res.value());
        Expect(
            bool(rpc_srv->RegisterRpc(
                "sf/echo",
                [](rpc::Request req) -> result<rpc::Response> {
                    auto r = rpc::Response::FromRequest(req);
                    r.SetPayload(req.Payload());
                    return result<rpc::Response>::ok(std::move(r));
                })),
            "setup.rpc_reg");
        Expect(bool(rpc_srv->Start()), "setup.rpc_start");

        rpc::ClientOptions rco;
        rco.SetLocalIdentity("sf-cli").SetTrustedNetworkPlaintext(true);
        auto rpc_cli_res = rpc::CoRpcClient::Create(rpc_host.source, rco);
        Expect(bool(rpc_cli_res), "setup.rpc_cli");
        rpc_cli = std::move(rpc_cli_res.value());
        const std::string rpc_target = "tcp://127.0.0.1:" + std::to_string(rpc_host.Port());

        redis::CoRedisPool::PoolOptions rp_opts;
        rp_opts.connections = 2;
        rp_opts.max_waiters = 4;
        auto redis_pool_res = redis::CoRedisPool::Create(web_host.source, Loopback(redis_peer.Port()), rp_opts);
        Expect(bool(redis_pool_res), "setup.redis_pool");
        redis_pool = std::move(redis_pool_res.value());
        Expect(bool(bbt_co_await redis_pool->Connect(CallAfter(2000ms))), "setup.redis_connect");

        std::uint64_t expected_http_total = 0;

        auto check_invariants = [&]() {
            const auto hs = http_srv->Stats();
            Expect(
                hs.requests
                    == hs.requests_completed_total + hs.requests_failed_total + hs.requests_abandoned_total
                           + hs.inflight,
                "http.server.accounting_drift");
            const auto hc = http_cli->Stats();
            Expect(hc.active + hc.idle + hc.dialing <= 2, "http.pool.capacity_exceeded");
            Expect(
                hc.requests_total == hc.requests_succeeded_total + hc.requests_failed_total,
                "http.cli.accounting_drift");
            Expect(hc.requests_total == expected_http_total, "http.cli.total_mismatch");
            const auto rp = redis_pool->Stats();
            Expect(rp.borrowed + rp.idle <= 2, "redis.pool.capacity_exceeded");
        };

        for (std::size_t idx = 0; idx < g_ops.size(); ++idx) {
            const auto& op = g_ops[idx];
            std::cout << "STATEFUL_STEP " << (idx + 1) << ' ' << op << '\n' << std::flush;
            if (op == "http_get") {
                ++expected_http_total;
                auto r = bbt_co_await http_cli->Get("/ok", {}, CallAfter(1500ms));
                Expect(bool(r) && r.value().status_code == 200, "http.get.failed");
            } else if (op == "http_cancel_short") {
                ++expected_http_total;
                (void)bbt_co_await http_cli->Get("/slow", {}, CallAfter(15ms));
            } else if (op == "rpc_call") {
                rpc::Request req("sf", "echo");
                req.SetRequestId("sf-req-" + std::to_string(idx))
                    .SetRequestSchema("req")
                    .SetResponseSchema("resp")
                    .SetReply(rpc::ReplyMode::Required)
                    .SetTraffic(rpc::TrafficClass::Service)
                    .SetPayload({'a', 'b'});
                auto r = bbt_co_await rpc_cli->Call(rpc_target, std::move(req), CallAfter(1500ms));
                Expect(bool(r) && r.value().Payload().size() == 2, "rpc.call.failed");
            } else if (op == "rpc_send") {
                rpc::Request msg("sf", "note");
                msg.SetMessageId("sf-msg-" + std::to_string(idx))
                    .SetRequestSchema("req")
                    .SetResponseSchema("resp")
                    .SetReply(rpc::ReplyMode::None)
                    .SetTraffic(rpc::TrafficClass::Service)
                    .SetPayload({'x'});
                rpc::SendOptions so;
                so.SetDeadline(TimeAfter(1500ms));
                auto r = bbt_co_await rpc_cli->Send(rpc_target, std::move(msg), so);
                Expect(bool(r), "rpc.send.failed");
            } else if (op == "redis_ping") {
                auto r = bbt_co_await redis_pool->Ping(CallAfter(1500ms));
                if (!bool(r)) {
                    std::cerr << "REDIS_PING_ERR " << r.error().message << '\n';
                }
                Expect(bool(r), "redis.ping.failed");
            } else if (op == "redis_drop_ping") {
                redis_peer.DropNext(true);
                (void)bbt_co_await redis_pool->Ping(CallAfter(1000ms));
                auto rc = bbt_co_await redis_pool->Connect(CallAfter(1500ms));
                Expect(bool(rc), "redis.reconnect.failed");
                auto r = bbt_co_await redis_pool->Ping(CallAfter(1500ms));
                Expect(bool(r), "redis.repair.failed");
            } else if (op == "check_invariants") {
                check_invariants();
            } else if (op == "inject_synthetic_fault") {
                Expect(false, "synthetic.pool_invariant_fault");
            } else if (op == "stop") {
                stopped = true;
                break;
            } else {
                Expect(false, "invalid.unknown_op");
            }
            check_invariants();
        }
    } catch (const ModelFail& mf) {
        std::cout << "STATEFUL_FAILURE " << mf.signature << '\n' << std::flush;
        exit_code = 1;
    }

    /**
     * Orderly shutdown runs on all exits (normal, op failure, or setup failure).
     */
    if (redis_pool) {
        (void)bbt_co_await redis_pool->Shutdown(TimeAfter(2000ms));
        redis_pool.reset();
    }
    if (rpc_cli) {
        (void)bbt_co_await rpc_cli->Shutdown(TimeAfter(2000ms));
        rpc_cli.reset();
    }
    if (rpc_srv) {
        (void)bbt_co_await rpc_srv->Shutdown(TimeAfter(2000ms));
        rpc_srv.reset();
    }
    if (rpc_owner) {
        (void)bbt_co_await rpc_owner->Shutdown(TimeAfter(2000ms));
        rpc_owner.reset();
    }
    if (http_cli) {
        (void)bbt_co_await http_cli->Shutdown(TimeAfter(2000ms));
        http_cli.reset();
    }
    if (http_srv) {
        (void)bbt_co_await http_srv->Shutdown(TimeAfter(2000ms));
        http_srv.reset();
    }
    web_host.Close();
    rpc_host.Close();
    redis_peer.Stop();

    if (exit_code == 0 && stopped) {
        if (web_host.engine->CountConnections() != 0 || rpc_host.engine->CountConnections() != 0) {
            std::cout << "STATEFUL_FAILURE teardown.connection_residue\n" << std::flush;
            exit_code = 1;
        }
    }
    return exit_code;
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    std::optional<std::uint64_t> seed;
    std::optional<std::string> replay;
    bool negative = false;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--seed" && i + 1 < argc) {
            seed = std::strtoull(argv[++i], nullptr, 10);
        } else if (arg == "--replay" && i + 1 < argc) {
            replay = argv[++i];
        } else if (arg == "--negative") {
            negative = true;
        } else {
            std::cerr << "usage: Qual_stateful_pools (--seed N [--negative] | --replay \"op1 op2 ...\")\n";
            return 2;
        }
    }
    if (seed.has_value() == replay.has_value()) {
        std::cerr << "need exactly one of --seed or --replay\n";
        return 2;
    }

    g_ops = seed.has_value() ? GenerateOps(*seed, negative) : SplitTrace(*replay);
    if (g_ops.empty()) {
        std::cerr << "empty operation sequence\n";
        return 2;
    }

    std::cout << "STATEFUL_TRACE";
    for (const auto& op : g_ops) {
        std::cout << ' ' << op;
    }
    std::cout << '\n' << std::flush;

    return bbt_net_test::RunTestProcessExit([]() -> int {
        std::signal(SIGPIPE, SIG_IGN);
        co::RuntimeOptions rt_opts;
        rt_opts.initial_workers = 4;
        rt_opts.default_stack = co::StackRequest{256 * 1024, true};
        auto end = co::RuntimeMain::Run(&StatefulWork, nullptr, rt_opts);
        const int rc = (end.terminal == co::RuntimeMain::Terminal::MainReturned) ? end.exit_code : 1;
        std::fflush(stdout);
        std::fflush(stderr);
        return rc;
    });
}
