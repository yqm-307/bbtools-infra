#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/common/ObjectLifecycleStats.hpp>
#include <bbt/infra/config/MemorySource.hpp>
#include <bbt/infra/config/Watch.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/rpc/Client.hpp>
#include <bbt/infra/rpc/Server.hpp>

#include "../net/ProcessRuntimeTestMain.hpp"

#include <malloc.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

namespace co = bbt::co;
using namespace bbt::infra;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

struct ProcSnapshot {
    std::size_t fds = 0;
    std::size_t threads = 0;
    std::size_t vm_rss_kib = 0;
    std::size_t uordblks_kib = 0;
};

ProcSnapshot SampleProc()
{
    ProcSnapshot s;
    using Iter = std::filesystem::directory_iterator;
    s.fds = static_cast<std::size_t>(std::distance(Iter("/proc/self/fd"), Iter{}));
    s.threads = static_cast<std::size_t>(std::distance(Iter("/proc/self/task"), Iter{}));
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
        if (line.rfind("VmRSS:", 0) == 0) {
            s.vm_rss_kib = std::strtoull(line.c_str() + 6, nullptr, 10);
            break;
        }
    }
    const auto mi = ::mallinfo2();
    s.uordblks_kib = mi.uordblks / 1024;
    return s;
}

net::Address Loopback(std::uint16_t port = 0)
{
    std::error_code ec;
    auto addr = net::Address::Ip("127.0.0.1", port, ec);
    if (ec) {
        std::terminate();
    }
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

void PrintSample(std::size_t gen, double elapsed_s, std::uint64_t ops_completed, const ProcSnapshot& snap)
{
    const auto eng = net::Engine::LifecycleStats();
    const auto rcli = rpc::CoRpcClient::LifecycleStats();
    const auto rsrv = rpc::CoRpcServer::LifecycleStats();
    std::printf(
        "SOAK_SAMPLE {\"gen\":%zu,\"elapsed_s\":%.3f,\"ops\":%llu,"
        "\"fds\":%zu,\"threads\":%zu,\"vm_rss_kib\":%zu,\"uordblks_kib\":%zu,"
        "\"engine_alive\":%llu,\"rpc_cli_alive\":%llu,\"rpc_srv_alive\":%llu}\n",
        gen,
        elapsed_s,
        static_cast<unsigned long long>(ops_completed),
        snap.fds,
        snap.threads,
        snap.vm_rss_kib,
        snap.uordblks_kib,
        static_cast<unsigned long long>(eng.alive),
        static_cast<unsigned long long>(rcli.alive),
        static_cast<unsigned long long>(rsrv.alive));
    std::fflush(stdout);
}

static std::size_t g_min_generations = 6;
static double g_target_seconds = 10.0;
static bool g_neg_fd_leak = false;
static bool g_neg_heap_leak = false;
static std::vector<int> g_leaked_fds;
static std::vector<char*> g_leaked_blocks;

int SoakWork()
{
    (void)bbt_co_await bbtco_sleep(5);
    const auto start = Clock::now();
    std::uint64_t total_ops = 0;

    PrintSample(0, 0.0, 0, SampleProc());

    std::size_t gen = 0;
    while (gen < g_min_generations || std::chrono::duration<double>(Clock::now() - start).count() < g_target_seconds) {
        ++gen;

        auto engine = net::Engine::Create(nullptr);
        auto source = std::make_shared<net::TcpClient>(engine);
        auto acceptor = std::make_shared<net::TcpServer>(engine);
        if (acceptor->EnableAcceptHandoff(16)) {
            return 1;
        }
        net::EngineConfig cfg;
        cfg.runtime_progress = net::RuntimeProgress::Independent;
        cfg.options.num_event_loop = 1;
        cfg.listen_addresses = {Loopback()};
        std::error_code run_err;
        std::atomic_bool runner_done{false};
        std::thread runner([&]() {
            run_err = engine->Run(cfg);
            if (engine->Phase() == net::EnginePhase::Closing) {
                (void)engine->FinalizeNative();
            }
            runner_done.store(true, std::memory_order_release);
        });
        auto stop_runner = [&]() {
            (void)engine->Close();
            while (!runner_done.load(std::memory_order_acquire)) {
                (void)bbt_co_await bbtco_sleep(1);
            }
            if (runner.joinable()) {
                runner.join();
            }
        };
        while (engine->Phase() != net::EnginePhase::Running) {
            if (engine->Phase() == net::EnginePhase::Stopped || runner_done.load(std::memory_order_acquire)) {
                stop_runner();
                return 1;
            }
            (void)bbt_co_await bbtco_sleep(1);
        }
        std::vector<net::Address> addrs;
        if (engine->LocalAddresses(addrs) || addrs.empty()) {
            stop_runner();
            return 1;
        }
        const auto port = addrs[0].Port();

        {
            auto srv_res = http::Server::Create(
                acceptor, [](IncomingCallContext, http::IncomingRequest req) -> result<http::Response> {
                    return result<http::Response>::ok(http::Response{200, {}, req.body});
                });
            if (!srv_res || !srv_res.value()->Start()) {
                stop_runner();
                return 1;
            }
            auto srv = std::move(srv_res.value());
            http::ClientOptions copts;
            copts.base_url = "http://127.0.0.1:" + std::to_string(port);
            copts.SetTimeout(1500ms);
            auto cli_res = http::Client::Create(source, copts);
            if (!cli_res) {
                (void)bbt_co_await srv->Shutdown(TimeAfter());
                stop_runner();
                return 1;
            }
            auto cli = std::move(cli_res.value());
            for (int i = 0; i < 8; ++i) {
                auto res = bbt_co_await cli->Post(
                    "/echo", http::RequestBody{"soak-payload-" + std::to_string(i), "text/plain"}, {}, CallAfter());
                if (!res || res.value().status_code != 200) {
                    (void)bbt_co_await cli->Shutdown(TimeAfter());
                    (void)bbt_co_await srv->Shutdown(TimeAfter());
                    stop_runner();
                    return 1;
                }
                ++total_ops;
            }
            (void)bbt_co_await cli->Shutdown(TimeAfter());
            (void)bbt_co_await srv->Shutdown(TimeAfter());
        }

        {
            auto mem = std::make_shared<config::MemorySource>("soak", "k");
            std::atomic_int seen{0};
            config::WatchOptions wopts;
            wopts.poll_interval = 10ms;
            auto w_res = config::Watcher::Create(mem, [&](const config::WatchEvent&) { seen.fetch_add(1); }, wopts);
            if (!w_res) {
                stop_runner();
                return 1;
            }
            auto w = std::move(w_res.value());
            mem->Set(config::Value::FromMap({{"gen", std::to_string(gen)}}));
            const auto watch_deadline = Clock::now() + 500ms;
            while (seen.load(std::memory_order_acquire) < 1 && Clock::now() < watch_deadline) {
                (void)bbt_co_await bbtco_sleep(5);
            }
            const int callbacks_seen = seen.load(std::memory_order_acquire);
            (void)bbt_co_await w->Shutdown(TimeAfter());
            if (callbacks_seen < 1) {
                std::fprintf(stderr, "SOAK_FAIL watcher callback not observed in gen %zu\n", gen);
                stop_runner();
                return 1;
            }
            ++total_ops;
        }

        stop_runner();
        acceptor.reset();
        source.reset();
        engine.reset();

        if (g_neg_fd_leak) {
            int p[2]{-1, -1};
            if (::pipe(p) == 0) {
                g_leaked_fds.push_back(p[0]);
                ::close(p[1]);
            }
        }
        if (g_neg_heap_leak) {
            auto* blk = new char[1024 * 1024];
            std::memset(blk, static_cast<int>(gen & 0xff), 1024 * 1024);
            g_leaked_blocks.push_back(blk);
        }

        (void)bbt_co_await bbtco_sleep(10);
        const double elapsed = std::chrono::duration<double>(Clock::now() - start).count();
        PrintSample(gen, elapsed, total_ops, SampleProc());
    }

    std::printf("SOAK_DONE generations=%zu ops=%llu\n", gen, static_cast<unsigned long long>(total_ops));
    return 0;
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--generations" && i + 1 < argc) {
            g_min_generations = std::strtoull(argv[++i], nullptr, 10);
        } else if (arg == "--seconds" && i + 1 < argc) {
            g_target_seconds = std::strtod(argv[++i], nullptr);
        } else if (arg == "--negative-fd-leak") {
            g_neg_fd_leak = true;
        } else if (arg == "--negative-heap-leak") {
            g_neg_heap_leak = true;
        } else {
            std::cerr << "usage: Qual_runtime_leak_soak [--generations N] [--seconds S] "
                         "[--negative-fd-leak] [--negative-heap-leak]\n";
            return 2;
        }
    }

    return bbt_net_test::RunTestProcessExit([]() -> int {
        std::signal(SIGPIPE, SIG_IGN);
        co::RuntimeOptions rt_opts;
        rt_opts.initial_workers = 2;
        rt_opts.default_stack = co::StackRequest{256 * 1024, true};
        auto end = co::RuntimeMain::Run(&SoakWork, nullptr, rt_opts);
        const int rc = (end.terminal == co::RuntimeMain::Terminal::MainReturned) ? end.exit_code : 1;
        std::fflush(stdout);
        std::fflush(stderr);
        return rc;
    });
}
