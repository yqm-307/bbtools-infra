#include "Ecommerce.hpp"
#include "Neutral.hpp"
#include "../net/ProcessRuntimeTestMain.hpp"
#include <charconv>
#include <csignal>
#include <future>
#include <optional>

static Args args;

/**
 * 宿主只保有网络引擎；场景及其协议对象在 Work 退栈前释放。
 */
static std::optional<EngineHost> web, rpc_host, tcp, tls;
static std::pair<std::size_t, std::size_t> baseline;

static int StartHosts()
{

    /* 先预热运行时 timer/poller，再记录不含网络宿主的资源基线。 */
    auto warmed = std::make_shared<std::promise<void>>();
    auto ready = warmed->get_future();
    bbtco [warmed]() {
        bbt_co_await Pause(1ms);
        warmed->set_value();
    };
    Check(ready.wait_for(3s) == std::future_status::ready, "runtime_warmup");
    baseline = Resources();
    web.emplace().Start();
    rpc_host.emplace().Start();
    if (args.mode == "neutral") {
        tcp.emplace().Start(4096);
        tls.emplace().Start();
    }
    return 0;
}

template <class Scenario> static bbt_co_async int RunScenario(Scenario& scenario)
{
    try {
        scenario.Setup();
    } catch (const std::exception& e) {
        std::cerr << "SETUP_FAIL " << e.what() << '\n';
        return 1;
    }

    int rc = 1;
    try {
        rc = bbt_co_await scenario.Run();
    } catch (const std::exception& e) {
        std::cerr << "FAIL " << e.what() << '\n';
    }
    try {
        bbt_co_await scenario.Shutdown();
    } catch (const std::exception& e) {
        std::cerr << "SHUTDOWN_FAIL " << e.what() << '\n';
        return 1;
    }
    return rc;
}

static int Work()
{
    if (args.mode == "ecommerce") {
        Ecommerce scenario(args, *web, *rpc_host);
        return bbt_co_await RunScenario(scenario);
    }
    Neutral scenario(args, *web, *rpc_host, *tcp, *tls);
    return bbt_co_await RunScenario(scenario);
}

static void ReleaseHosts(bool verify)
{
    for (auto* host : {&web, &rpc_host, &tcp, &tls}) {
        if (*host && verify)
            (*host)->VerifyClosed();
        host->reset();
    }
}

template <class T> static T Number(std::string_view text)
{
    T value{};
    const auto converted = std::from_chars(text.data(), text.data() + text.size(), value);
    Check(converted.ec == std::errc{} && converted.ptr == text.data() + text.size(), "invalid_number");
    return value;
}

static int RunApp(int argc, char** argv)
{
    try {
        Check(argc == 8, "missing_fixture_arguments_use_run.py");
        args = {
            argv[1],
            Number<unsigned>(argv[2]),
            Number<std::uint64_t>(argv[3]),
            Number<unsigned>(argv[4]),
            Number<unsigned>(argv[5]),
            argv[6],
            std::string_view(argv[7]) == "negative"};
        Check(
            (args.mode == "ecommerce" || args.mode == "neutral") && args.seconds > 0 && args.seconds <= 300
                && (args.negative || std::string_view(argv[7]) == "normal"),
            "invalid_mode_or_duration");
        Check(
            args.redis_port > 0 && args.redis_port <= 65535 && args.mongo_port > 0 && args.mongo_port <= 65535,
            "missing_fixture_ports");
        std::cout << "APP pid=" << getpid() << " mode=" << args.mode << " seed=" << args.seed << std::endl;
        std::signal(SIGPIPE, SIG_IGN);
        co::RuntimeOptions options;
        options.initial_workers = args.mode == "ecommerce" ? 4 : 8;
        options.default_stack = co::StackRequest{256 * 1024, true};
        auto end = co::RuntimeMain::Run(Work, StartHosts, options);
        if (end.terminal != co::RuntimeMain::Terminal::MainReturned) {
            std::cerr << "RUNTIME_FAIL terminal=" << static_cast<int>(end.terminal) << '\n';
            ReleaseHosts(false);
            return 1;
        }
        if (end.exit_code != 0 && end.exit_code != 17) {
            ReleaseHosts(false);
            return end.exit_code;
        }
        ReleaseHosts(true);
        auto [fd, threads] = Resources();
        std::cout << "RESOURCES fd=" << fd << " baseline_fd=" << baseline.first << " threads=" << threads
                  << " baseline_threads=" << baseline.second << '\n';
        Check(std::make_pair(fd, threads) == baseline, "resource_baseline");
        if (end.exit_code == 0 || end.exit_code == 17)
            std::cout << "APP_CLEAN\n";
        if (end.exit_code == 0)
            std::cout << "APP_PASS\n";
        return end.exit_code;
    } catch (const std::exception& e) {
        std::cerr << "FAIL " << e.what() << '\n';
        ReleaseHosts(false);
        return 1;
    }
}

int main(int argc, char** argv)
{
    return bbt_net_test::RunTestProcessExit([&] { return RunApp(argc, argv); });
}
