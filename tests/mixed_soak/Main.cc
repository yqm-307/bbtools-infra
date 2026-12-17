#include "Ecommerce.hpp"
#include "Neutral.hpp"
#include "../net/ProcessRuntimeTestMain.hpp"
#include <charconv>
#include <csignal>
#include <future>
#include <optional>

static Args args;
static std::optional<Ecommerce> ecommerce;
static std::optional<Neutral> neutral;
static std::pair<std::size_t, std::size_t> baseline;

static int Init()
{
    try {

        /* 采集适配器资源基线前，先触发协程运行时惰性初始化的 timer/poller。 */
        auto warm = std::make_shared<std::promise<void>>();
        auto ready = warm->get_future();
        bbtco [warm]() {
            bbt_co_await Pause(1ms);
            warm->set_value();
        };
        Check(ready.wait_for(2s) == std::future_status::ready, "runtime_warmup");

        baseline = Resources();
        if (args.mode == "ecommerce") {
            ecommerce.emplace(args);
            ecommerce->Setup();
        } else {
            neutral.emplace(args);
            neutral->Setup();
        }
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "SETUP_FAIL " << e.what() << '\n';
        return 1;
    }
}

static int Work()
{
    int rc = 1;
    try {
        rc = ecommerce ? bbt_co_await ecommerce->Run() : bbt_co_await neutral->Run();
    } catch (const std::exception& e) {
        std::cerr << "FAIL " << e.what() << '\n';
    }
    try {
        if (ecommerce)
            bbt_co_await ecommerce->Shutdown();
        else
            bbt_co_await neutral->Shutdown();
    } catch (const std::exception& e) {
        std::cerr << "SHUTDOWN_FAIL " << e.what() << '\n';
        return 1;
    }
    return rc;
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
        auto end = co::RuntimeMain::Run(Work, Init, options);
        if (end.terminal != co::RuntimeMain::Terminal::MainReturned) {
            std::cerr << "RUNTIME_FAIL terminal=" << static_cast<int>(end.terminal) << '\n';
            ecommerce.reset();
            neutral.reset();
            return 1;
        }
        if (ecommerce)
            ecommerce->Finish();
        else
            neutral->Finish();
        ecommerce.reset();
        neutral.reset();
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
        ecommerce.reset();
        neutral.reset();
        return 1;
    }
}

int main(int argc, char** argv)
{
    return bbt_net_test::RunTestProcessExit([&] { return RunApp(argc, argv); });
}
