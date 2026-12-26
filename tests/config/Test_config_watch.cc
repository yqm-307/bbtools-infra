#define BOOST_TEST_DYN_LINK
#define BOOST_TEST_MAIN
#define BOOST_TEST_NO_MAIN
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <functional>
#include <future>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/config/FileSource.hpp>
#include <bbt/infra/config/MemorySource.hpp>
#include <bbt/infra/config/Watch.hpp>

#include "tests/net/ProcessRuntimeTestMain.hpp"

using namespace bbt::infra::config;
using bbt::infra::ErrorCode;
using bbt::infra::result;

namespace {

using Scheduler = bbt::co::detail::Scheduler;
using bbt::co::SCHE_START_OPT_SCHE_THREAD;

/**
 * 进程寿命运行时：本可执行文件只在首次需要时 Start 一次；没有 Stop/
 * 重启（Start 一次性，重复 Start 抛 std::logic_error）。旧用例在每个 case
 * 里 Start→Stop 的写法在进程寿命契约下不可用，统一经本函数取运行时。
 * 资源收口由各对象自己的 Close() 承担，不再依赖运行时代际。
 */
bool EnsureRuntime()
{
    auto& sched = Scheduler::GetInstance();
    if (!sched->IsInitialized()) {

        /**
         * 为 sanitizer 插桩后的测试与轮询协程留足栈空间。
         */
        g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
        sched->Start(SCHE_START_OPT_SCHE_THREAD);
    }
    return sched->IsInitialized();
}

std::string AssertionMessage(const char* expression, int line)
{
    return std::string(__FILE__) + ':' + std::to_string(line) + ": " + expression;
}

class CoRequirementFailed : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

void Require(bool passed, const char* expression, int line)
{
    if (!passed)
        throw CoRequirementFailed(AssertionMessage(expression, line));
}

struct CoTestResult {
    void Check(bool passed, const char* expression, int line, const std::string& detail = {})
    {
        if (!passed)
            failures.push_back(AssertionMessage(expression, line) + (detail.empty() ? "" : ": " + detail));
    }

    std::vector<std::string> failures;
    std::string message;
    std::exception_ptr error;
};

#define CO_REQUIRE(...) Require(static_cast<bool>((__VA_ARGS__)), #__VA_ARGS__, __LINE__)
#define CO_CHECK(...) checks.Check(static_cast<bool>((__VA_ARGS__)), #__VA_ARGS__, __LINE__)

template <class F> void OnCo(F run)
{
    BOOST_REQUIRE(EnsureRuntime());
    auto done = std::make_shared<std::promise<CoTestResult>>();
    auto future = done->get_future();
    bool registered = false;
    bbtco_noexcept(&registered) [done, run = std::move(run)]() {
        CoTestResult checks;
        try {
            run(checks);
        } catch (...) {
            checks.error = std::current_exception();
        }
        done->set_value(std::move(checks));
    };
    BOOST_REQUIRE(registered);
    if (future.wait_for(std::chrono::seconds{20}) != std::future_status::ready)
        std::terminate();

    /* Boost.Test 的日志状态只在原生主线程访问。 */
    const auto checks = future.get();
    if (!checks.message.empty())
        BOOST_TEST_MESSAGE(checks.message);
    for (const auto& failure : checks.failures)
        BOOST_ERROR(failure);
    if (checks.error) {
        try {
            std::rethrow_exception(checks.error);
        } catch (const CoRequirementFailed& error) {
            BOOST_FAIL(error.what());
        }
    }
}

Value Map(std::initializer_list<std::pair<std::string, std::string>> kv)
{
    Value::Map m;
    for (const auto& p : kv)
        m.emplace(p.first, p.second);
    return Value::FromMap(std::move(m));
}

class EventLog {
public:
    void Add(WatchEvent e)
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        m_events.push_back(std::move(e));
    }

    std::size_t Size()
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        return m_events.size();
    }

    WatchEvent At(std::size_t i)
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        return m_events.at(i);
    }

private:
    std::mutex m_mtx;
    std::vector<WatchEvent> m_events;
};

bool WaitUntil(const std::function<bool()>& cond, int timeout_ms)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (cond())
            return true;
        bbtco_sleep(5);
    }
    return cond();
}

std::string MakeTempPath(const char* name)
{
    const char* t = std::getenv("TMPDIR");
    std::string dir = (t && *t) ? t : ".";
    std::string tmpl = dir + "/" + name + "_XXXXXX";
    std::vector<char> buf(tmpl.begin(), tmpl.end());
    buf.push_back('\0');
    const int fd = ::mkstemp(buf.data());
    CO_REQUIRE(fd >= 0);
    ::close(fd);
    return std::string(buf.data());
}

void WriteFile(const std::string& path, const std::string& content)
{
    std::ofstream f(path, std::ios::trunc);
    f << content;
    CO_REQUIRE(f.good());
}

std::string MakeTempFile(const char* name, const std::string& content)
{
    const std::string path = MakeTempPath(name);
    WriteFile(path, content);
    return path;
}

/**
 * 「关闭与正在读取/待投递通知交错」的确定性测试源：Read() 在本次拍内
 * 执行测试指定的关闭（不阻塞线程、不 sleep），命中次序由原子计数握手
 * 指定。关闭在轮询协程内联调用 Close(Close) —— 契约规定回调/源内可
 * 调用 Close(Close)，封口后本拍已读出的结果被丢弃、循环在下一拍退出。
 */
class GateSource : public ISource {
public:
    std::atomic<int> reads{0};

    /* 非 owning：Watcher 生命周期由测试持有。 */
    std::atomic<Watcher*> closer{nullptr};

    /* 命中该读次序时于同一拍内关闭。 */
    std::atomic<int> close_on_read{0};
    std::atomic<bool> close_requested_from_tick{false};
    Snapshot current;

    GateSource()
    {
        current.ns = "app";
        current.key = "server";
        current.source = "test:gate";
        current.version = 1;
        current.revision = "rev-1";
        current.value = Map({{"a", "1"}});
    }

    result<Snapshot> Read() override
    {
        const int n = ++reads;
        if (close_on_read.load(std::memory_order_acquire) == n) {

            /**
             * 本拍读到的是新版本（其余拍在本窗口内仍返回旧版本，不产生事件），
             * 随后在同一拍内 Close(Close)：该更新事件必须被丢弃。
             */
            current.version = 2;
            current.revision = "rev-2";
            current.value = Map({{"a", "2"}});
            if (auto* w = closer.load(std::memory_order_acquire)) {
                close_requested_from_tick.store(true, std::memory_order_release);
                (void)w->Close();
            }
        }
        return result<Snapshot>::ok(current);
    }

    std::string SourceId() const noexcept override { return "test:gate"; }
};

class BlockableSource : public ISource {
public:
    std::atomic<int> reads{0};

    /* true：Read 自旋，直到测试放行。 */
    std::atomic<bool> gate{false};
    Snapshot current;

    BlockableSource()
    {
        current.ns = "app";
        current.key = "server";
        current.source = "test:blockable";
        current.version = 1;
        current.revision = "rev-1";
        current.value = Map({{"a", "1"}});
    }

    result<Snapshot> Read() override
    {
        ++reads;
        while (gate.load(std::memory_order_acquire))
            bbtco_sleep(1);
        return result<Snapshot>::ok(current);
    }

    std::string SourceId() const noexcept override { return "test:blockable"; }
};

/**
 * 带析构标记的测试源：验证收口之后耐久资源（源）随句柄释放而析构，
 * 不依赖被销毁协程的栈展开。
 */
class TrackedSource : public ISource {
public:
    std::shared_ptr<std::atomic_bool> destroyed;
    Snapshot current;

    explicit TrackedSource(std::shared_ptr<std::atomic_bool> d) :
        destroyed(std::move(d))
    {
        current.ns = "app";
        current.key = "server";
        current.source = "test:tracked";
        current.value = Map({{"a", "1"}});
    }

    ~TrackedSource() override
    {
        if (destroyed)
            destroyed->store(true);
    }

    result<Snapshot> Read() override { return result<Snapshot>::ok(current); }

    std::string SourceId() const noexcept override { return "test:tracked"; }
};

// clang-format off
}
// clang-format on

BOOST_AUTO_TEST_CASE(watch_create_outside_coroutine_does_not_poll)
{
    auto source = std::make_shared<GateSource>();
    auto rejected = Watcher::Create(source, [](const WatchEvent&) {});
    BOOST_REQUIRE(!rejected);
    BOOST_CHECK(rejected.error().code == ErrorCode::InvalidContext);
    BOOST_CHECK_EQUAL(source->reads.load(), 0);
}

BOOST_AUTO_TEST_CASE(watch_initial_dedup_update_memory)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"server.port", "8080"}}));

    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    /**
     * 初始快照
     */
    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));
    auto e0 = log->At(0);
    CO_CHECK(e0.kind == WatchEventKind::Initial);
    CO_CHECK(e0.snapshot.version == 1u);

    /**
     * 重复版本去重：多拍轮询后仍只有 Initial
     */
    bbtco_sleep(60);
    CO_CHECK(log->Size() == 1u);

    /**
     * 版本更新
     */
    source->Set(Map({{"server.port", "9090"}}));
    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 2; }, 2000));
    auto e1 = log->At(1);
    CO_CHECK(e1.kind == WatchEventKind::Updated);
    CO_CHECK(e1.snapshot.version == 2u);
    auto port = e1.snapshot.value.GetInt64("server.port");
    CO_REQUIRE(port);
    CO_CHECK(port.value() == 9090);

    (void)watcher->Close();
    CO_CHECK(watcher->IsClosed());
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    CO_REQUIRE(stopped);
    const auto stats = watcher->Stats();
    CO_CHECK(stats.closed);
    CO_CHECK(!stats.callback_inflight);
    CO_CHECK(stats.polls_total >= 2U);
    CO_CHECK(stats.deliveries_total == 2U);
    CO_CHECK(stats.initial_delivered == 1U);
    CO_CHECK(stats.updates_delivered == 1U);
    });
}

BOOST_AUTO_TEST_CASE(watch_no_callback_after_close)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));

    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));

    (void)watcher->Close();
    CO_CHECK(watcher->IsClosed());
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    CO_REQUIRE(stopped);

    /**
     * 关闭后更新源 → 晚到变更不得再回调消费者；轮询协程已退出。
     */
    source->Set(Map({{"a", "2"}}));
    bbtco_sleep(60);
    CO_CHECK(log->Size() == 1u);
    CO_CHECK(watcher->IsClosed());
    });
}

/**
 * 关闭落在「本次拍 Read 已完成、事件尚未投递」之间：该事件必须被丢弃，
 * 关闭后不再调用消费者；循环退出后源不再被读取（有界窗口内的负向检查）。
 */
BOOST_AUTO_TEST_CASE(watch_close_during_inflight_read_drops_pending_event)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<GateSource>();
    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(5);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));
    CO_CHECK(log->At(0).kind == WatchEventKind::Initial);

    /**
     * 武装：下一拍在 Read 内（投递之前）Close(Close)。
     */
    source->closer.store(watcher.get(), std::memory_order_release);
    source->close_on_read.store(source->reads.load() + 1, std::memory_order_release);

    CO_REQUIRE(WaitUntil([&] { return watcher->IsClosed(); }, 3000));
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    CO_REQUIRE(stopped);

    /**
     * 交错确实发生在 tick 内（读→投递之间的窗口）
     */
    CO_CHECK(source->close_requested_from_tick.load());

    /**
     * 待投递的更新事件被丢弃：消费者只收到 Initial
     */
    CO_CHECK(log->Size() == 1u);

    /**
     * 循环协程已退出：有界窗口内源不再被读取
     */
    const int reads_after_close = source->reads.load();
    const bool ticked_again = WaitUntil([&] { return source->reads.load() > reads_after_close; }, 100);
    CO_CHECK(!ticked_again);
    CO_CHECK(log->Size() == 1u);
    });
}

BOOST_AUTO_TEST_CASE(watch_failure_recovery_file)
{
    OnCo([](CoTestResult& checks) {
    const std::string path = MakeTempFile("cfg_watch", "version = 1\nserver.port = 8080\n");
    auto fsrc = FileSource::Create(path, "app", "server");
    CO_REQUIRE(fsrc);
    auto source = std::static_pointer_cast<ISource>(fsrc.value());

    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    /**
     * 初始
     */
    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));
    CO_CHECK(log->At(0).kind == WatchEventKind::Initial);

    /**
     * 删除文件 → Failed（NotFound），不发布伪成功快照
     */
    ::unlink(path.c_str());
    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 2; }, 2000));
    auto e_fail = log->At(1);
    CO_CHECK(e_fail.kind == WatchEventKind::Failed);
    CO_CHECK(static_cast<int>(e_fail.error.code) == static_cast<int>(ErrorCode::NotFound));

    /**
     * 失败去重：持续失败不重复通知
     */
    bbtco_sleep(60);
    CO_CHECK(log->Size() == 2u);

    /**
     * 恢复 → Recovered
     */
    WriteFile(path, "version = 2\nserver.port = 9090\n");
    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 3; }, 2000));
    auto e_rec = log->At(2);
    CO_CHECK(e_rec.kind == WatchEventKind::Recovered);
    CO_CHECK(e_rec.snapshot.version == 2u);

    /**
     * 格式错误 → Failed（ProtocolError），不发布伪成功
     */
    WriteFile(path, "version = abc\n");
    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 4; }, 2000));
    auto e_mal = log->At(3);
    CO_CHECK(e_mal.kind == WatchEventKind::Failed);
    CO_CHECK(static_cast<int>(e_mal.error.code) == static_cast<int>(ErrorCode::ProtocolError));

    (void)watcher->Close();
    CO_CHECK(watcher->IsClosed());
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    CO_REQUIRE(stopped);
    const auto stats = watcher->Stats();
    CO_CHECK(stats.closed);
    CO_CHECK(!stats.callback_inflight);
    CO_CHECK(stats.polls_total >= 4U);
    CO_CHECK(stats.poll_failures_total >= 2U);
    CO_CHECK(stats.deliveries_total == 4U);
    CO_CHECK(stats.initial_delivered == 1U);
    CO_CHECK(stats.failures_delivered == 2U);
    CO_CHECK(stats.recoveries_delivered == 1U);
    ::unlink(path.c_str());
    });
}

BOOST_AUTO_TEST_CASE(watch_close_stops_loop_and_releases_source)
{
    OnCo([](CoTestResult& checks) {
    auto destroyed = std::make_shared<std::atomic_bool>(false);
    auto source = std::make_shared<TrackedSource>(destroyed);
    auto log = std::make_shared<EventLog>();
    WatchOptions opt;

    /**
     * 较大间隔：初始投递立即发生，随后循环确定性地挂起在睡眠里。
     */
    opt.poll_interval = std::chrono::milliseconds(200);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    /**
     * 测试侧句柄释放：源只由 Watcher 持有，便于观察析构
     */
    source.reset();

    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));

    /**
     * 初始投递后循环已进入 200ms 挂起；再等 100ms，确保 Close 命中挂起点。
     */
    bbtco_sleep(100);

    /**
     * 收前：源仍由句柄持有
     */
    CO_CHECK(!destroyed->load());

    (void)watcher->Close();
    CO_CHECK(watcher->IsClosed());
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    CO_REQUIRE(stopped);

    /**
     * 关闭后源不再被读取（循环已退出，有界负向检查）。
     */
    const auto reads_after_close = log->Size();
    bbtco_sleep(50);
    CO_CHECK(log->Size() == reads_after_close);

    /**
     * 释放句柄 → 源的强引用（Impl 持有）随之释放，由调用方线程析构。
     */
    watcher.reset();
    CO_REQUIRE(WaitUntil([&] { return destroyed->load(); }, 1000));
    CO_CHECK(destroyed->load());

    /**
     * 收尾后运行时仍常驻（进程寿命）
     */
    CO_CHECK(EnsureRuntime());
    });
}

BOOST_AUTO_TEST_CASE(watch_close_release_requires_finite_deadline)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));
    auto wres = Watcher::Create(source, [](const WatchEvent&) {}, WatchOptions{});
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    auto early = bbt_co_await watcher->Shutdown(bbt::co::Deadline::max());
    CO_REQUIRE(!early);
    CO_CHECK(static_cast<int>(early.error().code) == static_cast<int>(ErrorCode::InvalidArgument));

    (void)watcher->Close();
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    CO_REQUIRE(stopped);
    });
}

BOOST_AUTO_TEST_CASE(watch_close_from_callback_then_shutdown)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));

    struct CallbackProbe {
        std::atomic<int> calls{0};
        std::atomic<Watcher*> watcher{nullptr};
        std::atomic<bool> create_returned{false};
        std::atomic<bool> close_from_callback_done{false};
        std::atomic<int> close_from_callback_code{0};
    };

    auto probe = std::make_shared<CallbackProbe>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(
        source,
        [probe](const WatchEvent&) {
            const int n = ++probe->calls;
            if (n == 1) {

                /**
                 * Create 可在首个回调投递前返回（首个 initial 事件可在注册后
                 * 立即被另一线程调度）：等待测试发布 Watcher*，不读未发布值
                 * （发布门在回调侧等 owner 线性化点，产品面不改契约）。
                 */
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (!probe->create_returned.load(std::memory_order_acquire)
                       && std::chrono::steady_clock::now() < deadline) {
                    std::this_thread::yield();
                }
                auto* w = probe->watcher.load(std::memory_order_acquire);
                if (w == nullptr) {

                    /**
                     * 发布门超时：记失败码离开（不触发空指针解引用）。
                     */
                    probe->close_from_callback_code.store(-1, std::memory_order_release);
                    probe->close_from_callback_done.store(true, std::memory_order_release);
                    return;
                }

                /* 回调内 Shutdown 会等待自身，必须立即返回 InvalidContext。 */
                auto r = bbt_co_await w->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(1));
                probe->close_from_callback_code.store(
                    r ? 0 : static_cast<int>(r.error().code), std::memory_order_release);
                probe->close_from_callback_done.store(true, std::memory_order_release);

                /**
                 * 回调内自关闭：只逻辑封口，循环在回调返回后的下一拍退出。
                 */
                (void)w->Close();
            }
        },
        opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();
    probe->watcher.store(watcher.get(), std::memory_order_release);
    probe->create_returned.store(true, std::memory_order_release);

    CO_REQUIRE(WaitUntil([&] { return probe->close_from_callback_done.load(); }, 3000));
    CO_CHECK(probe->close_from_callback_code.load() == static_cast<int>(ErrorCode::InvalidContext));

    /**
     * 逻辑封口立即为真
     */
    CO_CHECK(watcher->IsClosed());

    /**
     * 外部等协程真退出：返回即循环已停，此后源不再被读、回调不再发生。
     */
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    CO_REQUIRE(stopped);
    bbtco_sleep(60);
    CO_CHECK(probe->calls.load() == 1);
    });
}

BOOST_AUTO_TEST_CASE(watch_shutdown_does_not_wait_for_source_read)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<BlockableSource>();
    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    CO_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));

    /**
     * 关门让下一拍 Read 卡在协程内，再封口：协程在 PollTick 里无法退出。
     */
    source->gate.store(true, std::memory_order_release);

    /**
     * 已进入下一拍 Read
     */
    CO_REQUIRE(WaitUntil([&] { return source->reads.load() >= 2; }, 2000));
    (void)watcher->Close();

    /**
     * 逻辑封口；协程仍卡在 Read 里
     */
    CO_CHECK(watcher->IsClosed());

    auto timed_out = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::milliseconds(150));
    CO_REQUIRE(timed_out);

    source->gate.store(false, std::memory_order_release);
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    CO_REQUIRE(stopped);

    const int reads_at_stop = source->reads.load();
    bbtco_sleep(50);
    CO_CHECK(source->reads.load() == reads_at_stop);
    });
}

/**
 * 复现探针（非回归用例）：Watcher::Create 注册轮询协程后、返回前，
 * 运行时可在另一线程调度首个 initial 回调。若回调首次执行时测试尚未
 * 发布 Watcher*（probe->watcher 仍为 nullptr），则
 * watch_close_from_callback_then_shutdown 在回调内读 `w` 就是
 * 空指针解引用。本探针不改写既有测试：循环 N 次，记录首次回调
 * (a) 是否运行在 Create 返回前（create_returned==false），
 * (b) 是否看到 probe->watcher 仍为 nullptr。
 */
BOOST_AUTO_TEST_CASE(probe_initial_callback_before_watcher_published)
{
    OnCo([](CoTestResult& checks) {
    constexpr int kIterations = 400;
    int saw_callback_before_return = 0;
    int saw_null_watcher = 0;
    int first_call_seen = 0;

    for (int i = 0; i < kIterations; ++i) {
        struct Probe {
            std::atomic<int> calls{0};
            std::atomic<Watcher*> watcher{nullptr};
            std::atomic<bool> create_returned{false};
            std::atomic<bool> first_call_before_return{false};
            std::atomic<bool> first_call_saw_null{false};
        };

        auto probe = std::make_shared<Probe>();

        auto source = std::make_shared<MemorySource>("app", "server");
        source->Set(Map({{"a", "1"}}));
        WatchOptions opt;
        opt.poll_interval = std::chrono::milliseconds(50);

        auto wres = Watcher::Create(
            source,
            [probe](const WatchEvent&) {
                const int n = ++probe->calls;
                if (n == 1) {
                    if (!probe->create_returned.load(std::memory_order_acquire))
                        probe->first_call_before_return.store(true, std::memory_order_release);

                    /**
                     * 修复后：回调侧按发布门等待 watcher 指针（同
                     * watch_close_from_callback_then_shutdown），
                     * 故首调读到的必非 nullptr——该位仍是产品可见事实。
                     */
                    if (probe->create_returned.load(std::memory_order_acquire)
                        && probe->watcher.load(std::memory_order_acquire) == nullptr)
                        probe->first_call_saw_null.store(true, std::memory_order_release);
                }
            },
            opt);
        CO_REQUIRE(wres);
        auto watcher = std::move(wres).value();
        probe->watcher.store(watcher.get(), std::memory_order_release);
        probe->create_returned.store(true, std::memory_order_release);

        /**
         * 等首次回调发生（initial 投递是下一拍），再判定次序。
         */
        const bool called = WaitUntil([&] { return probe->calls.load() >= 1; }, 3000);
        if (called) {
            ++first_call_seen;
            if (probe->first_call_before_return.load())
                ++saw_callback_before_return;
            if (probe->first_call_saw_null.load())
                ++saw_null_watcher;
        }

        (void)watcher->Close();
        auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
        CO_REQUIRE(stopped);
    }

    std::ostringstream message;
    message << "iterations=" << kIterations << " first_call_seen=" << first_call_seen
            << " callback_before_create_return=" << saw_callback_before_return
            << " first_call_saw_null_watcher=" << saw_null_watcher;
    checks.message = message.str();

    /**
     * 修复后契约：首回调可见已发布的 Watcher*（或回调本身发生在 Create
     * 返回前——该位本身不违契约，仅记录交错形态）。
     */
    CO_CHECK(saw_null_watcher == 0);
    });
}

namespace {

long long CloseNowMs()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

/**
 * 在首个回调内挂起，确定性保留已获准但尚未返回的回调责任。
 */
class PausedCallback {
public:
    std::atomic_bool entered{false};
    std::atomic_int calls{0};
    std::atomic_long left_at{0};

    void operator()(const WatchEvent&)
    {
        calls.fetch_add(1);
        entered.store(true, std::memory_order_release);
        (void)m_release.Wait({std::chrono::steady_clock::now() + std::chrono::seconds{10}});
        left_at.store(CloseNowMs(), std::memory_order_release);
    }

    void Release() { m_release.Notify(); }

private:
    bbt::co::sync::CoSignal m_release;
};

// clang-format off
}
// clang-format on

/**
 * Shutdown 到期只报 TimedOut 并保留封口与在途回调，不自动升级；
 * 放行回调后再次 Shutdown 成功（幂等），首因固定。
 */
BOOST_AUTO_TEST_CASE(watch_shutdown_timeout_keeps_responsibility)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));

    auto cb = std::make_shared<PausedCallback>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [cb](const WatchEvent& e) { (*cb)(e); }, opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();
    CO_REQUIRE(WaitUntil([&] { return cb->entered.load(std::memory_order_acquire); }, 3000));

    const auto t0 = CloseNowMs();
    auto timed_out = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::milliseconds{250});
    const auto elapsed = CloseNowMs() - t0;
    CO_REQUIRE(!timed_out);
    CO_CHECK(timed_out.error().code == ErrorCode::TimedOut);
    CO_CHECK(elapsed >= 200);
    CO_CHECK(elapsed < 3000);

    /**
     * 封口已生效且首因可读；在途回调责任仍在（未汇合、未升级）。
     */
    CO_CHECK(watcher->IsClosed());
    auto reason = watcher->CloseReason();
    CO_REQUIRE(reason.has_value());
    CO_CHECK(static_cast<int>(reason->code) == static_cast<int>(ErrorCode::Closed));
    CO_CHECK(cb->left_at.load(std::memory_order_acquire) == 0);

    cb->Release();
    CO_REQUIRE(WaitUntil([&] { return cb->left_at.load(std::memory_order_acquire) != 0; }, 3000));

    /* 责任归零后同一对象 Shutdown 成功，且不覆盖首因。 */
    auto graceful = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{2});
    CO_REQUIRE(graceful);
    auto after = watcher->CloseReason();
    CO_REQUIRE(after.has_value());
    CO_CHECK(static_cast<int>(after->code) == static_cast<int>(reason->code));
    CO_CHECK(after->message == reason->message);

    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
    CO_REQUIRE(stopped);
    CO_CHECK(cb->calls.load() == 1);
    });
}

BOOST_AUTO_TEST_CASE(watch_shutdown_interrupted_by_close)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));
    auto cb = std::make_shared<PausedCallback>();
    auto created = Watcher::Create(source, [cb](const WatchEvent& e) { (*cb)(e); }, WatchOptions{});
    CO_REQUIRE(created);
    auto watcher = std::move(created).value();
    CO_REQUIRE(WaitUntil([&] { return cb->entered.load(); }, 3000));

    const auto first = bbt::infra::MakeError(ErrorCode::Cancelled, "first shutdown");
    std::optional<result<void>> stopped;
    std::atomic_bool done{false};
    bool registered = false;
    bbtco_noexcept(&registered) [&] {
        stopped.emplace(bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5}, first));
        done.store(true, std::memory_order_release);
    };
    CO_REQUIRE(registered);
    const bool draining = WaitUntil([&] { return watcher->IsClosed(); }, 2000);
    const auto closed = watcher->Close(bbt::infra::MakeError(ErrorCode::Closed, "later close"));
    const bool interrupted = WaitUntil([&] { return done.load(std::memory_order_acquire); }, 1500);
    const auto retry = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::milliseconds{100});
    const bool sealed_with_callback = watcher->IsClosed() && cb->left_at.load() == 0;
    cb->Release();
    if (!WaitUntil([&] { return done.load(std::memory_order_acquire); }, 5000))
        std::terminate();

    CO_CHECK(draining);
    CO_CHECK(closed);
    CO_CHECK(interrupted);
    CO_REQUIRE(!retry);
    CO_CHECK(retry.error().code == ErrorCode::TimedOut);
    CO_CHECK(sealed_with_callback);
    CO_REQUIRE(stopped && !*stopped);
    CO_CHECK(stopped->error().code == first.code);
    CO_CHECK(stopped->error().message == first.message);
    CO_CHECK(bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{2}));
    });
}

/**
 * Co 受管协程域：Shutdown 以 50ms 分片等待，不占住 Processer——等待期间同进程的
 * pulse 协程必须继续推进；回调返回后 Close 才返回。
 */
BOOST_AUTO_TEST_CASE(watch_close_options_co_graceful_does_not_block_workers)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));

    auto cb = std::make_shared<PausedCallback>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [cb](const WatchEvent& e) { (*cb)(e); }, opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();
    CO_REQUIRE(WaitUntil([&] { return cb->entered.load(std::memory_order_acquire); }, 3000));

    std::atomic_bool stop_pulse{false};
    std::atomic_bool pulse_done{false};
    std::atomic_int pulses{0};
    std::atomic_bool pulse_started{false};
    bool pulse_registered = false;
    bbtco_noexcept(&pulse_registered) [&]() {
        pulse_started.store(true, std::memory_order_release);
        while (!stop_pulse.load(std::memory_order_acquire)) {
            bbtco_sleep(5);
            pulses.fetch_add(1, std::memory_order_relaxed);
        }

        /**
         * 退出位：本协程按引用捕获测试栈局部，测试帧销毁前必须等它真正退出。
         */
        pulse_done.store(true, std::memory_order_release);
    };
    CO_REQUIRE(pulse_registered);
    CO_REQUIRE(WaitUntil([&] { return pulse_started.load(std::memory_order_acquire); }, 3000));

    std::optional<bbt::infra::result<void>> close_result;
    std::atomic_bool close_done{false};
    std::atomic<long long> close_returned_at{0};
    bool close_registered = false;
    bbtco_noexcept(&close_registered) [&]() {
        close_result.emplace(bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5}));
        close_returned_at.store(CloseNowMs(), std::memory_order_release);
        close_done.store(true, std::memory_order_release);
    };
    CO_REQUIRE(close_registered);

    /**
     * 等待期间：Close 未返回（在等回调），pulse 持续推进（worker 未被占住）。
     */
    const int pulses_before = pulses.load(std::memory_order_relaxed);
    bbtco_sleep(250);
    CO_CHECK(!close_done.load(std::memory_order_acquire));
    CO_CHECK(pulses.load(std::memory_order_relaxed) - pulses_before >= 20);

    cb->Release();
    CO_REQUIRE(WaitUntil([&] { return close_done.load(std::memory_order_acquire); }, 5000));
    stop_pulse.store(true, std::memory_order_release);

    /**
     * pulse 协程仍持有本栈局部（stop_pulse/pulses/pulse_done）的引用：
     * 用原子完成位等它退出后测试帧才可销毁。
     */
    CO_REQUIRE(WaitUntil([&] { return pulse_done.load(std::memory_order_acquire); }, 5000));
    CO_REQUIRE(close_result.has_value());
    CO_REQUIRE(*close_result);

    const auto left_at = cb->left_at.load(std::memory_order_acquire);
    CO_REQUIRE(left_at != 0);
    CO_CHECK(close_returned_at.load(std::memory_order_acquire) >= left_at);
    CO_CHECK(watcher->IsClosed());
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
    CO_REQUIRE(stopped);
    });
}

BOOST_AUTO_TEST_CASE(watch_poll_exception_publishes_reason)
{
    OnCo([](CoTestResult& checks) {
        using namespace std::chrono_literals;
        auto source = std::make_shared<MemorySource>("app", "server");
        source->Set(Map({{"a", "1"}}));
        auto created = Watcher::Create(
            source,
            [](const WatchEvent&) { throw std::runtime_error("test poll callback failure"); },
            WatchOptions{1h, true});
        CO_REQUIRE(created);
        auto watcher = std::move(created).value();
        CO_REQUIRE(WaitUntil([&] { return watcher->IsClosed(); }, 3000));
        const auto reason = watcher->CloseReason();
        CO_REQUIRE(reason);
        CO_CHECK(reason->code == ErrorCode::InternalError);
    });
}

BOOST_AUTO_TEST_CASE(watch_throwing_callback_releases_close_waiters)
{
    OnCo([](CoTestResult& checks) {
    using namespace std::chrono_literals;

    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));
    auto cb = std::make_shared<PausedCallback>();
    auto created = Watcher::Create(
        source,
        [cb](const WatchEvent& event) {
            (*cb)(event);
            throw std::runtime_error("test callback failure");
        },
        WatchOptions{1h, true});
    CO_REQUIRE(created);
    auto watcher = std::move(created).value();
    CO_REQUIRE(WaitUntil([&] { return cb->entered.load(); }, 3000));

    auto co_result = std::make_shared<std::atomic_int>(0);
    bool registered = false;
    bbtco_noexcept(&registered) [borrowed = watcher.get(), co_result]() {
        const auto closed = bbt_co_await borrowed->Shutdown(std::chrono::steady_clock::now() + 3s);
        co_result->store(closed ? 1 : -1);
    };
    const bool sealed = registered && WaitUntil([&] { return watcher->IsClosed(); }, 3000);
    CO_CHECK(co_result->load() == 0);
    cb->Release();
    CO_REQUIRE(sealed);

    auto options = std::chrono::steady_clock::now() + 3s;
    const auto released = bbt_co_await watcher->Shutdown(options);
    checks.Check(static_cast<bool>(released), "released", __LINE__, released ? "" : released.error().message);
    CO_REQUIRE(WaitUntil([&] { return co_result->load() != 0; }, 3000));
    CO_CHECK(co_result->load() == 1);
    CO_CHECK(cb->calls.load() == 1);
    });
}

/**
 * 自等待拒绝：回调内 Shutdown 等的是自己 → 副作用前 InvalidContext；Close
 * 在回调内合法（封口但不等待）。
 */
BOOST_AUTO_TEST_CASE(watch_close_options_self_wait_rejected)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));

    std::atomic<Watcher*> raw{nullptr};
    std::atomic_bool open_before{false};
    std::optional<bbt::infra::result<void>> graceful_in_cb;
    std::optional<bbt::infra::result<void>> immediate_in_cb;
    std::atomic_bool done{false};

    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(
        source,
        [&](const WatchEvent&) {
            auto* watcher = raw.load(std::memory_order_acquire);
            if (watcher == nullptr) {
                done.store(true, std::memory_order_release);
                return;
            }
            open_before.store(!watcher->IsClosed(), std::memory_order_release);
            graceful_in_cb.emplace(bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{1}));
            immediate_in_cb.emplace(watcher->Close());
            done.store(true, std::memory_order_release);
        },
        opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();
    raw.store(watcher.get(), std::memory_order_release);

    CO_REQUIRE(WaitUntil([&] { return done.load(std::memory_order_acquire); }, 3000));
    CO_CHECK(open_before.load(std::memory_order_acquire));
    CO_REQUIRE(graceful_in_cb.has_value());
    CO_REQUIRE(!*graceful_in_cb);
    CO_CHECK(graceful_in_cb->error().code == ErrorCode::InvalidContext);
    CO_REQUIRE(immediate_in_cb.has_value());
    CO_REQUIRE(*immediate_in_cb);

    CO_CHECK(watcher->IsClosed());
    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
    CO_REQUIRE(stopped);
    });
}

/**
 * 值校验：Shutdown 无期限 → InvalidArgument，随后合法的协程调用仍能封口。
 */
BOOST_AUTO_TEST_CASE(watch_close_options_rejects_unbounded_graceful)
{
    OnCo([](CoTestResult& checks) {
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [](const WatchEvent&) {}, opt);
    CO_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    auto r = bbt_co_await watcher->Shutdown(bbt::co::Deadline::max());
    CO_REQUIRE(!r);
    CO_CHECK(r.error().code == ErrorCode::InvalidArgument);

    CO_CHECK(!watcher->IsClosed());
    CO_CHECK(!watcher->CloseReason());

    std::optional<bbt::infra::result<void>> co_release;
    std::atomic_bool co_done{false};
    bool co_registered = false;

    bbtco_noexcept(&co_registered) [&]() {
        co_release.emplace(bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{2}));
        co_done.store(true, std::memory_order_release);
    };
    CO_REQUIRE(co_registered);
    CO_REQUIRE(WaitUntil([&] { return co_done.load(std::memory_order_acquire); }, 3000));
    CO_REQUIRE(co_release.has_value());
    CO_REQUIRE(*co_release);
    CO_CHECK(watcher->IsClosed());

    auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{1});
    CO_REQUIRE(stopped);
    });
}

#undef CO_CHECK
#undef CO_REQUIRE

BOOST_AUTO_TEST_CASE(watch_close_entries_reject_native_borrow_without_sealing)
{
    BOOST_REQUIRE(EnsureRuntime());
    auto source = std::make_shared<GateSource>();
    auto rejected = Watcher::Create(source, [](const WatchEvent&) {});
    BOOST_REQUIRE(!rejected);
    BOOST_CHECK(rejected.error().code == ErrorCode::InvalidContext);
    BOOST_CHECK_EQUAL(source->reads.load(), 0);

    auto published = std::make_shared<std::promise<Watcher*>>();
    auto borrowed = published->get_future();
    auto release = std::make_shared<bbt::co::sync::CoSignal>();
    auto completed = std::make_shared<std::promise<bool>>();
    auto finished = completed->get_future();
    bool registered = false;
    bbtco_noexcept(&registered) [published, release, completed, source]() {
        auto created = Watcher::Create(source, [](const WatchEvent&) {}, WatchOptions{std::chrono::seconds{1}, false});
        if (!created) {
            published->set_value(nullptr);
            completed->set_value(false);
            return;
        }
        auto watcher = std::move(created).value();
        published->set_value(watcher.get());
        if (bbt_co_await release->Wait({bbt::co::Deadline::max()}) != bbt::co::WaitStatus::Completed)
            std::terminate();
        const bool stayed_open = !watcher->IsClosed() && !watcher->CloseReason();
        const auto stopped = bbt_co_await watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{2});
        watcher.reset();
        completed->set_value(stayed_open && stopped);
    };
    BOOST_REQUIRE(registered);
    BOOST_REQUIRE(borrowed.wait_for(std::chrono::seconds{3}) == std::future_status::ready);
    auto* watcher = borrowed.get();
    BOOST_REQUIRE(watcher);

    /* 只为动态反例借用；原生线程不取得所有权，协程收到放行后才释放句柄。 */
    auto closed = watcher->Close();
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{1});
    release->Notify();
    BOOST_CHECK(!closed && closed.error().code == ErrorCode::InvalidContext);
    BOOST_CHECK(!stopped && stopped.error().code == ErrorCode::InvalidContext);
    BOOST_REQUIRE(finished.wait_for(std::chrono::seconds{8}) == std::future_status::ready);
    BOOST_CHECK(finished.get());
}

int main(int argc, char* argv[])
{
    return bbt_net_test::RunTestProcessExit(
        [&] { return boost::unit_test::unit_test_main(&init_unit_test_suite, argc, argv); });
}
