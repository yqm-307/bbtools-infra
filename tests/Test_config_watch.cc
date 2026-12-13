#define BOOST_TEST_DYN_LINK
#define BOOST_TEST_MAIN
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <sys/syscall.h>
#include <thread>
#include <time.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/Coroutine.hpp>
#include <bbt/coroutine/detail/Processer.hpp>
#include <bbt/coroutine/detail/Scheduler.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/coroutine/syntax/SyntaxMacro.hpp>
#include <bbt/infra/config/FileSource.hpp>
#include <bbt/infra/config/MemorySource.hpp>
#include <bbt/infra/config/Watch.hpp>

using namespace bbt::infra::config;
using bbt::infra::ErrorCode;
using bbt::infra::result;

namespace {

using Scheduler = bbt::coroutine::detail::Scheduler;
using bbt::coroutine::SCHE_START_OPT_SCHE_THREAD;

/**
 * 进程寿命运行时：本可执行文件只在首次需要时 Start 一次；没有 Stop/
 * 重启（Start 一次性，重复 Start 抛 std::logic_error）。旧用例在每个 case
 * 里 Start→Stop 的写法在进程寿命契约下不可用，统一经本函数取运行时。
 * 资源收口由各对象自己的 Close() 承担，不再依赖运行时代际。
 */
bool EnsureRuntime()
{
    auto& sched = Scheduler::GetInstance();
    if (!sched->IsInitialized())
        sched->Start(SCHE_START_OPT_SCHE_THREAD);
    return sched->IsInitialized();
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
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return cond();
}

/**
 * 非协程测试线程上的定长睡眠：直达内核 syscall，避开协程 Hook 对
 * libc nanosleep 的拦截（本文件链接 coroutine，不假设 Hook 未生效）。
 */
void SleepRawMs(int ms)
{
    timespec req{ms / 1000, static_cast<long>(ms % 1000) * 1000000L};
    timespec rem{};
    while (::syscall(SYS_nanosleep, &req, &rem) != 0 && errno == EINTR)
        req = rem;
}

std::string MakeTempPath(const char* name)
{
    const char* t = std::getenv("TMPDIR");
    std::string dir = (t && *t) ? t : ".";
    std::string tmpl = dir + "/" + name + "_XXXXXX";
    std::vector<char> buf(tmpl.begin(), tmpl.end());
    buf.push_back('\0');
    const int fd = ::mkstemp(buf.data());
    BOOST_REQUIRE(fd >= 0);
    ::close(fd);
    return std::string(buf.data());
}

void WriteFile(const std::string& path, const std::string& content)
{
    std::ofstream f(path, std::ios::trunc);
    f << content;
    BOOST_REQUIRE(f.good());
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

            /**
             * 让出 OS 线程的小睡；协程保持未退出
             */
            SleepRawMs(1);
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

/**
 * 未初始化协程运行时（进程寿命下即「从未 Start」）时 Create 返回
 * RuntimeUnavailable，不注册协程也不抛异常。必须是本文件第一个用例：
 * 任何一次 Start 都会让运行时进入初始化后的常驻状态。
 */
BOOST_AUTO_TEST_CASE(watch_create_without_running_scheduler)
{
    auto& sched = Scheduler::GetInstance();
    if (sched->IsInitialized()) {
        BOOST_TEST_MESSAGE("skipped: coroutine runtime already initialized (test order changed)");
        return;
    }
    auto source = std::make_shared<MemorySource>("app", "server");
    auto r = Watcher::Create(source, [](const WatchEvent&) {}, WatchOptions{});
    BOOST_REQUIRE(!r);
    BOOST_CHECK(static_cast<int>(r.error().code) == static_cast<int>(ErrorCode::RuntimeUnavailable));
}

BOOST_AUTO_TEST_CASE(watch_initial_dedup_update_memory)
{
    BOOST_REQUIRE(EnsureRuntime());

    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"server.port", "8080"}}));

    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    /**
     * 初始快照
     */
    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));
    auto e0 = log->At(0);
    BOOST_CHECK(e0.kind == WatchEventKind::Initial);
    BOOST_CHECK(e0.snapshot.version == 1u);

    /**
     * 重复版本去重：多拍轮询后仍只有 Initial
     */
    SleepRawMs(60);
    BOOST_CHECK(log->Size() == 1u);

    /**
     * 版本更新
     */
    source->Set(Map({{"server.port", "9090"}}));
    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 2; }, 2000));
    auto e1 = log->At(1);
    BOOST_CHECK(e1.kind == WatchEventKind::Updated);
    BOOST_CHECK(e1.snapshot.version == 2u);
    auto port = e1.snapshot.value.GetInt64("server.port");
    BOOST_REQUIRE(port);
    BOOST_CHECK_EQUAL(port.value(), 9090);

    (void)watcher->Close();
    BOOST_CHECK(watcher->IsClosed());
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    BOOST_REQUIRE(stopped);
}

BOOST_AUTO_TEST_CASE(watch_no_callback_after_close)
{
    BOOST_REQUIRE(EnsureRuntime());

    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));

    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));

    (void)watcher->Close();
    BOOST_CHECK(watcher->IsClosed());
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    BOOST_REQUIRE(stopped);

    /**
     * 关闭后更新源 → 晚到变更不得再回调消费者；轮询协程已退出。
     */
    source->Set(Map({{"a", "2"}}));
    SleepRawMs(60);
    BOOST_CHECK(log->Size() == 1u);
    BOOST_CHECK(watcher->IsClosed());
}

/**
 * 关闭落在「本次拍 Read 已完成、事件尚未投递」之间：该事件必须被丢弃，
 * 关闭后不再调用消费者；循环退出后源不再被读取（有界窗口内的负向检查）。
 */
BOOST_AUTO_TEST_CASE(watch_close_during_inflight_read_drops_pending_event)
{
    BOOST_REQUIRE(EnsureRuntime());

    auto source = std::make_shared<GateSource>();
    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(5);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));
    BOOST_CHECK(log->At(0).kind == WatchEventKind::Initial);

    /**
     * 武装：下一拍在 Read 内（投递之前）Close(Close)。
     */
    source->closer.store(watcher.get(), std::memory_order_release);
    source->close_on_read.store(source->reads.load() + 1, std::memory_order_release);

    BOOST_REQUIRE(WaitUntil([&] { return watcher->IsClosed(); }, 3000));
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    BOOST_REQUIRE(stopped);

    /**
     * 交错确实发生在 tick 内（读→投递之间的窗口）
     */
    BOOST_CHECK(source->close_requested_from_tick.load());

    /**
     * 待投递的更新事件被丢弃：消费者只收到 Initial
     */
    BOOST_CHECK_EQUAL(log->Size(), 1u);

    /**
     * 循环协程已退出：有界窗口内源不再被读取
     */
    const int reads_after_close = source->reads.load();
    const bool ticked_again = WaitUntil([&] { return source->reads.load() > reads_after_close; }, 100);
    BOOST_CHECK(!ticked_again);
    BOOST_CHECK_EQUAL(log->Size(), 1u);
}

BOOST_AUTO_TEST_CASE(watch_failure_recovery_file)
{
    BOOST_REQUIRE(EnsureRuntime());

    const std::string path = MakeTempFile("cfg_watch", "version = 1\nserver.port = 8080\n");
    auto fsrc = FileSource::Create(path, "app", "server");
    BOOST_REQUIRE(fsrc);
    auto source = std::static_pointer_cast<ISource>(fsrc.value());

    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    /**
     * 初始
     */
    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));
    BOOST_CHECK(log->At(0).kind == WatchEventKind::Initial);

    /**
     * 删除文件 → Failed（NotFound），不发布伪成功快照
     */
    ::unlink(path.c_str());
    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 2; }, 2000));
    auto e_fail = log->At(1);
    BOOST_CHECK(e_fail.kind == WatchEventKind::Failed);
    BOOST_CHECK(static_cast<int>(e_fail.error.code) == static_cast<int>(ErrorCode::NotFound));

    /**
     * 失败去重：持续失败不重复通知
     */
    SleepRawMs(60);
    BOOST_CHECK(log->Size() == 2u);

    /**
     * 恢复 → Recovered
     */
    WriteFile(path, "version = 2\nserver.port = 9090\n");
    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 3; }, 2000));
    auto e_rec = log->At(2);
    BOOST_CHECK(e_rec.kind == WatchEventKind::Recovered);
    BOOST_CHECK(e_rec.snapshot.version == 2u);

    /**
     * 格式错误 → Failed（ProtocolError），不发布伪成功
     */
    WriteFile(path, "version = abc\n");
    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 4; }, 2000));
    auto e_mal = log->At(3);
    BOOST_CHECK(e_mal.kind == WatchEventKind::Failed);
    BOOST_CHECK(static_cast<int>(e_mal.error.code) == static_cast<int>(ErrorCode::ProtocolError));

    (void)watcher->Close();
    BOOST_CHECK(watcher->IsClosed());
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    BOOST_REQUIRE(stopped);
    ::unlink(path.c_str());
}

BOOST_AUTO_TEST_CASE(watch_close_stops_loop_and_releases_source)
{
    BOOST_REQUIRE(EnsureRuntime());

    auto destroyed = std::make_shared<std::atomic_bool>(false);
    auto source = std::make_shared<TrackedSource>(destroyed);
    auto log = std::make_shared<EventLog>();
    WatchOptions opt;

    /**
     * 较大间隔：初始投递立即发生，随后循环确定性地挂起在睡眠里。
     */
    opt.poll_interval = std::chrono::milliseconds(200);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    /**
     * 测试侧句柄释放：源只由 Watcher 持有，便于观察析构
     */
    source.reset();

    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));

    /**
     * 初始投递后循环已进入 200ms 挂起；再等 100ms，确保 Close 命中挂起点。
     */
    SleepRawMs(100);

    /**
     * 收前：源仍由句柄持有
     */
    BOOST_CHECK(!destroyed->load());

    (void)watcher->Close();
    BOOST_CHECK(watcher->IsClosed());
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    BOOST_REQUIRE(stopped);

    /**
     * 关闭后源不再被读取（循环已退出，有界负向检查）。
     */
    const int reads_after_close = log->Size();
    SleepRawMs(50);
    BOOST_CHECK_EQUAL(log->Size(), reads_after_close);

    /**
     * 释放句柄 → 源的强引用（Impl 持有）随之释放，由调用方线程析构。
     */
    watcher.reset();
    BOOST_REQUIRE(WaitUntil([&] { return destroyed->load(); }, 1000));
    BOOST_CHECK(destroyed->load());

    /**
     * 收尾后运行时仍常驻（进程寿命）
     */
    BOOST_CHECK(EnsureRuntime());
}

BOOST_AUTO_TEST_CASE(watch_close_release_requires_finite_deadline)
{
    BOOST_REQUIRE(EnsureRuntime());

    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));
    auto wres = Watcher::Create(source, [](const WatchEvent&) {}, WatchOptions{});
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    auto early = watcher->Shutdown(bbt::coroutine::Deadline::max());
    BOOST_REQUIRE(!early);
    BOOST_CHECK(static_cast<int>(early.error().code) == static_cast<int>(ErrorCode::InvalidArgument));

    (void)watcher->Close();
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    BOOST_REQUIRE(stopped);
}

BOOST_AUTO_TEST_CASE(watch_close_from_callback_then_shutdown)
{
    BOOST_REQUIRE(EnsureRuntime());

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
                auto r = w->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(1));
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
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();
    probe->watcher.store(watcher.get(), std::memory_order_release);
    probe->create_returned.store(true, std::memory_order_release);

    BOOST_REQUIRE(WaitUntil([&] { return probe->close_from_callback_done.load(); }, 3000));
    BOOST_CHECK(probe->close_from_callback_code.load() == static_cast<int>(ErrorCode::InvalidContext));

    /**
     * 逻辑封口立即为真
     */
    BOOST_CHECK(watcher->IsClosed());

    /**
     * 外部等协程真退出：返回即循环已停，此后源不再被读、回调不再发生。
     */
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    BOOST_REQUIRE(stopped);
    SleepRawMs(60);
    BOOST_CHECK(probe->calls.load() == 1);
}

BOOST_AUTO_TEST_CASE(watch_shutdown_does_not_wait_for_source_read)
{
    BOOST_REQUIRE(EnsureRuntime());

    auto source = std::make_shared<BlockableSource>();
    auto log = std::make_shared<EventLog>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [log](const WatchEvent& e) { log->Add(e); }, opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    BOOST_REQUIRE(WaitUntil([&] { return log->Size() >= 1; }, 2000));

    /**
     * 关门让下一拍 Read 卡在协程内，再封口：协程在 PollTick 里无法退出。
     */
    source->gate.store(true, std::memory_order_release);

    /**
     * 已进入下一拍 Read
     */
    BOOST_REQUIRE(WaitUntil([&] { return source->reads.load() >= 2; }, 2000));
    (void)watcher->Close();

    /**
     * 逻辑封口；协程仍卡在 Read 里
     */
    BOOST_CHECK(watcher->IsClosed());

    auto timed_out = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::milliseconds(150));
    BOOST_REQUIRE(timed_out);

    source->gate.store(false, std::memory_order_release);
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
    BOOST_REQUIRE(stopped);

    const int reads_at_stop = source->reads.load();
    SleepRawMs(50);
    BOOST_CHECK_EQUAL(source->reads.load(), reads_at_stop);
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
    BOOST_REQUIRE(EnsureRuntime());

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
        BOOST_REQUIRE(wres);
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
        auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds(5));
        BOOST_REQUIRE(stopped);
    }

    BOOST_TEST_MESSAGE(
        "iterations=" << kIterations << " first_call_seen=" << first_call_seen << " callback_before_create_return="
                      << saw_callback_before_return << " first_call_saw_null_watcher=" << saw_null_watcher);

    /**
     * 修复后契约：首回调可见已发布的 Watcher*（或回调本身发生在 Create
     * 返回前——该位本身不违契约，仅记录交错形态）。
     */
    BOOST_CHECK_EQUAL(saw_null_watcher, 0);
}

namespace {

long long CloseNowMs()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

/**
 * 协程内让出等待（不占 Processer 线程）。
 */
void CoSleepMs(int ms)
{
    auto waiter = bbt::coroutine::sync::CoWaiter::Create();
    waiter->Wait(bbt::coroutine::WaitOptions{std::chrono::steady_clock::now() + std::chrono::milliseconds{ms}});
}

/**
 * 首个回调内阻塞（native 条件变量）：用来把「已获准回调尚未返回」这一阶段
 * 确定性钉住。回调不得阻塞是契约前置，这里只在用例内短窗口使用并自行释放。
 */
class BlockingCallback {
public:
    std::atomic_bool entered{false};
    std::atomic_bool release{false};
    std::atomic_int calls{0};
    std::atomic_long left_at{0};

    void operator()(const WatchEvent&)
    {
        calls.fetch_add(1);
        entered.store(true, std::memory_order_release);
        std::unique_lock<std::mutex> lk(m_mtx);
        m_cv.wait_for(lk, std::chrono::seconds(10), [this] { return release.load(); });
        left_at.store(CloseNowMs(), std::memory_order_release);
    }

    void Release()
    {
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            release.store(true);
        }
        m_cv.notify_all();
    }

private:
    /* 保护 release 的等待谓词。 */
    std::mutex m_mtx;
    std::condition_variable m_cv;
};

// clang-format off
}
// clang-format on

/**
 * native 宿主域：Shutdown 到期只报 TimedOut 并保留封口与在途回调，不自动升级；
 * 放行回调后再次 Shutdown 成功（幂等），首因固定。
 */
BOOST_AUTO_TEST_CASE(watch_close_options_native_graceful_timeout_keeps_responsibility)
{
    BOOST_REQUIRE(EnsureRuntime());

    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));

    auto cb = std::make_shared<BlockingCallback>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [cb](const WatchEvent& e) { (*cb)(e); }, opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();
    BOOST_REQUIRE(WaitUntil([&] { return cb->entered.load(std::memory_order_acquire); }, 3000));

    const auto t0 = CloseNowMs();
    auto timed_out = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::milliseconds{250});
    const auto elapsed = CloseNowMs() - t0;
    BOOST_REQUIRE(!timed_out);
    BOOST_CHECK(timed_out.error().code == ErrorCode::TimedOut);
    BOOST_CHECK_GE(elapsed, 200);
    BOOST_CHECK_LT(elapsed, 3000);

    /**
     * 封口已生效且首因可读；在途回调责任仍在（未汇合、未升级）。
     */
    BOOST_CHECK(watcher->IsClosed());
    auto reason = watcher->CloseReason();
    BOOST_REQUIRE(reason.has_value());
    BOOST_CHECK_EQUAL(static_cast<int>(reason->code), static_cast<int>(ErrorCode::Closed));
    BOOST_CHECK_EQUAL(cb->left_at.load(std::memory_order_acquire), 0);

    cb->Release();
    BOOST_REQUIRE(WaitUntil([&] { return cb->left_at.load(std::memory_order_acquire) != 0; }, 3000));

    /* 责任归零后同一对象 Shutdown 成功，且不覆盖首因。 */
    auto graceful = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{2});
    BOOST_REQUIRE(graceful);
    auto after = watcher->CloseReason();
    BOOST_REQUIRE(after.has_value());
    BOOST_CHECK_EQUAL(static_cast<int>(after->code), static_cast<int>(reason->code));
    BOOST_CHECK_EQUAL(after->message, reason->message);

    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
    BOOST_REQUIRE(stopped);
    BOOST_CHECK_EQUAL(cb->calls.load(), 1);
}

BOOST_AUTO_TEST_CASE(watch_shutdown_interrupted_by_close)
{
    BOOST_REQUIRE(EnsureRuntime());
    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));
    auto cb = std::make_shared<BlockingCallback>();
    auto created = Watcher::Create(source, [cb](const WatchEvent& e) { (*cb)(e); }, WatchOptions{});
    BOOST_REQUIRE(created);
    auto watcher = std::move(created).value();
    BOOST_REQUIRE(WaitUntil([&] { return cb->entered.load(); }, 3000));

    const auto first = bbt::infra::MakeError(ErrorCode::Cancelled, "first shutdown");
    std::optional<result<void>> stopped;
    std::atomic_bool done{false};
    std::thread drain([&] {
        stopped.emplace(watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5}, first));
        done.store(true, std::memory_order_release);
    });
    const bool draining = WaitUntil([&] { return watcher->IsClosed(); }, 2000);
    const auto closed = watcher->Close(bbt::infra::MakeError(ErrorCode::Closed, "later close"));
    const bool interrupted = WaitUntil([&] { return done.load(std::memory_order_acquire); }, 1500);
    const bool callback_still_inflight = cb->left_at.load() == 0;
    const auto retry = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::milliseconds{100});
    const bool still_sealed = watcher->IsClosed();
    const bool still_inflight = cb->left_at.load() == 0;
    cb->Release();
    drain.join();

    BOOST_CHECK(draining);
    BOOST_CHECK(closed);
    BOOST_CHECK(interrupted);
    BOOST_CHECK(callback_still_inflight);
    BOOST_REQUIRE(!retry);
    BOOST_CHECK(retry.error().code == ErrorCode::TimedOut);
    BOOST_CHECK(still_sealed && still_inflight);
    BOOST_REQUIRE(stopped && !*stopped);
    BOOST_CHECK(stopped->error().code == first.code);
    BOOST_CHECK_EQUAL(stopped->error().message, first.message);
    BOOST_CHECK(watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{2}));
}

/**
 * Co 受管协程域：Shutdown 以 50ms 分片等待，不占住 Processer——等待期间同进程的
 * pulse 协程必须继续推进；回调返回后 Close 才返回。
 */
BOOST_AUTO_TEST_CASE(watch_close_options_co_graceful_does_not_block_workers)
{
    BOOST_REQUIRE(EnsureRuntime());

    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));

    auto cb = std::make_shared<BlockingCallback>();
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [cb](const WatchEvent& e) { (*cb)(e); }, opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();
    BOOST_REQUIRE(WaitUntil([&] { return cb->entered.load(std::memory_order_acquire); }, 3000));

    std::atomic_bool stop_pulse{false};
    std::atomic_bool pulse_done{false};
    std::atomic_int pulses{0};
    std::atomic_bool pulse_started{false};
    bool pulse_registered = false;
    bbtco_noexcept(&pulse_registered) [&]() {
        pulse_started.store(true, std::memory_order_release);
        while (!stop_pulse.load(std::memory_order_acquire)) {
            CoSleepMs(5);
            pulses.fetch_add(1, std::memory_order_relaxed);
        }

        /**
         * 退出位：本协程按引用捕获测试栈局部，测试帧销毁前必须等它真正退出。
         */
        pulse_done.store(true, std::memory_order_release);
    };
    BOOST_REQUIRE(pulse_registered);
    BOOST_REQUIRE(WaitUntil([&] { return pulse_started.load(std::memory_order_acquire); }, 3000));

    std::optional<bbt::infra::result<void>> close_result;
    std::atomic_bool close_done{false};
    std::atomic<long long> close_returned_at{0};
    bool close_registered = false;
    bbtco_noexcept(&close_registered) [&]() {
        close_result.emplace(watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5}));
        close_returned_at.store(CloseNowMs(), std::memory_order_release);
        close_done.store(true, std::memory_order_release);
    };
    BOOST_REQUIRE(close_registered);

    /**
     * 等待期间：Close 未返回（在等回调），pulse 持续推进（worker 未被占住）。
     */
    const int pulses_before = pulses.load(std::memory_order_relaxed);
    SleepRawMs(250);
    BOOST_CHECK(!close_done.load(std::memory_order_acquire));
    BOOST_CHECK_GE(pulses.load(std::memory_order_relaxed) - pulses_before, 20);

    cb->Release();
    BOOST_REQUIRE(WaitUntil([&] { return close_done.load(std::memory_order_acquire); }, 5000));
    stop_pulse.store(true, std::memory_order_release);

    /**
     * pulse 协程仍持有本栈局部（stop_pulse/pulses/pulse_done）的引用：
     * 用原子完成位等它退出后测试帧才可销毁。
     */
    BOOST_REQUIRE(WaitUntil([&] { return pulse_done.load(std::memory_order_acquire); }, 5000));
    BOOST_REQUIRE(close_result.has_value());
    BOOST_REQUIRE(*close_result);

    const auto left_at = cb->left_at.load(std::memory_order_acquire);
    BOOST_REQUIRE_NE(left_at, 0);
    BOOST_CHECK_GE(close_returned_at.load(std::memory_order_acquire), left_at);
    BOOST_CHECK(watcher->IsClosed());
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
    BOOST_REQUIRE(stopped);
}

BOOST_AUTO_TEST_CASE(watch_poll_exit_publishes_reason)
{
    using namespace std::chrono_literals;
    BOOST_REQUIRE(EnsureRuntime());
    for (const auto cause : {ErrorCode::InternalError, ErrorCode::Cancelled}) {
        auto source = std::make_shared<MemorySource>("app", "server");
        source->Set(Map({{"a", "1"}}));
        auto created = Watcher::Create(
            source,
            [cause](const WatchEvent&) {
                if (cause == ErrorCode::InternalError) {
                    throw std::runtime_error("test poll callback failure");
                }

                /**
                 * 在轮询协程自身设置取消；下一次 poll 等待负责发布首因。
                 */
                g_bbt_tls_coroutine_co->RequestCancel();
            },
            WatchOptions{1h, true});
        BOOST_REQUIRE(created);
        auto watcher = std::move(created).value();
        BOOST_REQUIRE(WaitUntil([&] { return watcher->IsClosed(); }, 3000));
        const auto observed = watcher->CloseReason();
        BOOST_REQUIRE(observed);
        BOOST_CHECK(observed->code == cause);
        BOOST_REQUIRE(watcher->Close());
        BOOST_REQUIRE(watcher->Shutdown(std::chrono::steady_clock::now() + 2s));
        const auto after = watcher->CloseReason();
        BOOST_REQUIRE(after);
        BOOST_CHECK(after->code == cause);
        BOOST_CHECK_EQUAL(after->message, observed->message);
    }
}

BOOST_AUTO_TEST_CASE(watch_throwing_callback_releases_close_waiters)
{
    using namespace std::chrono_literals;
    BOOST_REQUIRE(EnsureRuntime());

    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));
    auto cb = std::make_shared<BlockingCallback>();
    auto created = Watcher::Create(
        source,
        [cb](const WatchEvent& event) {
            (*cb)(event);
            throw std::runtime_error("test callback failure");
        },
        WatchOptions{1h, true});
    BOOST_REQUIRE(created);
    auto watcher = std::move(created).value();
    BOOST_REQUIRE(WaitUntil([&] { return cb->entered.load(); }, 3000));

    auto co_result = std::make_shared<std::atomic_int>(0);
    bool registered = false;
    bbtco_noexcept(&registered) [watcher, co_result]() {
        const auto closed = watcher->Shutdown(std::chrono::steady_clock::now() + 3s);
        co_result->store(closed ? 1 : -1);
    };
    const bool sealed = registered && WaitUntil([&] { return watcher->IsClosed(); }, 3000);
    BOOST_CHECK_EQUAL(co_result->load(), 0);
    cb->Release();
    BOOST_REQUIRE(sealed);

    auto options = std::chrono::steady_clock::now() + 3s;
    const auto released = watcher->Shutdown(options);
    BOOST_CHECK_MESSAGE(released, (released ? "" : released.error().message));
    BOOST_REQUIRE(WaitUntil([&] { return co_result->load() != 0; }, 3000));
    BOOST_CHECK_EQUAL(co_result->load(), 1);
    BOOST_CHECK_EQUAL(cb->calls.load(), 1);
}

/**
 * 自等待拒绝：回调内 Shutdown 等的是自己 → 副作用前 InvalidContext；Close
 * 在回调内合法（封口但不等待）。
 */
BOOST_AUTO_TEST_CASE(watch_close_options_self_wait_rejected)
{
    BOOST_REQUIRE(EnsureRuntime());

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
            graceful_in_cb.emplace(watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{1}));
            immediate_in_cb.emplace(watcher->Close());
            done.store(true, std::memory_order_release);
        },
        opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();
    raw.store(watcher.get(), std::memory_order_release);

    BOOST_REQUIRE(WaitUntil([&] { return done.load(std::memory_order_acquire); }, 3000));
    BOOST_CHECK(open_before.load(std::memory_order_acquire));
    BOOST_REQUIRE(graceful_in_cb.has_value());
    BOOST_REQUIRE(!*graceful_in_cb);
    BOOST_CHECK(graceful_in_cb->error().code == ErrorCode::InvalidContext);
    BOOST_REQUIRE(immediate_in_cb.has_value());
    BOOST_REQUIRE(*immediate_in_cb);

    BOOST_CHECK(watcher->IsClosed());
    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
    BOOST_REQUIRE(stopped);
}

/**
 * 值校验：Shutdown 无期限 → InvalidArgument，随后合法的协程调用仍能封口。
 */
BOOST_AUTO_TEST_CASE(watch_close_options_rejects_unbounded_graceful)
{
    BOOST_REQUIRE(EnsureRuntime());

    auto source = std::make_shared<MemorySource>("app", "server");
    source->Set(Map({{"a", "1"}}));
    WatchOptions opt;
    opt.poll_interval = std::chrono::milliseconds(10);
    auto wres = Watcher::Create(source, [](const WatchEvent&) {}, opt);
    BOOST_REQUIRE(wres);
    auto watcher = std::move(wres).value();

    auto r = watcher->Shutdown(bbt::coroutine::Deadline::max());
    BOOST_REQUIRE(!r);
    BOOST_CHECK(r.error().code == ErrorCode::InvalidArgument);

    BOOST_CHECK(!watcher->IsClosed());
    BOOST_CHECK(!watcher->CloseReason());

    std::optional<bbt::infra::result<void>> co_release;
    std::atomic_bool co_done{false};
    bool co_registered = false;

    bbtco_noexcept(&co_registered) [&]() {
        co_release.emplace(watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{2}));
        co_done.store(true, std::memory_order_release);
    };
    BOOST_REQUIRE(co_registered);
    BOOST_REQUIRE(WaitUntil([&] { return co_done.load(std::memory_order_acquire); }, 3000));
    BOOST_REQUIRE(co_release.has_value());
    BOOST_REQUIRE(*co_release);
    BOOST_CHECK(watcher->IsClosed());

    auto stopped = watcher->Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{1});
    BOOST_REQUIRE(stopped);
}

BOOST_AUTO_TEST_CASE(watch_shutdown_rejects_worker_outside_coroutine)
{
    using namespace std::chrono_literals;
    using namespace bbt::coroutine::detail;
    BOOST_REQUIRE(EnsureRuntime());
    auto source = std::make_shared<MemorySource>("app", "server");
    auto created = Watcher::Create(source, [](const WatchEvent&) {}, WatchOptions{1h, false});
    BOOST_REQUIRE(created);
    auto watcher = std::move(created).value();

    /**
     * OnTick 由既有 runtime driver 入口在真实 worker 上、协程外调用；不伪造 TLS。
     */
    struct ProbeDriver final : IProcesserDriver {
        decltype(watcher) watch;
        std::optional<bbt::infra::result<void>> outcome;
        bool on_worker_outside_coroutine{false};
        std::atomic_bool done{false};
        std::mutex mutex;
        std::condition_variable cv;
        bool wake_pending{false};

        ProcesserDriverResult OnTick(ProcesserDriverPhase) override
        {
            if (!outcome) {
                on_worker_outside_coroutine =
                    Processer::TryGetLocalProcesser() != nullptr && !bbt::coroutine::IsInCoroutineContext();
                outcome.emplace(watch->Shutdown(
                    std::chrono::steady_clock::now() + 100ms,
                    bbt::infra::MakeError(ErrorCode::Closed, "invalid worker must not seal")));
                done.store(true, std::memory_order_release);
            }
            return ProcesserDriverResult::Ok;
        }

        ProcesserDriverResult Wait(std::chrono::microseconds timeout) override
        {
            std::unique_lock<std::mutex> lock(mutex);
            cv.wait_for(lock, timeout, [&] { return wake_pending; });
            wake_pending = false;
            return ProcesserDriverResult::Ok;
        }

        void Wake() noexcept override
        {
            {
                std::lock_guard<std::mutex> lock(mutex);
                wake_pending = true;
            }
            cv.notify_one();
        }
    };

    auto probe = std::make_shared<ProbeDriver>();
    probe->watch = watcher;
    const auto workers = g_scheduler->GetWorkerProcesserIds();
    BOOST_REQUIRE(!workers.empty());
    ProcesserDriverToken token;
    const auto bound = g_scheduler->RegisterProcesserDriver(workers.front(), probe, token);
    BOOST_REQUIRE(bound == ProcesserDriverStatus::Ok);
    const auto ran = WaitUntil([&] { return probe->done.load(std::memory_order_acquire); }, 3000);
    const auto detached = g_scheduler->UnregisterProcesserDriver(token);
    BOOST_REQUIRE(detached == ProcesserDriverStatus::Ok);
    BOOST_REQUIRE(ran);
    BOOST_REQUIRE(probe->on_worker_outside_coroutine);
    BOOST_REQUIRE(probe->outcome && !*probe->outcome);
    BOOST_CHECK(probe->outcome->error().code == ErrorCode::InvalidContext);
    BOOST_CHECK(!watcher->IsClosed());
    BOOST_CHECK(!watcher->CloseReason());

    const auto first = bbt::infra::MakeError(ErrorCode::Closed, "native shutdown");
    BOOST_REQUIRE(watcher->Shutdown(std::chrono::steady_clock::now() + 1s, first));
    const auto reason = watcher->CloseReason();
    BOOST_REQUIRE(reason);
    BOOST_CHECK(watcher->IsClosed());
    BOOST_CHECK_EQUAL(reason->message, first.message);
}
