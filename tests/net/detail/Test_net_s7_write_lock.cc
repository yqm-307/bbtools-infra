/**
 * S7 写泵按轮持锁 + owner try_lock 重试：真实 TCP 上的确定性交错测试。
 *
 * 单 Connection 候选后 ConnCore/ConnectionState 删除，写锁、retry 交接与按轮
 * 预算由唯一 Connection + owner 泵承载，不再有可直构的账本与可注入 sink。
 * 本文件在真实 loopback TCP + Engine 上重建同一批契约证据：
 *  - 写锁竞争由本目标专属的 --wrap=pthread_mutex_lock 制造：持锁线程在成功
 *    取得写锁后受控停留（thread_local 闸门，只作用于测试自己的持锁线程），
 *    owner 泵的 pthread_mutex_trylock 在此期间必然 EBUSY；
 *  - 发送侧由 --wrap=sendmsg 按 fd 精确控制预算（耗尽注入 EAGAIN）与单次
 *    调用上限（制造同一泵调用内的多轮迭代），字节真实到达对端；
 *  - 候选架构的现实约束：owner 泵由 driver tick 持续驱动（OnTick 每轮调度前
 *    无条件推进 PumpOwner），因此 retry 交接唤醒与 tick 推进在黑盒上不可
 *    分离——交接唤醒不是唯一的进度来源。本文件只断言可区分的接缝行为：
 *    try_lock busy 在竞争窗口内真实发生、各持锁出口的解锁经过 retry-claim
 *    点（AfterWriteUnlockBeforeRetry 在持锁线程触发）、竞争窗口内零字节
 *    零终态（泵被真实排除）、放行后字节无丢失无重复、终态逐操作恰一次、
 *    以及 retry 标志的正确清/置（成功 trylock 后安静系统不产生伪唤醒，
 *    交接后 retry 不粘连）。不做无法归因的"唤醒必来自交接"断言。
 *
 * 覆盖项（对应 S7 简报与实现交接）：
 *  1. owner try_lock 失败后不丢进度：两种先后均全量送达、逐写恰一次终态；
 *  2. 各持锁出口（AsyncWrite/LastWriteError/Close）的解锁均走 retry-claim 点，
 *     出口后系统继续推进；CancelWrite 出口的锁行为由 co_write 撤销用例覆盖
 *     （无法在协程线程上确定性地武装持锁闸门，见内联注释）；
 *  3. 轮间撤销返回的 n 为终值，且与对端实收字节一致；
 *  4. 按轮预算语义：单次调用上限制造多轮迭代（BetweenWriteRounds 真实触发），
 *     大数据最终完整送达，同 owner 第二连接不被卡死；
 *  5. 选择器 counts 复用：见 Test_net_primitives load_balancing 组（结果与改前一致）。
 *
 * 判据全部为状态断言（送达字节、终态 sent/error、busy/钩子计数、对端字节流
 * 逐字节比对），不靠 sleep 判定；等待只用于有界轮询可观察事实。
 */

#define BOOST_TEST_NO_MAIN
#define BOOST_TEST_ALTERNATIVE_INIT_API
#include <boost/test/included/unit_test.hpp>

#include <tests/net/CancelTarget.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/Coroutine.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace bbt::infra::net;
using namespace std::chrono_literals;

namespace co_ns = bbt::co;

namespace {

constexpr auto kWait = 5000ms;

/* ---- 线网控制（--wrap=sendmsg）：预算耗尽注入 EAGAIN；单次调用上限制造多轮 ---- */
std::atomic<int> g_selected_fd{-1};
std::atomic<std::size_t> g_wire_budget{0};

/* 0 = 不限 */
std::atomic<std::size_t> g_wire_call_cap{0};
std::atomic<std::size_t> g_wire_bytes{0};
std::atomic<unsigned> g_send_calls{0};

extern "C" ssize_t __real_sendmsg(int, const msghdr*, int);

extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr* message, int flags)
{
    if (fd != g_selected_fd.load(std::memory_order_acquire)) {
        return __real_sendmsg(fd, message, flags);
    }
    g_send_calls.fetch_add(1, std::memory_order_acq_rel);
    auto remaining = g_wire_budget.load(std::memory_order_acquire);
    if (remaining == 0) {
        errno = EAGAIN;
        return -1;
    }
    const auto call_cap = g_wire_call_cap.load(std::memory_order_acquire);
    iovec iov[64];
    auto bounded = *message;
    bounded.msg_iov = iov;
    bounded.msg_iovlen = 0;
    for (std::size_t i = 0; i < message->msg_iovlen && remaining && i < std::size(iov); ++i) {
        auto slice = message->msg_iov[i];
        slice.iov_len = std::min(remaining, slice.iov_len);
        if (call_cap != 0) {
            slice.iov_len = std::min(slice.iov_len, call_cap);
        }
        remaining -= slice.iov_len;
        iov[bounded.msg_iovlen++] = slice;
        if (call_cap != 0) {

            /**
             * 单次调用上限：一轮只交付一段，留给下一轮
             */
            break;
        }
    }
    const auto sent = __real_sendmsg(fd, &bounded, flags);
    if (sent > 0) {
        g_wire_budget.fetch_sub(static_cast<std::size_t>(sent), std::memory_order_acq_rel);
        g_wire_bytes.fetch_add(static_cast<std::size_t>(sent), std::memory_order_acq_rel);
    }
    return sent;
}

void WireReset(int fd, std::size_t budget, std::size_t call_cap = 0)
{
    g_wire_bytes.store(0);
    g_send_calls.store(0);
    g_wire_call_cap.store(call_cap);
    g_wire_budget.store(budget);
    g_selected_fd.store(fd, std::memory_order_release);
}

void WireOpen(std::size_t budget = 1 << 22)
{
    g_wire_budget.store(budget, std::memory_order_release);
}

void WireRelease()
{
    g_selected_fd.store(-1, std::memory_order_release);
}

/**
 * ---- 持锁闸门（--wrap=pthread_mutex_lock）：持锁线程在成功取锁后受控停留 ----
 * thread_local 武装：只有测试自己的持锁线程会被拦截，owner/其他线程透明转发。
 * 拦截期间该线程真实持有目标 mutex——这是写锁竞争事实本身，不自造锁序。
 */
struct LockHoldGate {
    std::atomic<bool> entered{false};
    std::atomic<bool> open{false};
    std::atomic<bool> timed_out{false};
};

thread_local LockHoldGate* g_lock_hold_gate = nullptr;

extern "C" int __real_pthread_mutex_lock(pthread_mutex_t* mutex);

extern "C" int __wrap_pthread_mutex_lock(pthread_mutex_t* mutex)
{
    const int result = __real_pthread_mutex_lock(mutex);
    if (result != 0) {
        return result;
    }
    auto* gate = g_lock_hold_gate;
    if (gate == nullptr) {
        return result;
    }
    g_lock_hold_gate = nullptr;
    gate->entered.store(true, std::memory_order_release);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!gate->open.load(std::memory_order_acquire)) {
        if (std::chrono::steady_clock::now() >= deadline) {
            gate->timed_out.store(true);
            break;
        }
        std::this_thread::yield();
    }
    return result;
}

bool WaitUntil(const std::function<bool()>& pred, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::yield();
    }
    return pred();
}

Address Loopback(int port)
{
    std::error_code error;
    Address address = Address::Ip("127.0.0.1", port, error);
    BOOST_REQUIRE_MESSAGE(!error, "loopback 地址构造失败");
    return address;
}

void StartRuntime(std::size_t workers)
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = workers;
    g_bbt_coroutine_config->m_cfg_stack_size = 65536;
    g_scheduler->Start();
}

co_ns::WaitOptions Until(std::chrono::milliseconds duration)
{
    return {std::chrono::steady_clock::now() + duration};
}

template <class F> auto StartCo(F run)
{
    using Result = std::invoke_result_t<F>;
    auto promise = std::make_shared<std::promise<Result>>();
    auto future = promise->get_future();
    bool submitted = false;
    bbtco_noexcept(&submitted) [promise, run = std::move(run)]() mutable {
        try {
            if constexpr (std::is_void_v<Result>) {
                run();
                promise->set_value();
            } else {
                promise->set_value(run());
            }
        } catch (...) {
            promise->set_exception(std::current_exception());
        }
    };
    BOOST_REQUIRE(submitted);
    return future;
}

template <class T> T Take(std::future<T>& future)
{
    BOOST_REQUIRE(future.wait_for(7s) == std::future_status::ready);
    return future.get();
}

EngineConfig ServerConfig(const Address& listen)
{
    EngineConfig config;
    config.listen_addresses = {listen};
    config.runtime_progress = RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    return config;
}

struct EngineRunner {
    Engine& engine;
    std::error_code error;
    std::thread thread;

    EngineRunner(Engine& target, EngineConfig config) :
        engine(target)
    {
        thread = std::thread([this, config]() mutable { error = engine.Run(config); });
    }

    void CloseAndJoin()
    {
        (void)engine.Close();
        if (thread.joinable()) {
            thread.join();
        }
    }

    ~EngineRunner() { CloseAndJoin(); }
};

struct StoreHandler : RawHandler {
    std::atomic<int> accepted{0};
    std::atomic<int> closed{0};
    std::mutex mutex;
    std::shared_ptr<Connection> stored;
    std::vector<WriteResult> writes;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        stored = std::move(connection);
        accepted.fetch_add(1, std::memory_order_release);
    }

    void OnWrite(std::shared_ptr<Connection>, WriteResult result) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        writes.push_back(result);
    }

    void OnClose(std::shared_ptr<Connection>, std::error_code) override { closed.fetch_add(1); }
};

NativeSocket ConnectClient(const Address& address, bool& ok)
{
    ok = false;
    std::error_code error;
    NativeSocket client = NativeSocket::Open(AddressFamily::IPv4, SocketType::Stream, error);
    if (error) {
        return client;
    }
    const auto connect_error = client.Connect(address);
    if (connect_error && connect_error.value() != EINPROGRESS && connect_error.value() != EWOULDBLOCK) {
        return client;
    }
    pollfd descriptor{static_cast<int>(client.Handle()), POLLOUT, 0};
    if (::poll(&descriptor, 1, 3000) <= 0) {
        return client;
    }
    if (client.PendingError()) {
        return client;
    }
    (void)client.SetNoDelay(true);
    ok = true;
    return client;
}

std::size_t DrainPeer(NativeSocket& peer, std::string& acc)
{
    std::size_t added = 0;
    for (;;) {
        char buffer[65536];
        const auto result = peer.Receive(buffer, sizeof(buffer));
        if (result.bytes > 0) {
            acc.append(buffer, result.bytes);
            added += result.bytes;
            continue;
        }
        return added;
    }
}

bool WaitPeerBytes(NativeSocket& peer, std::string& acc, std::size_t target, std::chrono::milliseconds timeout)
{
    return WaitUntil(
        [&] {
            DrainPeer(peer, acc);
            return acc.size() >= target;
        },
        timeout);
}

/**
 * 单连接夹具：server engine + 一条真实 loopback 连接（写方向在服务端）。
 */
struct ConnFixture {
    std::shared_ptr<StoreHandler> handler = std::make_shared<StoreHandler>();
    Engine engine{handler};
    EngineRunner runner;
    std::shared_ptr<Connection> conn;
    NativeSocket peer;
    int fd{-1};

    ConnFixture() :
        runner(engine, PrepareConfig())
    {
        BOOST_REQUIRE_MESSAGE(
            WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, kWait), "engine 未进入 Running");
        std::vector<Address> addresses;
        BOOST_REQUIRE(!engine.LocalAddresses(addresses));
        BOOST_REQUIRE(!addresses.empty());
        bool ok = false;
        peer = ConnectClient(addresses[0], ok);
        BOOST_REQUIRE(ok);
        BOOST_REQUIRE_MESSAGE(WaitUntil([&] { return handler->accepted.load() >= 1; }, kWait), "连接未交付");
        {
            std::lock_guard<std::mutex> lock(handler->mutex);
            conn = handler->stored;
        }
        BOOST_REQUIRE(conn);
        fd = EngineTestAccess::FirstConnectionFd(engine);
        BOOST_REQUIRE(fd >= 0);
    }

    EngineConfig PrepareConfig()
    {

        /**
         * Idle 阶段预装 hooks：连接创建时才持有同一 TestHooks。
         */
        EngineTestAccess::ClearConnectInjection(engine);
        return ServerConfig(Loopback(0));
    }

    std::vector<WriteResult> Writes()
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        return handler->writes;
    }

    std::size_t WriteCount()
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        return handler->writes.size();
    }
};

/**
 * 钩子计数面：busy/解锁/dirty 唤醒，全部经 EngineTestAccess 武装。
 */
struct HookCounters {
    std::atomic<int> try_lock_busy{0};
    std::atomic<int> unlock_on_holder{0};
    std::atomic<int> dirty_wake{0};
    std::atomic<int> rounds{0};
};

/**
 * AfterWriteUnlockBeforeRetry 与 AfterWriteTryLockBusy 都在全局 test_hooks 槽，
 * 需要同时计数时用组合钩子一次武装。
 */
void ArmWriteHooks(Engine& engine, HookCounters& counters, std::thread::id* holder_id)
{
    EngineTestAccess::ArmHook(
        engine, HookPoint::AfterWriteTryLockBusy, [&counters] { counters.try_lock_busy.fetch_add(1); }, false);
    EngineTestAccess::ArmHook(
        engine,
        HookPoint::AfterWriteUnlockBeforeRetry,
        [&counters, holder_id] {
            if (holder_id != nullptr && std::this_thread::get_id() == *holder_id) {
                counters.unlock_on_holder.fetch_add(1);
            }
        },
        false);
}

void ArmDirtyHook(Engine& engine, HookCounters& counters)
{
    EngineTestAccess::ArmHook(
        engine, HookPoint::AfterDirtyWeakLock, [&counters] { counters.dirty_wake.fetch_add(1); }, false);
}

/**
 * 对端收到字节、dirty 摘链和 OnWrite 交付都可能早于写泵最后一次持锁。
 * 等终态后才用反向字节触发同一 owner 的读提交；该接缝已离开写泵栈，
 * 且查询在同一 owner 上连续执行，不会和另一轮写泵竞争；读屏障自身不改 retry。
 */
void RequireQuietWriteQueries(ConnFixture& fx, const HookCounters& counters, std::size_t expected_writes)
{
    BOOST_REQUIRE_MESSAGE(WaitUntil([&] { return fx.WriteCount() >= expected_writes; }, kWait), "Write not settled");
    BOOST_REQUIRE_MESSAGE(
        WaitUntil([&] { return EngineTestAccess::DirtyCount(fx.engine) == 0; }, kWait), "Dirty queue not drained");

    using QueryResult = std::pair<std::array<std::error_code, 4>, int>;
    auto probe = std::make_shared<std::promise<QueryResult>>();
    auto result = probe->get_future();
    EngineTestAccess::ArmHook(
        fx.engine,
        HookPoint::AfterReceiveCommit,
        [probe, weak_conn = std::weak_ptr<Connection>(fx.conn), &counters] {
            const auto conn = weak_conn.lock();
            if (!conn) {
                const auto error = std::make_error_code(std::errc::not_connected);
                probe->set_exception(
                    std::make_exception_ptr(std::system_error(error, "Quiet write probe connection expired")));
                return;
            }
            const int baseline = counters.dirty_wake.load();
            std::array<std::error_code, 4> errors;
            for (auto& error : errors) {
                error = conn->LastWriteError(nullptr);
            }
            probe->set_value({errors, counters.dirty_wake.load() - baseline});
        },
        true);
    const auto marker = fx.peer.Send("q", 1);
    BOOST_REQUIRE(!marker.error);
    BOOST_REQUIRE_EQUAL(marker.bytes, 1u);
    const auto [errors, dirty_delta] = Take(result);
    for (const auto& error : errors) {
        BOOST_REQUIRE(!error);
    }
    BOOST_REQUIRE_MESSAGE(
        dirty_delta == 0, "Unexpected dirty wake after " << expected_writes << " writes: " << dirty_delta);
}

/**
 * 确定性竞争编排：
 * 1. 先在线网关闭（预算 0，sendmsg 恒 EAGAIN）下提交种子写：泵受阻后挂在
 * 写就绪回调链上持续尝试，保证 holder 持锁期间 owner 泵真实到达 trylock；
 * 2. holder 线程执行 op，wrap 在成功取得写锁后停于闸门（真实持有写锁），
 * owner 泵的 trylock 在窗口内必失败（busy 增加为进入交错的事实）；
 * 3. 冻结窗口内重复采样：种子写零终态零字节，证明泵被真实排除；
 * 4. 放行 holder，op 完成；返回窗口内观测。调用方随后放行线网验证送达。
 * op 不在 holder 线程内做 Boost 断言（非线程安全）：结果经 out 回传主线程。
 */
struct ContentionOutcome {
    int busy_in_window{0};
    std::size_t writes_in_window{0};
    std::size_t writes_before{0};
    std::size_t peer_bytes_in_window{0};
    int seed_dirty_baseline{0};
    bool op_done{false};
};

template <class Op>
ContentionOutcome RunContention(
    ConnFixture& fx,
    HookCounters& counters,
    Op&& op,
    std::thread::id& holder_id_out,
    std::atomic<int>* dirty_counter = nullptr)
{

    /**
     * 种子写挂起就绪链；线网在整个编排期间保持关闭。
     * dirty/终态基线在种子提交完成后才取：归属窗口不含种子自身的提交唤醒
     * 与其终态。
     */
    WireReset(fx.fd, 0);
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(64, 'a')));
    BOOST_REQUIRE_MESSAGE(WaitUntil([&] { return g_send_calls.load() >= 1; }, kWait), "种子写未到达发送点");
    BOOST_REQUIRE_EQUAL(g_wire_bytes.load(), 0u);

    LockHoldGate gate;
    ContentionOutcome outcome;
    if (dirty_counter != nullptr) {
        outcome.seed_dirty_baseline = dirty_counter->load();
    }
    std::atomic<bool> op_done{false};
    const int busy_before = counters.try_lock_busy.load();

    std::thread holder([&] {
        g_lock_hold_gate = &gate;
        op();
        g_lock_hold_gate = nullptr;
        op_done.store(true, std::memory_order_release);
    });
    holder_id_out = holder.get_id();
    BOOST_REQUIRE_MESSAGE(WaitUntil([&] { return gate.entered.load(); }, kWait), "持锁线程未进入闸门");

    /**
     * 等 busy 真实发生：就绪链驱动的泵在持锁窗口内 try_lock 失败。
     */
    BOOST_REQUIRE_MESSAGE(
        WaitUntil([&] { return counters.try_lock_busy.load() > busy_before; }, kWait),
        "竞争窗口内未观测到 try_lock busy，交错未进入");

    /* 冻结窗口重复采样：在途写被真实排除——终态不增、字节为零，不是单点巧合。 */
    const std::size_t writes_before = fx.WriteCount();
    for (int i = 0; i < 5; ++i) {
        std::string acc;
        DrainPeer(fx.peer, acc);
        BOOST_REQUIRE_EQUAL(acc.size(), 0u);
        BOOST_REQUIRE_EQUAL(fx.WriteCount(), writes_before);
        std::this_thread::sleep_for(5ms);
    }
    outcome.busy_in_window = counters.try_lock_busy.load() - busy_before;
    outcome.writes_in_window = fx.WriteCount() - writes_before;
    outcome.writes_before = writes_before;
    outcome.peer_bytes_in_window = 0;

    gate.open.store(true, std::memory_order_release);
    if (holder.joinable()) {
        holder.join();
    }
    BOOST_REQUIRE_MESSAGE(!gate.timed_out.load(), "持锁闸门超时，交错不是真实观测");
    outcome.op_done = op_done.load();
    return outcome;
}

/**
 * 纯查询持锁出口（不在线程内断言）。
 */
std::error_code ProbeLastWriteError(const std::shared_ptr<Connection>& conn)
{
    return conn->LastWriteError(nullptr);
}

bool IsOk(const std::error_code& error)
{
    return !error;
}

const std::error_code kOpCanceled = std::make_error_code(std::errc::operation_canceled);

bool IsCanceled(const std::error_code& error)
{
    return error == kOpCanceled;
}

} // namespace

BOOST_AUTO_TEST_SUITE(net_s7_write_lock)

/**
 * (1) 先序竞争：holder 持锁停留期间 owner 泵 try_lock 失败（busy 真实观测），
 * 冻结窗口内零终态零字节；放行后提交的数据全部送达、逐写恰一次终态，
 * 无丢失无重复。
 */
BOOST_AUTO_TEST_CASE(try_busy_retry_delivers_all)
{
    StartRuntime(2);
    ConnFixture fx;
    HookCounters counters;
    std::thread::id holder_id;
    ArmWriteHooks(fx.engine, counters, &holder_id);

    /**
     * 无争用基线：安静系统无 busy。
     */
    BOOST_REQUIRE_EQUAL(counters.try_lock_busy.load(), 0);

    /*
     * 交接 exchange 的唤醒（恰一次消费 retry）：种子写在竞争前已提交、
     * holder 是纯查询，除交接外无其它 MarkDirty 来源。基线在种子提交完成后
     * 取（outcome.seed_dirty），归属窗口不含种子自身的提交唤醒；dirty 增量
     * 恰一次证明 retry 被置位并被交接消费，而不是从未登记或粘连重复。
     */
    HookCounters dirty_counters;
    ArmDirtyHook(fx.engine, dirty_counters);

    std::atomic<int> probe_error{-1};
    auto outcome = RunContention(
        fx,
        counters,
        [&] {
            std::uint64_t operation = 0;
            const auto error = fx.conn->LastWriteError(&operation);
            probe_error.store(error.value());
        },
        holder_id,
        &dirty_counters.dirty_wake);

    BOOST_REQUIRE_EQUAL(probe_error.load(), 0);
    BOOST_REQUIRE_MESSAGE(outcome.busy_in_window >= 1, "竞争窗口内应观测到 try_lock busy");
    BOOST_REQUIRE_EQUAL(outcome.writes_in_window, 0u);
    BOOST_REQUIRE_EQUAL(outcome.peer_bytes_in_window, 0u);
    BOOST_REQUIRE(outcome.op_done);
    BOOST_REQUIRE_MESSAGE(
        WaitUntil([&] { return counters.unlock_on_holder.load() >= 1; }, kWait), "持锁出口的解锁未经过 retry-claim 点");

    const int dirty_window = dirty_counters.dirty_wake.load() - outcome.seed_dirty_baseline;
    BOOST_REQUIRE_MESSAGE(dirty_window >= 1, "holder 解锁后未观测到交接唤醒");
    BOOST_REQUIRE_EQUAL(dirty_window, 1);

    /**
     * 放行线网：种子与后续两条写全部送达，对端逐字节一致。
     */
    WireOpen();
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(3000, 'A')));
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(3000, 'B')));
    std::string acc;
    BOOST_REQUIRE_MESSAGE(WaitPeerBytes(fx.peer, acc, 6064, kWait), "数据未全部送达");
    BOOST_REQUIRE(acc == std::string(64, 'a') + std::string(3000, 'A') + std::string(3000, 'B'));

    /**
     * 逐写恰一次成功终态。
     */
    BOOST_REQUIRE_MESSAGE(WaitUntil([&] { return fx.WriteCount() >= 3; }, kWait), "终态未全部交付");
    const auto writes = fx.Writes();
    BOOST_REQUIRE_EQUAL(writes.size(), 3u);
    std::size_t full_ok = 0;
    for (const auto& result : writes) {
        if ((result.sent == 64 || result.sent == 3000) && IsOk(result.error)) {
            ++full_ok;
        }
    }
    BOOST_REQUIRE_EQUAL(full_ok, 3u);
    WireRelease();
    BOOST_TEST_MESSAGE(
        "BUSY=" << outcome.busy_in_window << " UNLOCK_ON_HOLDER=" << counters.unlock_on_holder.load()
                << " SENT=" << acc.size() << " TERMINALS=" << writes.size());
}

/**
 * (1) 后序：无争用 trylock 成功后 retry 被正确清除——安静系统里一次纯查询
 * 持锁出口（LastWriteError，本身不唤醒 owner）不得产生 dirty 唤醒；
 * 竞争交接中 retry 被恰一次消费（holder 解锁后 dirty 唤醒恰一次、交接后
 * 不粘连），且系统照常推进。
 * 归因说明：种子写在竞争前提交、线网关闭，除交接 exchange 的唤醒外系统内
 * 无其它 MarkDirty 来源，窗口内的 dirty 增量只能来自该交接。
 */
BOOST_AUTO_TEST_CASE(uncontended_try_succeeds_after_unlock)
{
    StartRuntime(2);
    HookCounters counters;
    HookCounters busy_counters;
    ConnFixture fx;
    ArmDirtyHook(fx.engine, counters);

    /**
     * 先制造一次无争用的完整泵：数据立即送达。
     */
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(1000, 'u')));
    std::string acc;
    BOOST_REQUIRE(WaitPeerBytes(fx.peer, acc, 1000, kWait));
    BOOST_REQUIRE(acc == std::string(1000, 'u'));

    /**
     * 无争用 trylock 成功后，纯查询出口不产生任何唤醒：
     * 若成功路径不清 retry，本次解锁会伪造一次 dirty 唤醒。
     */
    RequireQuietWriteQueries(fx, counters, 1);

    /*
     * 真实竞争：holder 持锁期间泵 trylock 失败登记 retry；交接恰一次消费。
     * 基线在种子提交完成后取（outcome.seed_dirty_baseline）：归属窗口不含
     * 种子自身的提交唤醒。
     */
    std::thread::id holder_id;
    ArmWriteHooks(fx.engine, busy_counters, nullptr);
    std::atomic<int> probe_error{-1};
    auto outcome = RunContention(
        fx,
        busy_counters,
        [&] { probe_error.store(ProbeLastWriteError(fx.conn).value()); },
        holder_id,
        &counters.dirty_wake);
    BOOST_REQUIRE_EQUAL(probe_error.load(), 0);
    BOOST_REQUIRE(outcome.busy_in_window >= 1);

    /*
     * 交接 exchange 的唤醒恰一次：种子写在竞争前已提交、holder 是纯查询，
     * 除交接外无其它 MarkDirty 来源。
     */
    const int dirty_window = counters.dirty_wake.load() - outcome.seed_dirty_baseline;
    BOOST_REQUIRE_MESSAGE(dirty_window >= 1, "holder 解锁后未观测到交接唤醒");
    BOOST_REQUIRE_EQUAL(dirty_window, 1);

    /**
     * 交接后 retry 不粘连：放行线网让种子送达并安静后，纯查询仍无伪唤醒。
     */
    WireOpen();
    BOOST_REQUIRE(WaitPeerBytes(fx.peer, acc, 1064, kWait));
    BOOST_REQUIRE(acc == std::string(1000, 'u') + std::string(64, 'a'));
    RequireQuietWriteQueries(fx, counters, 2);

    /**
     * 交接后系统照常推进。
     */
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(500, 'v')));
    BOOST_REQUIRE(WaitPeerBytes(fx.peer, acc, 1564, kWait));
    BOOST_REQUIRE(acc == std::string(1000, 'u') + std::string(64, 'a') + std::string(500, 'v'));
    WireRelease();
}

/**
 * (1) 两次先后竞争：每次 holder 持锁窗口内都独立观测到 busy，
 * 最终数据全部送达、逐写恰一次终态。
 */
BOOST_AUTO_TEST_CASE(two_contentions_next_holder_claims)
{
    StartRuntime(2);
    ConnFixture fx;
    HookCounters counters;
    std::thread::id holder_id;
    ArmWriteHooks(fx.engine, counters, &holder_id);

    std::atomic<int> probe_error{-1};
    auto first =
        RunContention(fx, counters, [&] { probe_error.store(ProbeLastWriteError(fx.conn).value()); }, holder_id);
    BOOST_REQUIRE_EQUAL(probe_error.load(), 0);
    BOOST_REQUIRE(first.busy_in_window >= 1);
    const int busy_after_first = counters.try_lock_busy.load();

    auto second =
        RunContention(fx, counters, [&] { probe_error.store(ProbeLastWriteError(fx.conn).value()); }, holder_id);
    BOOST_REQUIRE_EQUAL(probe_error.load(), 0);
    BOOST_REQUIRE_MESSAGE(second.busy_in_window >= 1, "第二次竞争未观测到 busy（retry 未重新置位或锁未竞争）");
    BOOST_REQUIRE(counters.try_lock_busy.load() > busy_after_first);

    /**
     * 两次竞争后放行线网并提交数据：两颗种子与新写全部送达、逐写恰一次终态。
     */
    WireOpen();
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(3000, 'A')));
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(3000, 'B')));
    std::string acc;
    BOOST_REQUIRE(WaitPeerBytes(fx.peer, acc, 6128, kWait));
    BOOST_REQUIRE(acc == std::string(64, 'a') + std::string(64, 'a') + std::string(3000, 'A') + std::string(3000, 'B'));
    BOOST_REQUIRE(WaitUntil([&] { return fx.WriteCount() >= 4; }, kWait));
    const auto writes = fx.Writes();
    BOOST_REQUIRE_EQUAL(writes.size(), 4u);
    for (const auto& result : writes) {
        BOOST_REQUIRE(IsOk(result.error) && (result.sent == 64 || result.sent == 3000));
    }
    WireRelease();
    BOOST_TEST_MESSAGE("BUSY_TOTAL=" << counters.try_lock_busy.load() << " SENT=" << acc.size());
}

/**
 * (2) 各持锁出口的解锁均经过 retry-claim 点（AfterWriteUnlockBeforeRetry 在
 * 持锁线程触发），出口完成后系统继续推进。行：AsyncWrite / LastWriteError /
 * Close。CancelWrite 出口无法在协程线程上确定性地武装 thread_local 闸门
 * （worker 线程与其他协程共享，武装会误拦无关锁），其写锁路径行为由
 * co_write 的撤销用例覆盖；按 WriteGuard 单一收口，四者同走 _UnlockWrite。
 */
BOOST_AUTO_TEST_CASE(every_locked_exit_passes_retry_point)
{
    StartRuntime(2);
    enum class ExitKind { AsyncWriteOp, LastWriteErrorOp, CloseOp };

    const struct {
        const char* name;
        ExitKind kind;
    } specs[] = {
        {"AsyncWrite", ExitKind::AsyncWriteOp},
        {"LastWriteError", ExitKind::LastWriteErrorOp},
        {"Close", ExitKind::CloseOp},
    };

    for (const auto& spec : specs) {
        ConnFixture fx;
        HookCounters counters;
        std::thread::id holder_id;
        ArmWriteHooks(fx.engine, counters, &holder_id);

        std::atomic<int> op_error{0};
        auto outcome = RunContention(
            fx,
            counters,
            [&] {
                std::error_code error;
                switch (spec.kind) {
                case ExitKind::AsyncWriteOp:
                    error = fx.conn->AsyncWrite(std::string(64, 'a'));
                    break;
                case ExitKind::LastWriteErrorOp:
                    error = fx.conn->LastWriteError(nullptr);
                    break;
                case ExitKind::CloseOp:
                    error = fx.conn->Close(kOpCanceled);
                    break;
                }
                op_error.store(error.value());
            },
            holder_id);

        BOOST_REQUIRE_MESSAGE(outcome.busy_in_window >= 1, std::string(spec.name) + ": 窗口内未观测到 busy");
        BOOST_REQUIRE_MESSAGE(
            WaitUntil([&] { return counters.unlock_on_holder.load() >= 1; }, kWait),
            std::string(spec.name) + ": 持锁出口的解锁未经过 retry-claim 点");
        BOOST_REQUIRE_EQUAL(counters.unlock_on_holder.load(), 1);
        BOOST_REQUIRE(outcome.op_done);
        BOOST_REQUIRE_EQUAL(op_error.load(), 0);

        if (spec.kind == ExitKind::CloseOp) {

            /**
             * 关闭行为完成：拒绝新写、到达关闭终态、OnClose 恰一次。
             */
            BOOST_REQUIRE(
                fx.conn->AsyncWrite(std::string(1, 'x')) == bbt::infra::net::make_error_code(NetErrc::Closed));
            BOOST_REQUIRE_MESSAGE(WaitUntil([&] { return fx.conn->Closed(); }, kWait), "未到达关闭终态");
            BOOST_REQUIRE_MESSAGE(WaitUntil([&] { return fx.handler->closed.load() == 1; }, kWait), "OnClose 未交付");
        } else {

            /**
             * 系统继续推进：种子、op 写（若有）与后续写全部送达，对端逐字节一致。
             */
            if (spec.kind == ExitKind::LastWriteErrorOp) {
                BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(64, 'a')));
            }
            WireOpen();
            BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(32, 'b')));
            std::string acc;
            BOOST_REQUIRE_MESSAGE(
                WaitPeerBytes(fx.peer, acc, 160, kWait), std::string(spec.name) + ": 出口后数据未送达");
            BOOST_REQUIRE(acc == std::string(64, 'a') + std::string(64, 'a') + std::string(32, 'b'));
            BOOST_REQUIRE(WaitUntil([&] { return fx.WriteCount() >= 3; }, kWait));
        }
        WireRelease();
        BOOST_TEST_MESSAGE("EXIT=" << spec.name << " BUSY=" << outcome.busy_in_window);
    }
}

/**
 * 析构 release promise 同样放行 owner，钩子不借用测试栈。
 */
struct RoundPause {
    std::promise<void> release;
    std::future<void> entered;

    explicit RoundPause(Engine& engine)
    {
        auto event = std::make_shared<std::promise<void>>();
        entered = event->get_future();
        EngineTestAccess::ArmHook(
            engine,
            HookPoint::BetweenWriteRounds,
            [event, resume = release.get_future().share()] {
                event->set_value();
                resume.wait();
            },
            true);
    }
};

/**
 * (3) 轮间撤销：撤销尚未发送的写，n=0 为终值，且与对端实收一致（一字节未收）。
 */
BOOST_AUTO_TEST_CASE(cancel_between_rounds_terminal_zero)
{
    StartRuntime(2);
    ConnFixture fx;

    /**
     * 全部接纳后才放行，限制每次 sendmsg 的长度。
     */
    WireReset(fx.fd, 0, 3000);
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(3000, 'A')));
    bbt_net_test::CancelTarget target;
    auto registered = bbt_net_test::ObserveRegistration(fx.engine, HookPoint::AfterWriteRegistered);
    auto write = StartCo(target.Protect([conn = fx.conn] {
        TcpConnectionHandle co_conn{conn};
        return co_conn.CoWrite(std::string(3000, 'B'), Until(3000ms));
    }));
    BOOST_REQUIRE(registered.wait_for(5s) == std::future_status::ready);

    /**
     * 捕获证明 W2 已接纳后，W3 才入队：账本顺序 W1/W2/W3。
     */
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(3000, 'C')));

    RoundPause pause(fx.engine);
    WireOpen();
    BOOST_REQUIRE(pause.entered.wait_for(kWait) == std::future_status::ready);
    BOOST_REQUIRE_EQUAL(g_wire_bytes.load(), 3000u);
    target.RequestCancel();
    const auto report = Take(write);
    BOOST_REQUIRE_EQUAL(std::get<0>(report), 0u);
    BOOST_REQUIRE(std::get<1>(report) == kOpCanceled);

    /**
     * 放行线网：对端只有 W1+W3，W2 一字节也不出现。
     */
    pause.release.set_value();
    std::string acc;
    BOOST_REQUIRE(WaitPeerBytes(fx.peer, acc, 6000, kWait));
    BOOST_REQUIRE(acc == std::string(3000, 'A') + std::string(3000, 'C'));

    /**
     * 逐写终态恰一次：W1/W3 全量成功，W2 整段撤销。
     */
    BOOST_REQUIRE(WaitUntil([&] { return fx.WriteCount() >= 3; }, kWait));
    const auto writes = fx.Writes();
    BOOST_REQUIRE_EQUAL(writes.size(), 3u);
    bool w1_ok = false, w2_revoked = false, w3_ok = false;
    for (const auto& result : writes) {
        if (result.sent == 3000 && IsOk(result.error)) {
            if (!w1_ok) {
                w1_ok = true;
            } else {
                w3_ok = true;
            }
        }
        if (result.sent == 0 && IsCanceled(result.error)) {
            w2_revoked = true;
        }
    }
    BOOST_REQUIRE(w1_ok && w2_revoked && w3_ok);
    WireRelease();
    BOOST_TEST_MESSAGE("SENT=" << acc.size() << " TERMINALS=" << writes.size());
}

/**
 * (3) 部分发送后的撤销：n 为已发前缀终值（1000），与对端实收一致；
 * 剩余后缀被撤出，不再下发。
 */
BOOST_AUTO_TEST_CASE(cancel_partial_sent_terminal_prefix)
{
    StartRuntime(2);
    ConnFixture fx;

    /**
     * 全部接纳后才放行，限制每次 sendmsg 的长度。
     */
    WireReset(fx.fd, 0, 1000);
    bbt_net_test::CancelTarget target;
    auto registered = bbt_net_test::ObserveRegistration(fx.engine, HookPoint::AfterWriteRegistered);
    auto write = StartCo(target.Protect([conn = fx.conn] {
        TcpConnectionHandle co_conn{conn};
        return co_conn.CoWrite(std::string(3000, 'A'), Until(3000ms));
    }));
    BOOST_REQUIRE(registered.wait_for(5s) == std::future_status::ready);

    /**
     * 捕获证明 W1 已接纳后，W2 才入队：账本顺序 W1/W2。
     */
    BOOST_REQUIRE(!fx.conn->AsyncWrite(std::string(3000, 'B')));

    RoundPause pause(fx.engine);
    WireOpen();
    BOOST_REQUIRE(pause.entered.wait_for(kWait) == std::future_status::ready);
    BOOST_REQUIRE_EQUAL(g_wire_bytes.load(), 1000u);
    target.RequestCancel();
    const auto report = Take(write);
    BOOST_REQUIRE_EQUAL(std::get<0>(report), 1000u);
    BOOST_REQUIRE(std::get<1>(report) == kOpCanceled);

    /**
     * 放行线网：对端恰为 W1 前缀 1000 + W2 全量 3000，W1 后缀不下发。
     */
    pause.release.set_value();
    std::string acc;
    BOOST_REQUIRE(WaitPeerBytes(fx.peer, acc, 4000, kWait));
    BOOST_REQUIRE(acc == std::string(1000, 'A') + std::string(3000, 'B'));

    BOOST_REQUIRE(WaitUntil([&] { return fx.WriteCount() >= 2; }, kWait));
    const auto writes = fx.Writes();
    BOOST_REQUIRE_EQUAL(writes.size(), 2u);
    bool prefix_revoked = false, w2_ok = false;
    for (const auto& result : writes) {
        if (result.sent == 1000 && IsCanceled(result.error)) {
            prefix_revoked = true;
        }
        if (result.sent == 3000 && IsOk(result.error)) {
            w2_ok = true;
        }
    }
    BOOST_REQUIRE(prefix_revoked && w2_ok);
    WireRelease();
    BOOST_TEST_MESSAGE("SENT=" << acc.size() << " TERMINALS=" << writes.size());
}

/**
 * (4) 轮数/字节预算与 fairness：单次调用上限制造同一泵调用内的多轮迭代
 * （BetweenWriteRounds 真实触发），大数据最终完整送达且逐字节一致；同 owner
 * 第二连接的写不被大写卡死。
 */
BOOST_AUTO_TEST_CASE(rounds_byte_budget_and_fairness)
{
    StartRuntime(2);
    ConnFixture fx;
    HookCounters counters;
    EngineTestAccess::ArmHook(
        fx.engine, HookPoint::BetweenWriteRounds, [&counters] { counters.rounds.fetch_add(1); }, false);

    /**
     * 单次 sendmsg 最多 16 KiB：200 KiB 大写必须跨多次调用与多轮预算。
     */
    WireReset(fx.fd, 1 << 22, 16 * 1024);

    /* 同 owner 第二连接（fairness 对照）。 */
    bool ok = false;
    std::vector<Address> addresses;
    BOOST_REQUIRE(!fx.engine.LocalAddresses(addresses));
    NativeSocket peer_b = ConnectClient(addresses[0], ok);
    BOOST_REQUIRE(ok);
    BOOST_REQUIRE(WaitUntil([&] { return fx.handler->accepted.load() >= 2; }, kWait));
    std::shared_ptr<Connection> conn_b;
    {
        std::lock_guard<std::mutex> lock(fx.handler->mutex);
        conn_b = fx.handler->stored;
    }
    BOOST_REQUIRE(conn_b && conn_b != fx.conn);

    /* 大写与小写同时进行：小写在大写完成前或同时完成，双方都不被卡死。 */
    const std::size_t big_size = 200 * 1024;
    auto big = StartCo([&] {
        TcpConnectionHandle co_conn{fx.conn};
        return co_conn.CoWrite(std::string(big_size, 'x'), Until(3000ms));
    });
    BOOST_REQUIRE(!conn_b->AsyncWrite(std::string(4096, 's')));

    std::string acc_b;
    BOOST_REQUIRE_MESSAGE(WaitPeerBytes(peer_b, acc_b, 4096, kWait), "第二连接的写被大写卡死");
    BOOST_REQUIRE(acc_b == std::string(4096, 's'));

    const auto report = Take(big);
    BOOST_REQUIRE_EQUAL(std::get<0>(report), big_size);
    BOOST_REQUIRE(!std::get<1>(report));
    std::string acc;
    BOOST_REQUIRE(WaitPeerBytes(fx.peer, acc, big_size, kWait));
    BOOST_REQUIRE(acc == std::string(big_size, 'x'));

    /**
     * 多轮迭代证据：预算受限下泵确实进入后续轮。
     */
    BOOST_REQUIRE_MESSAGE(counters.rounds.load() >= 1, "BetweenWriteRounds 未触发，预算证据不成立");

    /**
     * 终态逐写恰一次。
     */
    BOOST_REQUIRE(WaitUntil([&] { return fx.WriteCount() >= 2; }, kWait));
    const auto writes = fx.Writes();
    BOOST_REQUIRE_EQUAL(writes.size(), 2u);
    bool big_ok = false, small_ok = false;
    for (const auto& result : writes) {
        if (result.sent == big_size && IsOk(result.error)) {
            big_ok = true;
        }
        if (result.sent == 4096 && IsOk(result.error)) {
            small_ok = true;
        }
    }
    BOOST_REQUIRE(big_ok && small_ok);
    WireRelease();
    (void)peer_b.Close();
    BOOST_TEST_MESSAGE("ROUNDS=" << counters.rounds.load() << " BIG=" << big_size << " BOTH_COMPLETE=1");
}

BOOST_AUTO_TEST_SUITE_END()

/* ======================================================================
 * (5) 选择器 counts 复用：并发 connect 安全（Engine 层，真实 loopback）。
 * 多客户端并发建连，每条 connect 必被分配到有效 owner 并被完整计入，
 * 不崩溃、不丢连接。算法层面的“复用后结果与改前一致”由
 * Test_net_primitives load_balancing 组的纯单元测试覆盖。
 * ====================================================================== */

BOOST_AUTO_TEST_SUITE(net_s7_concurrent_connect)

BOOST_AUTO_TEST_CASE(concurrent_connects_all_accounted)
{
    StartRuntime(2);
    auto handler = std::make_shared<StoreHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    BOOST_REQUIRE_MESSAGE(
        WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, kWait), "engine 未进入 Running");
    std::vector<Address> addresses;
    BOOST_REQUIRE(!engine.LocalAddresses(addresses) && !addresses.empty());

    const int n = 8;
    std::atomic<int> connected{0};
    std::vector<std::thread> threads;
    threads.reserve(n);
    for (int i = 0; i < n; ++i) {
        threads.emplace_back([&] {
            bool ok = false;
            NativeSocket client = ConnectClient(addresses[0], ok);
            if (ok) {
                connected.fetch_add(1);
            }
            (void)client.Close();
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    BOOST_REQUIRE_MESSAGE(
        WaitUntil([&] { return handler->accepted.load() == n; }, kWait), "并发 connect 未全部被 accept");
    BOOST_CHECK_EQUAL(EngineTestAccess::ConnectionCount(engine), n);
    BOOST_CHECK_EQUAL(connected.load(), n);
    runner.CloseAndJoin();
}

BOOST_AUTO_TEST_SUITE_END()

bool init_unit_test()
{
    return true;
}

int main(int argc, char* argv[])
{
    const int code = boost::unit_test::unit_test_main(&init_unit_test, argc, argv);
    std::cout.flush();
    std::cerr.flush();
    int final_code = code;
    if (std::fflush(nullptr) != 0 || std::ferror(stdout) != 0 || std::ferror(stderr) != 0) {
        if (final_code == 0) {
            final_code = 1;
        }
    }
    std::_Exit(final_code);
}
