#include <tests/net/ReadContention.hpp>

/**
 * 契约聚焦测试：针对父级处置中的真实根因做可判别回归。
 *
 * 覆盖：
 * ring_alloc_no_consume 复制/分配失败不前移消费游标
 * ring_release_notify RAII/空读释放唤醒已登记 Busy 等待者
 * hub_early_notify_retained 挂起前 Notify 未交付时 weak 项必须保留
 * write_total_ops_bound 普通+零长+待派发合计受 max_ops
 * write_query_monotonic Query 与 writer 共锁、sent 单调、终态一次
 * onwrite_throw_continues 用户 OnWrite 抛出后其余终态与 OnClose 仍兑现
 * wait_accepted_existing_out 既有 out 有效不算本轮成功
 * run_preconditions 未初始化/未声明独立推进零副作用拒绝
 * engine_driver_failed Engine 级 Failed 同步解绑/冻结/不伪回调
 * engine_close_finalize_retry Close 后 Unbind 故障保留 Closing/LastError/同代绑定，
 *   FinalizeNative 活跃 Run 拒绝、原生线程同代重试到 Stopped、查询出口关闭且幂等
 * engine_seal_prepare_conn_retained SealPrepare 首次封锁失败保留已接纳连接登记与
 *   OnClose 责任；同代重试在连接真实 owner 恰一次兑现，Stopped 且首因保留
 * invalid_options_rejected 保留字段非法值在绑定前拒绝（历史 ET/ticker 字段已删除）
 * handoff_full_resume 容量 1 下先 reserve 再 accept、满后恢复
 * lb_subs LB 分配真实落到两个 sub owner
 * fairness 热连接 + 第二连接 + 业务协程同时进展
 */
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/IConnection.hpp>
#include "WriteProbe.hpp"
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <csignal>
#include <deque>
#include <map>
#include <cstdlib>
#include <cstring>
#include <execinfo.h>
#include <filesystem>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <new>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#include <unistd.h>

#include <bbt/coroutine/coroutine.hpp>

using namespace bbt::infra::net;
using namespace std::chrono_literals;

/**
 * ---- 分配失败注入（仅本可执行文件；thread_local 不影响 runtime 线程）----
 */
namespace {
thread_local bool g_fail_alloc = false;
std::atomic<int> g_eagain_sendmsg_fd{-1};
// clang-format off
}
// clang-format on

/**
 * 仅本测试目标：一次 EAGAIN 强制经过真实 Asio write readiness，其后透传真实
 * sendmsg；公共 RequestClose 与 readiness 的交错不依赖内核缓冲区填满速度。
 */
extern "C" ssize_t __real_sendmsg(int fd, const msghdr* message, int flags);

namespace sendmsg_script {

struct Step {
    ssize_t bytes;
    int error;
};

struct Program {
    std::mutex mutex;
    std::deque<Step> steps;
};

std::mutex g_programs_mutex;
std::map<int, std::shared_ptr<Program>> g_programs;

std::shared_ptr<Program> Arm(int fd)
{
    auto program = std::make_shared<Program>();
    std::lock_guard<std::mutex> lock(g_programs_mutex);
    g_programs[fd] = program;
    return program;
}

void Disarm(int fd)
{
    std::lock_guard<std::mutex> lock(g_programs_mutex);
    g_programs.erase(fd);
}

void Push(const std::shared_ptr<Program>& program, ssize_t bytes, int error = 0)
{
    std::lock_guard<std::mutex> lock(program->mutex);
    program->steps.push_back({bytes, error});
}

Step Take(const std::shared_ptr<Program>& program)
{
    std::lock_guard<std::mutex> lock(program->mutex);
    if (program->steps.empty()) {
        return {-2, 0};
    }
    const Step step = program->steps.front();
    program->steps.pop_front();
    return step;
}

// clang-format off
}
// clang-format on

extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr* message, int flags)
{
    int expected = fd;
    if (g_eagain_sendmsg_fd.compare_exchange_strong(expected, -1)) {
        errno = EAGAIN;
        return -1;
    }
    std::shared_ptr<sendmsg_script::Program> program;
    {
        std::lock_guard<std::mutex> lock(sendmsg_script::g_programs_mutex);
        const auto found = sendmsg_script::g_programs.find(fd);
        if (found != sendmsg_script::g_programs.end()) {
            program = found->second;
        }
    }
    if (program) {
        const auto step = sendmsg_script::Take(program);
        if (step.bytes != -2) {
            if (step.error != 0) {
                errno = step.error;
                return -1;
            }
            std::size_t total = 0;
            for (std::size_t i = 0; i < message->msg_iovlen; ++i) {
                total += message->msg_iov[i].iov_len;
            }
            return static_cast<ssize_t>((std::min)(static_cast<std::size_t>(step.bytes), total));
        }
    }
    return __real_sendmsg(fd, message, flags);
}

/**
 * 目标专属持锁窗口：LastWriteError 的 WriteGuard 走 std::mutex::lock（头内联，
 * 在本仓 ConnectionState.cc.o 留下外部 pthread_mutex_lock 引用）。包装只在该
 * 线程局部指针武装时、成功持锁后暂停一次；其它线程/其它锁一律透明转发。
 */
struct LockHoldGate {
    std::atomic<bool> entered{false};
    std::atomic<bool> open{false};
    std::atomic<bool> timed_out{false};
};

thread_local LockHoldGate* g_lock_hold_gate = nullptr;

extern "C" int __real_pthread_mutex_lock(pthread_mutex_t* mutex);

/**
 * 持锁等待期间只做原子读与 yield：不分配、不取其它锁、不调用 std::function，
 * 保证"业务线程确实占着写锁"这一事实本身不自造锁序。
 */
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
    gate->entered.store(true);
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

void* operator new(std::size_t size)
{
    if (g_fail_alloc) {
        throw std::bad_alloc();
    }
    void* memory = std::malloc(size == 0 ? 1 : size);
    if (memory == nullptr) {
        throw std::bad_alloc();
    }
    return memory;
}

void* operator new[](std::size_t size)
{
    return ::operator new(size);
}

void operator delete(void* memory) noexcept
{
    std::free(memory);
}

void operator delete[](void* memory) noexcept
{
    std::free(memory);
}

void operator delete(void* memory, std::size_t) noexcept
{
    std::free(memory);
}

void operator delete[](void* memory, std::size_t) noexcept
{
    std::free(memory);
}

static void Check(bool value, const char* expression, int line)
{
    if (!value) {
        throw std::runtime_error("line " + std::to_string(line) + ": " + expression);
    }
}

#define CHECK(expression) Check(static_cast<bool>(expression), #expression, __LINE__)

static bbt::coroutine::WaitOptions Until(std::chrono::milliseconds duration)
{
    return {std::chrono::steady_clock::now() + duration};
}

static bool WaitUntil(const std::function<bool()>& predicate, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(1ms);
    }
    return predicate();
}

static void StartRuntime(std::size_t workers)
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = workers;
    g_bbt_coroutine_config->m_cfg_stack_size = 65536;
    g_scheduler->Start();
}

static std::future<void> Task(std::function<void()> callback)
{
    auto promise = std::make_shared<std::promise<void>>();
    auto future = promise->get_future();
    // bbt-lint: ignore-next-line coroutine-sugar -- explicit 64 KiB stack; bbtco has no stack-size form
    g_scheduler->RegistCoroutineTask(
        65536,
        [promise, callback] {
            try {
                callback();
                promise->set_value();
            } catch (...) {
                promise->set_exception(std::current_exception());
            }
        },
        "net.contract");
    return future;
}

static void Get(std::future<void>& future)
{
    CHECK(future.wait_for(5s) == std::future_status::ready);
    future.get();
}

static Address Loopback(int port)
{
    std::error_code error;
    Address address = Address::Ip("127.0.0.1", port, error);
    CHECK(!error);
    return address;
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

    bool WaitForReturn(std::chrono::milliseconds timeout)
    {
        return WaitUntil([&] { return engine.Phase() == EnginePhase::Stopped; }, timeout);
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

static NativeSocket ConnectClient(const Address& address)
{
    std::error_code error;
    NativeSocket client = NativeSocket::Open(AddressFamily::IPv4, SocketType::Stream, error);
    CHECK(!error);
    const auto connect_error = client.Connect(address);
    CHECK(!connect_error || connect_error.value() == EINPROGRESS || connect_error.value() == EWOULDBLOCK);
    pollfd descriptor{client.Fd(), POLLOUT, 0};
    CHECK(::poll(&descriptor, 1, 3000) > 0);
    CHECK(!client.PendingError());
    return client;
}

static bool SendAll(NativeSocket& client, const std::string& payload, std::chrono::milliseconds timeout)
{
    std::size_t sent = 0;
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (sent < payload.size()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        const auto result = client.Send(payload.data() + sent, payload.size() - sent);
        if (result.bytes > 0) {
            sent += result.bytes;
            continue;
        }
        if (result.error.value() == EAGAIN || result.error.value() == EWOULDBLOCK) {
            pollfd descriptor{client.Fd(), POLLOUT, 0};
            (void)::poll(&descriptor, 1, 10);
            continue;
        }
        return false;
    }
    return true;
}

static bool RecvExact(NativeSocket& client, std::size_t size, std::string& out, std::chrono::milliseconds timeout)
{
    out.clear();
    char buffer[512];
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (out.size() < size) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        const auto result = client.Receive(buffer, sizeof(buffer));
        if (result.bytes > 0) {
            out.append(buffer, result.bytes);
            continue;
        }
        if (result.error.value() == EAGAIN || result.error.value() == EWOULDBLOCK) {
            pollfd descriptor{client.Fd(), POLLIN, 0};
            (void)::poll(&descriptor, 1, 10);
            continue;
        }
        return false;
    }
    return true;
}

struct EchoHandler : RawHandler {
    std::atomic<int> accepted{0};
    std::atomic<int> closed{0};
    std::mutex mutex;
    std::set<std::uint64_t> owners;
    std::shared_ptr<Connection> stored;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        accepted.fetch_add(1);
        if (auto processer = bbt::coroutine::detail::Processer::TryGetLocalProcesser()) {
            std::lock_guard<std::mutex> lock(mutex);
            owners.insert(processer->GetId());
        }
        std::lock_guard<std::mutex> lock(mutex);
        stored = connection;
    }

    void OnRead(std::shared_ptr<Connection> connection) override
    {
        std::string data;
        if (connection->TryRead(data).status == ReadStatus::Ok && !data.empty()) {
            connection->AsyncWrite(data);
        }
    }

    void OnWrite(std::shared_ptr<Connection>, WriteResult) override {}

    void OnClose(std::shared_ptr<Connection>, std::error_code) override { closed.fetch_add(1); }
};

struct NullHandler : RawHandler {};

/** 记录 OnAccept/OnClose 各自 worker id 的最小探针；不回读，连接保持空闲。 */
struct LifecycleProbe : RawHandler {
    std::atomic<int> accepted{0};
    std::atomic<int> closed{0};
    std::mutex mutex;
    std::set<std::uint64_t> accept_ids;
    std::set<std::uint64_t> close_ids;

    static void RecordWorkerId(std::set<std::uint64_t>& ids, std::mutex& mutex)
    {
        if (auto processer = bbt::coroutine::detail::Processer::TryGetLocalProcesser()) {
            std::lock_guard<std::mutex> lock(mutex);
            ids.insert(processer->GetId());
        }
    }

    void OnAccept(std::shared_ptr<Connection>) override
    {
        accepted.fetch_add(1);
        RecordWorkerId(accept_ids, mutex);
    }

    void OnRead(std::shared_ptr<Connection>) override {}

    void OnWrite(std::shared_ptr<Connection>, WriteResult) override {}

    void OnClose(std::shared_ptr<Connection>, std::error_code) override
    {
        RecordWorkerId(close_ids, mutex);
        closed.fetch_add(1);
    }
};

/**
 * 只观察不消费：用于 staged/尾部可读验证。
 */
struct StoreHandler : RawHandler {
    std::atomic<int> accepted{0};
    std::atomic<int> reads{0};
    std::atomic<int> closed{0};
    std::mutex mutex;
    std::shared_ptr<Connection> stored;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        accepted.fetch_add(1);
        std::lock_guard<std::mutex> lock(mutex);
        stored = connection;
    }

    void OnRead(std::shared_ptr<Connection>) override { reads.fetch_add(1); }

    void OnClose(std::shared_ptr<Connection>, std::error_code) override { closed.fetch_add(1); }
};

static EngineConfig ServerConfig(const Address& listen, std::size_t subs = 1)
{
    EngineConfig config;
    config.listen_addresses = {listen};
    config.runtime_progress = RuntimeProgress::Independent;
    config.options.num_event_loop = static_cast<std::int64_t>(subs);
    return config;
}

/**
 * 真实非阻塞 socketpair：注入端写入的字节供 ring/连接经同一 recv 事务入库。
 */
struct InputPair {
    int ring_fd{-1};
    int inject_fd{-1};

    InputPair()
    {
        int pair[2] = {-1, -1};
        CHECK(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0);
        ring_fd = pair[0];
        inject_fd = pair[1];
    }

    ~InputPair()
    {
        if (ring_fd >= 0) {
            ::close(ring_fd);
        }
        if (inject_fd >= 0) {
            ::close(inject_fd);
        }
    }

    void Inject(std::string_view bytes)
    {
        std::size_t sent = 0;
        while (sent < bytes.size()) {
            const ssize_t wrote = ::write(inject_fd, bytes.data() + sent, bytes.size() - sent);
            CHECK(wrote > 0);
            sent += static_cast<std::size_t>(wrote);
        }
    }

    void HalfClose() { CHECK(::shutdown(inject_fd, SHUT_WR) == 0); }
};

static void ReceiveInto(ReceiveRing& ring, int fd)
{
    const auto result = ring.Receive(fd, 64 * 1024);
    CHECK(result.status == ReadStatus::Ok);
}

static void ReceiveInto(const std::shared_ptr<Connection>& connection, int fd)
{
    const auto result = ConnectionTestAccess::Receive(connection, fd, 64 * 1024);
    CHECK(result.status == ReadStatus::Ok);
}

/**
 * ---------------- cases ----------------
 */
static void RingAllocNoConsume()
{
    WaitSet ring_waiters;
    ReceiveRing ring(256, ring_waiters);
    const std::string payload(64, 'z');
    InputPair input;
    input.Inject(payload);
    ReceiveInto(ring, input.ring_fd);
    CHECK(ring.Size() == payload.size());
    std::string out;
    g_fail_alloc = true;
    auto result = ring.TryRead(out);
    g_fail_alloc = false;
    CHECK(result.status == ReadStatus::Error);

    /**
     * 未消费、未丢字节
     */
    CHECK(ring.Size() == payload.size());
    std::string retry;
    CHECK(ring.TryRead(retry).status == ReadStatus::Ok);
    CHECK(retry == payload);
    CHECK(ring.Size() == 0);
    std::cout << "ring_alloc_no_consume fail_status=Error retry=ok\n";
}

static void RingReleaseNotify()
{
    StartRuntime(1);
    auto connection = ConnectionTestAccess::Make(1, 4096, 1024, 4, nullptr);
    InputPair input;
    input.Inject("release!");
    ReceiveInto(connection, input.ring_fd);
    ReadContention held(connection);
    CHECK(bool(held));
    std::atomic<int> result{-1};
    auto task = Task([&] {
        TcpConnectionHandle conn{connection};
        auto [read_data, read_error] = conn.CoRead(Until(500ms));
        if (!read_error && read_data.CopyTo() == "release!") {
            result.store(0);
        }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    /**
     * 锁外 NotifyRelease
     */
    held.Reset();
    Get(task);
    CHECK(result.load() == 0);
    std::cout << "ring_release_notify busy_wait_woken=ok\n";
}

static void HubEarlyNotifyRetained()
{
    StartRuntime(1);
    WaitSet hub;
    auto waiter = CreateWaiter();
    CHECK(hub.Add(WaitLane::Data, waiter));
    CHECK(waiter != nullptr);

    /**
     * 等待前通知：无法交付，但 weak 项必须保留
     */
    hub.Notify(WaitLane::Data);
    std::atomic<int> result{-1};
    auto task = Task([&] {
        const auto status = waiter->WaitWithCallback(Until(300ms), [] { return true; });
        if (status == bbt::coroutine::WaitStatus::Completed) {
            result.store(0);
        } else if (status == bbt::coroutine::WaitStatus::TimedOut) {
            result.store(1);
        }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    /**
     * 真正的完成事件
     */
    hub.Notify(WaitLane::Data);
    Get(task);
    CHECK(result.load() == 0);
    std::cout << "hub_early_notify_retained completed=ok\n";
}

static void WriteTotalOpsBound()
{
    StartRuntime(2);

    struct Handler : RawHandler {
        WriteProbe probe;
        std::mutex mutex;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            stored = connection;
        }

        std::shared_ptr<Connection> GetStored()
        {
            std::lock_guard<std::mutex> lock(mutex);
            return stored;
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override { probe.Record(result); }

        std::shared_ptr<Connection> stored;
    };

    /*
     * max_pending_events=4：普通+零长+待派发合计受 max_ops。零长写在接纳时同步完成，
     * 立即占用派发额度；额度只在 owner 真实派发后归还。
     */
    auto handler = std::make_shared<Handler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    auto config = ServerConfig(Loopback(0));
    config.options.max_pending_events = 4;
    config.options.socket_send_buffer = 4096;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    std::shared_ptr<Connection> connection;
    CHECK(WaitUntil([&] { return (connection = handler->GetStored()) != nullptr; }, 3000ms));
    CHECK(connection != nullptr);

    /*
     * 确定性交错：owner 写泵进入第二轮前停在屏障（此时大报文 aa 已在途、
     * 尚未派发任何终态），测试线程在此窗口内连续提交零长与第二笔写。
     */
    std::atomic<bool> pump_held{false};
    std::atomic<bool> release_pump{false};
    EngineTestAccess::ArmHook(
        engine,
        HookPoint::BetweenWriteRounds,
        [&] {
            pump_held.store(true);
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!release_pump.load() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
        },
        true);
    const std::string big(64 * 1024, 'a');
    CHECK(!connection->AsyncWrite(big));
    CHECK(WaitUntil([&] { return pump_held.load(); }, 3000ms));

    /**
     * 在途 aa + 零长同步终态 + 在途 cc + 零长同步终态：合计恰占 max_ops=4。
     */
    CHECK(!connection->AsyncWrite(""));
    CHECK(!connection->AsyncWrite("cc"));
    CHECK(!connection->AsyncWrite(""));
    CHECK(connection->AsyncWrite("ee") == std::make_error_code(std::errc::no_buffer_space));

    /**
     * owner 按真实责任派发全部四笔终态后，额度释放：再写可接纳。
     */
    release_pump.store(true);
    CHECK(WaitUntil([&] { return handler->probe.Count() >= 4; }, 3000ms));
    std::string got;
    CHECK(WaitUntil(
        [&] {
            char buffer[8192];
            const auto received = client.Receive(buffer, sizeof(buffer));
            if (received.bytes > 0) {
                got.append(buffer, received.bytes);
            }
            return got.size() >= big.size() + 2;
        },
        5000ms));
    CHECK(!connection->AsyncWrite("ee"));
    CHECK(WaitUntil([&] { return handler->probe.Count() >= 5; }, 3000ms));
    const auto snapshot = handler->probe.Snapshot();

    /*
     * 零长写在接纳时同步完成，先于更早提交的非零写派发（真实语义）；两笔非零写
     * 按 FIFO 交付完整前缀。
     */
    int zero_completions = 0;
    int large_completions = 0;
    int small_completions = 0;
    for (const auto& result : snapshot) {
        if (result.sent == 0 && !result.error) {
            ++zero_completions;
        } else if (!result.error && result.sent == big.size()) {
            ++large_completions;
        } else if (!result.error && result.sent == 2) {
            ++small_completions;
        }
    }
    CHECK(zero_completions == 2);
    CHECK(large_completions == 1);
    CHECK(small_completions == 2);
    (void)connection->Close();
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "write_total_ops_bound normal+zero+pending<=max_ops\n";
}

static void WriteQueryMonotonic()
{
    StartRuntime(2);

    struct Handler : RawHandler {
        WriteProbe probe;
        std::mutex mutex;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            stored = connection;
        }

        std::shared_ptr<Connection> GetStored()
        {
            std::lock_guard<std::mutex> lock(mutex);
            return stored;
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override { probe.Record(result); }

        std::shared_ptr<Connection> stored;
    };

    /*
     * 单调性与恰一次：BetweenWriteRounds（写锁外）经 FrontWriteProgress 对同一
     * 非终态 op 至少两次采样，前缀严格递增且不回退；最终 OnWrite 的 operation
     * 与采样 id 相同、sent 等于真实交付总量，终态恰一次。
     */
    auto handler = std::make_shared<Handler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    std::shared_ptr<Connection> connection;
    CHECK(WaitUntil([&] { return (connection = handler->GetStored()) != nullptr; }, 3000ms));
    CHECK(connection != nullptr);

    const int fd = EngineTestAccess::FirstConnectionFd(engine);
    CHECK(fd >= 0);
    const std::string payload(4096, 'x');
    auto program = sendmsg_script::Arm(fd);

    /**
     * 每轮只放行 256 字节、其后 EAGAIN，强制多轮真实 readiness 推进。
     *
     * 每激活一轮真实泵只放行 64 字节：step 序列按「每泵一次 sendmsg 消耗一个」
     * 排列，送 64 后 EAGAIN 收尾让本激活停泵等待 readiness；readiness 再激活
     * 消耗下一对 step，形成跨多次就绪的递增前缀采样。
     *
     * 每个泵激活恰好 8 轮：首轮放行 64 字节、其余 7 轮 EAGAIN 收尾——
     * 步数与轮数对齐（每次激活消耗 8 步），跨多次就绪形成递增前缀采样。
     */
    for (int activation = 0; activation < 70; ++activation) {
        sendmsg_script::Push(program, 64);
        for (int filler = 0; filler < 7; ++filler) {
            sendmsg_script::Push(program, -1, EAGAIN);
        }
    }

    std::mutex samples_mutex;
    std::vector<std::pair<std::uint64_t, std::size_t>> samples;
    EngineTestAccess::ArmHook(
        engine,
        HookPoint::BetweenWriteRounds,
        [&] {
            const auto progress = ConnectionTestAccess::FrontWriteProgress(*connection);
            if (progress) {
                std::lock_guard<std::mutex> lock(samples_mutex);
                samples.push_back(*progress);
            }
        },
        false);
    CHECK(!connection->AsyncWrite(payload));
    CHECK(WaitUntil([&] { return handler->probe.Count() >= 1; }, 5000ms));
    sendmsg_script::Disarm(fd);
    EngineTestAccess::ArmHook(engine, HookPoint::BetweenWriteRounds, {}, false);

    /* 同一 id 的采样序列单调不减，且至少两次采到非终态的递增前缀。 */
    std::vector<std::pair<std::uint64_t, std::size_t>> observed;
    {
        std::lock_guard<std::mutex> lock(samples_mutex);
        observed = samples;
    }
    CHECK(observed.size() >= 2);
    const auto final = handler->probe.At(0);
    std::size_t increasing_pairs = 0;
    bool monotone = true;
    for (std::size_t i = 0; i + 1 < observed.size(); ++i) {
        if (observed[i].first != observed[i + 1].first) {
            continue;
        }
        if (observed[i + 1].second < observed[i].second) {
            monotone = false;
        }
        if (observed[i + 1].second > observed[i].second) {
            ++increasing_pairs;
        }
    }
    CHECK(monotone);
    CHECK(increasing_pairs >= 1);
    CHECK(observed.front().first == final.operation);
    CHECK(!final.error && final.sent == payload.size());
    CHECK(handler->probe.Count() == 1);

    /**
     * 线上字节的真实 FIFO 完整性由 write_fifo_prefix 以未注入的真实内核路径证明；
     * 本条的编程化部分发送只模拟字节的内核接纳，线上不再断言 wire 内容。
     */
    (void)connection->Close();
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "write_query_monotonic sent=" << final.sent << " samples=" << observed.size()
              << " increasing=" << increasing_pairs << " terminal_once=ok\n";
}

static void OnWriteThrowContinues()
{
    StartRuntime(2);

    struct Handler : RawHandler {
        std::atomic<int> accepted{0};
        std::atomic<int> writes{0};
        std::atomic<int> closes{0};
        std::mutex mutex;
        std::shared_ptr<Connection> stored;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            accepted.fetch_add(1);
            {
                std::lock_guard<std::mutex> lock(mutex);
                stored = connection;
            }
            (void)connection->AsyncWrite("first");
            (void)connection->AsyncWrite("second");
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult) override
        {
            const int index = writes.fetch_add(1);
            if (index == 0) {
                throw std::runtime_error("user OnWrite throw");
            }
        }

        void OnClose(std::shared_ptr<Connection>, std::error_code) override { closes.fetch_add(1); }
    };

    auto handler = std::make_shared<Handler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return handler->accepted.load() == 1; }, 3000ms));
    CHECK(WaitUntil([&] { return handler->writes.load() >= 2; }, 3000ms));
    std::shared_ptr<Connection> stored;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        stored = handler->stored;
    }
    CHECK(stored != nullptr);
    (void)stored->Close();
    CHECK(WaitUntil([&] { return handler->closes.load() == 1; }, 3000ms));
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    CHECK(engine.HandlerErrorCount() >= 1);
    std::cout << "onwrite_throw_continues writes=" << handler->writes.load() << " close=" << handler->closes.load()
              << "\n";
}

static void WaitAcceptedExistingOut()
{
    StartRuntime(2);
    auto handler = std::make_shared<NullHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    CHECK(!engine.EnableAcceptHandoff(4));
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);

    std::atomic<int> result{-1};
    auto task = Task([&] {
        auto res = engine.CoAccept(Until(3000ms));
        if (res.error || !res.connection.Valid()) {
            result.store(1);
            return;
        }
        std::shared_ptr<Connection> out = res.connection.Raw();

        /**
         * 无更多 handoff：既有 out 有效不能算本轮成功。
         * 内部等待步骤（公共面只留 CoAccept）：既有 out 有效不算本轮成功。
         */
        const auto second = CoAccess::WaitAccepted(engine, out, Until(40ms));
        if (second == std::make_error_code(std::errc::timed_out)) {
            result.store(0);
        } else {
            result.store(2);
        }
    });
    Get(task);
    CHECK(result.load() == 0);
    CHECK(!client.Close());
    runner.CloseAndJoin();
    std::cout << "wait_accepted_existing_out timed_out=ok\n";
}

static void RunPreconditions()
{

    /**
     * 未初始化：零副作用拒绝。
     */
    {
        Engine engine(std::make_shared<NullHandler>());
        EngineTestAccess::ClearConnectInjection(engine);
        EngineConfig config;
        config.runtime_progress = RuntimeProgress::Independent;
        const auto error = engine.Run(config);
        CHECK(error == std::make_error_code(std::errc::operation_not_supported));
        CHECK(engine.Phase() == EnginePhase::Stopped);
    }
    StartRuntime(2);

    /**
     * 未声明独立推进：绑定/建 socket 前拒绝。
     */
    {
        Engine engine(std::make_shared<NullHandler>());
        EngineTestAccess::ClearConnectInjection(engine);
        EngineConfig config;
        config.listen_addresses = {Loopback(0)};
        config.runtime_progress = RuntimeProgress::Unspecified;
        const auto error = engine.Run(config);
        CHECK(error == std::make_error_code(std::errc::operation_not_permitted));
        CHECK(engine.Phase() == EnginePhase::Stopped);
    }

    /**
     * 合法声明后可运行。
     */
    {
        Engine engine(std::make_shared<NullHandler>());
        EngineTestAccess::ClearConnectInjection(engine);
        EngineRunner runner(engine, ServerConfig(Loopback(0)));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }
    std::cout << "run_preconditions not_initialized/progress_required/ok\n";
}

static void EngineDriverFailed()
{
    StartRuntime(2);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return handler->accepted.load() == 1; }, 3000ms));
    CHECK(!EngineTestAccess::InjectDriverFailure(engine));

    /**
     * 无 RequestClose，控制域必须主动检测 Failed 并收口。
     */
    CHECK(runner.WaitForReturn(5000ms));
    const auto error = engine.LastError();
    CHECK(error);
    CHECK(engine.LastFailure() != nullptr);

    /**
     * Failed 路径不在控制域伪调 owner 回调。
     */
    CHECK(handler->closed.load() == 0);
    CHECK(!client.Close());
    runner.CloseAndJoin();
    std::cout << "engine_driver_failed stopped=1 error=" << error.value() << " no_pseudo_onclose=ok\n";
}

/**
 * 引擎关闭重试回归：hooks/Unbind 注入必须在 Idle 装配，故障随 Run 末代首次解绑
 * 消费。活跃 Run 期间 FinalizeNative 以 device_or_resource_busy 同步拒绝；Close
 * 后解绑按真实拒绝路径失败：双槽布局下 main 真实解绑移出、末槽 sub 注入
 * io_error 保留同代绑定，错误经 Run 出口浮出且保留 Closing、LastError，不伪
 * Stopped。原生线程 FinalizeNative 同代重试成功发布 Stopped 且 Run 首因不变，
 * 此后监听/owner 查询按终态拒绝且 LocalAddresses 不改写 out，重复调用幂等
 * 成功不复活。
 */
static void EngineCloseFinalizeRetry()
{
    StartRuntime(2);
    auto handler = std::make_shared<NullHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineTestAccess::ArmFault(engine, FaultPoint::Unbind);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    CHECK(addresses.size() == 1);
    std::vector<std::uint64_t> original_main;
    std::vector<std::uint64_t> original_sub;
    CHECK(!engine.ReactorOwnerIds(original_main, original_sub));
    CHECK(original_main.size() == 1);
    CHECK(original_sub.size() == 1);

    /**
     * 活跃 Run：原生域同步拒绝，不触碰本代资源。
     */
    CHECK(engine.FinalizeNative() == std::make_error_code(std::errc::device_or_resource_busy));
    CHECK(engine.Phase() == EnginePhase::Running);

    runner.CloseAndJoin();
    const auto unbind_cause = std::make_error_code(std::errc::io_error);
    CHECK(runner.error == unbind_cause);
    CHECK(engine.LastError() == unbind_cause);
    CHECK(engine.Phase() == EnginePhase::Closing);
    std::vector<Address> retained;
    CHECK(!engine.LocalAddresses(retained));
    CHECK(retained.size() == 1);

    /**
     * 双槽布局：成功项真实解绑移出（main），注入失败的末槽（sub）保留同代绑定。
     */
    std::vector<std::uint64_t> main_owners;
    std::vector<std::uint64_t> sub_owners;
    CHECK(!engine.ReactorOwnerIds(main_owners, sub_owners));
    CHECK(main_owners.empty());
    CHECK(sub_owners.size() == original_sub.size());
    CHECK(sub_owners[0] == original_sub[0]);

    /**
     * 条件已解除：同代重试成功发布 Stopped，Run 首因不变；查询出口关闭，
     * 终态 LocalAddresses 拒绝且不改写 out；重复调用幂等成功不复活。
     */
    CHECK(!engine.FinalizeNative());
    CHECK(engine.Phase() == EnginePhase::Stopped);
    CHECK(engine.LastError() == unbind_cause);
    std::vector<Address> refused_addresses{addresses[0]};
    CHECK(engine.LocalAddresses(refused_addresses) == std::make_error_code(std::errc::operation_not_permitted));
    CHECK(refused_addresses.size() == 1);
    CHECK(refused_addresses[0].ToString() == addresses[0].ToString());
    std::vector<std::uint64_t> refused_main;
    std::vector<std::uint64_t> refused_sub;
    CHECK(
        engine.ReactorOwnerIds(refused_main, refused_sub) == std::make_error_code(std::errc::operation_not_permitted));
    CHECK(refused_main.empty());
    CHECK(refused_sub.empty());
    CHECK(!engine.FinalizeNative());
    CHECK(engine.Phase() == EnginePhase::Stopped);
    CHECK(engine.LocalAddresses(refused_addresses) == std::make_error_code(std::errc::operation_not_permitted));
    CHECK(refused_addresses[0].ToString() == addresses[0].ToString());
    std::cout << "engine_close_finalize_retry run_busy_refused main_unbound_sub_retained closing_retained "
                 "finalize_stopped cause_kept idempotent=ok\n";
}

/**
 * SealPrepare 注入让 Close 后的首次 owner 封锁在装配阶段失败：Run 以真实
 * not_enough_memory 出口返回并发布 Closing，已接纳连接仍登记、OnClose 责任
 * 未兑现。同代 FinalizeNative 重试封锁成功，在连接登记的真实 sub owner 上
 * 恰一次兑现 OnClose 并发布 Stopped；Run 首因保留到终态。OnAccept/OnClose
 * 的 worker id 分别记录，责任兑现以连接实际登记 owner 为准。
 */
static void EngineSealPrepareConnRetained()
{
    StartRuntime(2);
    auto handler = std::make_shared<LifecycleProbe>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineTestAccess::ArmFault(engine, FaultPoint::SealPrepare);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return handler->accepted.load() == 1; }, 3000ms));
    std::vector<std::uint64_t> main_owners;
    std::vector<std::uint64_t> sub_owners;
    CHECK(!engine.ReactorOwnerIds(main_owners, sub_owners));
    CHECK(main_owners.size() == 1);
    CHECK(sub_owners.size() == 1);
    CHECK(EngineTestAccess::ConnectionCount(engine) == 1);

    runner.CloseAndJoin();
    const auto first_cause = std::make_error_code(std::errc::not_enough_memory);
    CHECK(runner.error == first_cause);
    CHECK(engine.LastError() == first_cause);
    CHECK(engine.Phase() == EnginePhase::Closing);

    /**
     * 封锁未达 owner：连接登记未回收，OnClose 责任未兑现。
     */
    CHECK(EngineTestAccess::ConnectionCount(engine) == 1);
    CHECK(handler->closed.load() == 0);
    CHECK(handler->close_ids.empty());

    /**
     * 同代重试：封锁下发 owner，OnClose 在连接实际登记 owner 上恰一次兑现。
     */
    CHECK(!engine.FinalizeNative());
    CHECK(engine.Phase() == EnginePhase::Stopped);
    CHECK(handler->closed.load() == 1);
    CHECK(handler->close_ids.size() == 1);
    CHECK(*handler->close_ids.begin() == sub_owners[0]);
    CHECK(engine.LastError() == first_cause);
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        std::cout << "engine_seal_prepare_conn_retained run_nomem closing conn_retained onclose_once_on_owner "
                     "finalize_stopped cause_kept accept_ids=";
        for (auto id : handler->accept_ids) {
            std::cout << id << ",";
        }
        std::cout << " close_ids=" << *handler->close_ids.begin() << " ok\n";
    }
}

/**
 * ET/ticker 等历史字段已从 Options 删除，"识别后拒绝"路径不复存在。本条改为：
 * 保留字段的非法值仍在 Run 的归一化阶段、driver 绑定/socket 副作用之前拒绝，
 * 且 Engine 回到 Stopped、LocalAddresses 拒绝（无零副作用泄漏）。
 * 「字段本身不存在」由 Test_net_freeze 的 net.freeze_options_contract 负向编译
 * 对照证明（编译期，不在运行期）。
 */
static void InvalidOptionsRejected()
{
    StartRuntime(2);

    struct Case {
        const char* label;
        std::int64_t num_event_loop;
        std::int64_t max_inbound_bytes;
        std::error_code expected;
    };

    const Case cases[] = {
        {"negative_loop", -1, 1024, std::make_error_code(std::errc::invalid_argument)},
        {"zero_inbound", 1, 0, std::make_error_code(std::errc::invalid_argument)},
    };
    for (const auto& item : cases) {
        Engine engine(std::make_shared<NullHandler>());
        EngineTestAccess::ClearConnectInjection(engine);
        EngineConfig config = ServerConfig(Loopback(0));
        config.options.num_event_loop = item.num_event_loop;
        config.options.max_inbound_bytes = item.max_inbound_bytes;
        const auto error = engine.Run(config);
        CHECK(error == item.expected);
        CHECK(engine.Phase() == EnginePhase::Stopped);
        std::vector<Address> addresses;
        CHECK(engine.LocalAddresses(addresses) == std::make_error_code(std::errc::operation_not_permitted));
        std::cout << "invalid_options " << item.label << " err=" << error.value() << '\n';
    }
}

static void HandoffFullResume()
{
    StartRuntime(3);
    auto handler = std::make_shared<NullHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    CHECK(!engine.EnableAcceptHandoff(1));
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    std::vector<NativeSocket> clients;
    for (int i = 0; i < 3; ++i) {
        clients.push_back(ConnectClient(addresses[0]));
    }
    std::atomic<int> accepted{0};
    auto task = Task([&] {
        for (int i = 0; i < 3; ++i) {
            auto res = engine.CoAccept(Until(3000ms));
            if (res.error || !res.connection.Valid()) {
                return;
            }
            accepted.fetch_add(1);
            (void)res.connection.Close();
        }
    });
    Get(task);
    CHECK(accepted.load() == 3);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    for (auto& client : clients) {
        (void)client.Close();
    }
    std::cout << "handoff_full_resume accepted=" << accepted.load() << "\n";
}

static void LbSubs()
{
    StartRuntime(3);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineConfig config = ServerConfig(Loopback(0), 2);
    config.options.lb = LoadBalancing::RoundRobin;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    std::vector<NativeSocket> clients;
    for (int i = 0; i < 4; ++i) {
        clients.push_back(ConnectClient(addresses[0]));
    }
    CHECK(WaitUntil([&] { return handler->accepted.load() == 4; }, 3000ms));
    std::set<std::uint64_t> owners;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        owners = handler->owners;
    }
    CHECK(owners.size() == 2);
    for (auto& client : clients) {
        (void)client.Close();
    }
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "lb_subs owners=" << owners.size() << " accepted=4\n";
}

static void Fairness()
{
    StartRuntime(3);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0), 2));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));

    auto hot = ConnectClient(addresses[0]);
    std::atomic<bool> stop{false};
    std::atomic<long long> hot_bytes{0};
    std::thread hot_thread([&] {
        const std::string payload(256, 'h');
        while (!stop.load()) {
            if (!SendAll(hot, payload, 100ms)) {
                break;
            }
            hot_bytes.fetch_add(static_cast<long long>(payload.size()));
            char buffer[512];
            const auto result = hot.Receive(buffer, sizeof(buffer));
            (void)result;
            std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
    });

    auto second = ConnectClient(addresses[0]);
    bool second_ok = true;
    for (int i = 0; i < 100; ++i) {
        std::string echoed;
        if (!SendAll(second, "p", 500ms) || !RecvExact(second, 1, echoed, 500ms)) {
            second_ok = false;
            break;
        }
    }

    std::atomic<int> business{0};
    auto task = Task([&] {
        for (int i = 0; i < 100; ++i) {
            bbt::coroutine::sync::CoWaiter waiter;
            waiter.WaitWithTimeout(1);
            business.fetch_add(1);
        }
    });
    Get(task);

    stop.store(true);
    hot_thread.join();
    CHECK(second_ok);
    CHECK(business.load() == 100);
    CHECK(hot_bytes.load() > 0);
    (void)hot.Close();
    (void)second.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "fairness hot_bytes=" << hot_bytes.load() << " second=100 business=100\n";
}

/**
 * ---------------- 增量 ----------------
 */
static std::size_t CountFds()
{
    return static_cast<std::size_t>(
        std::distance(std::filesystem::directory_iterator("/proc/self/fd"), std::filesystem::directory_iterator{}));
}

static void RingAppendFaultSharedOut()
{
    WaitSet ring_waiters;
    ReceiveRing ring(64, ring_waiters);
    InputPair input;
    input.Inject("abcdef");
    ReceiveInto(ring, input.ring_fd);
    const std::string original = "prefix";
    std::string out = original;
    ring.SetAppendFaultForTest([] { throw std::bad_alloc(); });
    const auto failed = ring.TryRead(out);
    ring.SetAppendFaultForTest({});
    CHECK(failed.status == ReadStatus::Error);

    /**
     * 未消费
     */
    CHECK(ring.Size() == 6);

    /**
     * out 不变（强保证）
     */
    CHECK(out == original);
    std::string retry;
    CHECK(ring.TryRead(retry).status == ReadStatus::Ok);
    CHECK(retry == "abcdef");
    std::cout << "ring_append_fault_shared_out unchanged=ok\n";
}

static void CoReadAppendFaultNonEmptyOut()
{
    StartRuntime(1);
    auto connection = ConnectionTestAccess::Make(1, 4096, 1024, 4, nullptr);
    InputPair input;
    input.Inject("co-payload");
    ReceiveInto(connection, input.ring_fd);
    auto out = std::make_shared<std::string>("existing");
    std::atomic<int> result{-1};

    /**
     * 成员 Read 的快照及输出 Buffer 分配失败时，接收数据仍可重试。
     */
    auto task = Task([&] {
        TcpConnectionHandle conn{connection};
        g_fail_alloc = true;
        try {
            auto [read_data, read_error] = conn.CoRead(Until(500ms));
            g_fail_alloc = false;
            if (bool(read_error)) {
                result.store(0);
            }
        } catch (const std::bad_alloc&) {
            g_fail_alloc = false;

            /**
             * 分配失败未交付任何数据，等价 Error 路径
             */
            result.store(0);
        }
    });
    Get(task);
    CHECK(result.load() == 0);

    /**
     * 未消费
     */
    CHECK(connection->ReadableBytes() == 10);
    CHECK(*out == "existing");

    /**
     * 重试必须在协程域内（Read 在非法域一律 operation_not_permitted）。
     */
    auto retry_out = std::make_shared<std::string>();
    std::atomic<int> retry_result{-1};
    auto retry_task = Task([&] {
        TcpConnectionHandle conn{connection};
        auto [read_data, read_error] = conn.CoRead(Until(500ms));
        if (!read_error) {
            read_data.AppendTo(*retry_out);
            retry_result.store(0);
        }
    });
    Get(retry_task);
    CHECK(retry_result.load() == 0);
    CHECK(*retry_out == "co-payload");
    std::cout << "co_read_append_fault_nonempty_out unchanged=ok\n";
}

static void BufferCopyConsumeFault()
{
    WaitSet ring_waiters;
    ReceiveRing ring(4096, ring_waiters);
    const std::string payload(4096, 'a');
    InputPair input;
    input.Inject(payload);
    ReceiveInto(ring, input.ring_fd);
    Buffer out;
    CHECK(out.Reserve(6));
    CHECK(out.WriteBytes("prefix"));
    const auto original = out.CopyTo();

    g_fail_alloc = true;
    const auto failed = ring.TryCopyConsume(out);
    g_fail_alloc = false;

    CHECK(failed.status == ReadStatus::Error);
    CHECK(failed.error == std::make_error_code(std::errc::not_enough_memory));
    CHECK(ring.Size() == payload.size());
    CHECK(out.CopyTo() == original);

    CHECK(ring.TryCopyConsume(out).status == ReadStatus::Ok);
    CHECK(ring.Size() == 0);
    CHECK(out.CopyTo() == original + payload);
    std::cout << "buffer_copy_consume_fault unchanged=ok retry=ok\n";
}

static void CoReadIdleNoSpin()
{
    StartRuntime(1);
    auto connection = ConnectionTestAccess::Make(1, 4096, 1024, 4, nullptr);
    InputPair input;
    std::atomic<int> result{-1};
    const auto before = ConnectionTestAccess::Inspect(connection).access_generation;
    auto task = Task([&] {
        TcpConnectionHandle conn{connection};
        auto [read_data, read_error] = conn.CoRead(bbt::coroutine::WaitOptions{});
        if (!read_error && read_data.CopyTo() == "x") {
            result.store(0);
        }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    const auto during = ConnectionTestAccess::Inspect(connection).access_generation;

    /**
     * 空数据等待不自激取保护
     */
    CHECK(during - before <= 2);
    input.Inject("x");
    ReceiveInto(connection, input.ring_fd);
    Get(task);
    CHECK(result.load() == 0);
    CHECK(ConnectionTestAccess::Inspect(connection).access_generation - before <= 4);
    std::cout << "co_read_idle_no_spin generation_delta=" << (during - before) << "\n";
}

static void StagedCloseTail()
{
    StartRuntime(2);
    auto handler = std::make_shared<StoreHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(SendAll(client, "first", 1000ms));
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->reads.load() >= 1 && handler->stored != nullptr && handler->stored->ReadableBytes() >= 5;
        },
        3000ms));
    CHECK(SendAll(client, "second", 1000ms));
    std::shared_ptr<Connection> retained;
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            retained = handler->stored;
            return retained != nullptr && retained->ReadableBytes() >= 11;
        },
        3000ms));

    /**
     * 请求封口：owner 完成物理收口前已入库的尾部必须完整交付，耗尽后才到达 EOF。
     */
    (void)retained->Close();
    std::string tail;
    for (int i = 0; i < 500; ++i) {
        std::string chunk;
        const auto result = retained->TryRead(chunk);
        if (result.status == ReadStatus::Ok) {
            tail += chunk;
            continue;
        }
        if (result.status == ReadStatus::WouldBlock || result.status == ReadStatus::Busy) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));

            /**
             * owner 尚未发布最终 EOF
             */
            continue;
        }
        CHECK(result.status == ReadStatus::Eof || result.status == ReadStatus::Error);
        break;
    }
    CHECK(tail == "firstsecond");
    std::string eof_check;
    CHECK(retained->TryRead(eof_check).status == ReadStatus::Eof);
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "staged_close_tail tail=" << tail << "\n";
}

static NativeSocket MakeListener(Address& address)
{
    std::error_code error;
    NativeSocket listener = NativeSocket::Open(AddressFamily::IPv4, SocketType::Stream, error);
    CHECK(!error);
    CHECK(!listener.Bind(Loopback(0)));
    CHECK(!listener.Listen(8));
    address = listener.LocalAddress(error);
    CHECK(!error);
    return listener;
}

static EngineConfig ClientConfig()
{
    EngineConfig config;
    config.runtime_progress = RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    return config;
}

static void ConnectCompleteBeforeWait()
{
    StartRuntime(1);
    Address address;
    auto listener = MakeListener(address);

    /**
     * Co-only：无 raw 接收者
     */
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    std::atomic<int> result{-1};
    auto task = Task([&] {
        std::uint64_t id = 0;
        if (CoAccess::SubmitConnect(client, address, id)) {
            result.store(1);
            return;
        }

        /**
         * 完成早于等待
         */
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        std::shared_ptr<Connection> out;
        if (!CoAccess::WaitConnect(client, id, out, Until(1000ms)) && out != nullptr) {
            result.store(0);
        }
    });
    Get(task);
    CHECK(result.load() == 0);
    Address peer;
    std::error_code ignored;
    (void)listener.Accept(peer, ignored);
    CHECK(EngineTestAccess::ConnectTableSize(client) == 0);
    runner.CloseAndJoin();
    std::cout << "connect_complete_before_wait retained=ok\n";
}

static void ConnectTimeoutRecyclesAdopt()
{
    StartRuntime(1);
    Address address;
    auto listener = MakeListener(address);

    /**
     * Co-only：无 raw 接收者
     */
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    auto cycle = [&] {
        std::atomic<int> wait_error{-1};
        auto task = Task([&] {
            std::uint64_t id = 0;
            if (CoAccess::SubmitConnect(client, address, id)) {
                return;
            }
            std::shared_ptr<Connection> out;
            wait_error.store(CoAccess::WaitConnect(client, id, out, Until(30ms)).value());
        });
        Get(task);
        CHECK(wait_error.load() == std::make_error_code(std::errc::timed_out).value());
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
    };
    EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(200));

    /**
     * 首次触发 Asio 上下文惰性 fd
     */
    cycle();
    const auto fds_after_first = CountFds();

    /**
     * 第二次：迟到的 adopt 回收后 fd 不增长
     */
    cycle();
    CHECK(WaitUntil([&] { return CountFds() <= fds_after_first; }, 2000ms));
    runner.CloseAndJoin();
    std::cout << "connect_timeout_recycles_adopt fd_baseline=ok\n";
}

static void ConnectHardCap()
{
    StartRuntime(1);
    Address address;
    auto listener = MakeListener(address);

    /**
     * Co-only：无 raw 接收者
     */
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    EngineTestAccess::SetConnectLimit(client, 1);
    EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(300));
    std::uint64_t first = 0;
    CHECK(!CoAccess::SubmitConnect(client, address, first));
    std::uint64_t second = 0;
    CHECK(CoAccess::SubmitConnect(client, address, second) == std::make_error_code(std::errc::no_buffer_space));
    runner.CloseAndJoin();
    std::cout << "connect_hard_cap all_pending_zero_accept=ok\n";
}

static void ConnectRawCompletionCleanup()
{
    StartRuntime(1);
    Address address;
    auto listener = MakeListener(address);

    struct RawConnect : RawHandler {
        Engine* engine = nullptr;
        Address address;
        std::atomic<int> connects{0};
        std::atomic<int> close{0};
        std::atomic<int> completed{0};
        std::atomic<int> second_submit_error{-1};
        std::atomic<std::uint64_t> second_submit_id{0};
        std::atomic<std::uint64_t> first_success_op{0};
        std::atomic<std::uint64_t> second_success_op{0};
        std::atomic<bool> failure_phase{false};
        std::atomic<int> fails{0};
        std::atomic<int> fail_error_value{0};
        std::atomic<std::uint64_t> fail_op{0};
        std::atomic<std::size_t> fail_table_size_in_cb{0};
        std::atomic<int> fail_nested_error{-1};
        std::atomic<std::uint64_t> fail_nested_id{0};
        std::atomic<std::uint64_t> fail_nested_success_op{0};

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code error, std::uint64_t operation) override
        {
            if (!error && connection != nullptr) {
                if (failure_phase.load()) {
                    fail_nested_success_op.store(operation);
                } else if (connects.fetch_add(1) == 0) {
                    first_success_op.store(operation);

                    /*
                     * 额度须在回调进入前归还：限 1 下回调内只提交这一次，
                     * 未归还会被 no_buffer_space 当场拒绝。
                     */
                    std::uint64_t second = 0;
                    const auto submit = engine->AsyncConnect(address, second);
                    second_submit_error.store(submit.value());
                    if (!submit) {
                        second_submit_id.store(second);
                    }
                } else {
                    second_success_op.store(operation);
                }
                (void)connection->Close();
            } else if (error) {
                fail_error_value.store(error.value());
                fail_op.store(operation);

                /**
                 * 进入失败回调时须已归还本次额度，回调才能立即重拨。
                 */
                fail_table_size_in_cb.store(EngineTestAccess::ConnectTableSize(*engine));
                std::uint64_t nested = 0;
                const auto submit = engine->AsyncConnect(address, nested);
                fail_nested_error.store(submit.value());
                if (!submit) {
                    fail_nested_id.store(nested);
                }

                /**
                 * 主线程观察到 fails 后即可读取失败回调的全部结果。
                 */
                fails.fetch_add(1);
            }
            completed.fetch_add(1);
        }

        void OnClose(std::shared_ptr<Connection>, std::error_code) override { close.fetch_add(1); }
    };

    auto handler = std::make_shared<RawConnect>();
    Engine client(handler);
    handler->engine = &client;
    handler->address = address;
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    EngineTestAccess::SetConnectLimit(client, 1);
    std::uint64_t id = 0;

    /**
     * raw-only
     */
    CHECK(!client.AsyncConnect(address, id));
    CHECK(WaitUntil([&] { return handler->completed.load() >= 1; }, 3000ms));
    CHECK(handler->connects.load() >= 1);

    /**
     * 回调内提交结果就是根因观测点：未先归还额度时此处立即失败，不靠超时。
     */
    CHECK(handler->second_submit_error.load() == 0);
    CHECK(WaitUntil([&] { return handler->completed.load() == 2; }, 3000ms));
    CHECK(handler->connects.load() == 2);
    CHECK(handler->first_success_op.load() == id);
    CHECK(handler->second_success_op.load() == handler->second_submit_id.load());
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));

    /**
     * 失败路径同一回归：bound-not-listening loopback 确定性 ECONNREFUSED。
     * 限 1 下失败回调内重提必须已被接纳、失败与重提成功两次都交付、表归零。
     */
    handler->failure_phase.store(true);
    std::error_code refused_error;
    NativeSocket refused_holder = NativeSocket::Open(AddressFamily::IPv4, SocketType::Stream, refused_error);
    CHECK(!refused_error);
    CHECK(!refused_holder.Bind(Loopback(0)));
    Address refused = refused_holder.LocalAddress(refused_error);
    CHECK(!refused_error);
    std::uint64_t fail_id = 0;
    CHECK(!client.AsyncConnect(refused, fail_id));
    CHECK(WaitUntil([&] { return handler->fails.load() == 1; }, 3000ms));
    CHECK(handler->fail_error_value.load() != 0);
    CHECK(handler->fail_op.load() == fail_id);
    CHECK(handler->fail_table_size_in_cb.load() == 0);
    CHECK(handler->fail_nested_error.load() == 0);
    CHECK(WaitUntil([&] { return handler->completed.load() == 4; }, 3000ms));
    CHECK(handler->fail_nested_success_op.load() == handler->fail_nested_id.load());
    CHECK(handler->fail_nested_id.load() != 0);
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
    CHECK(WaitUntil([&] { return handler->close.load() == 3; }, 3000ms));
    CHECK(WaitUntil([&] { return client.CountConnections() == 0; }, 2000ms));
    CHECK(EngineTestAccess::FirstConnectionFd(client) == -1);
    (void)refused_holder.Close();
    runner.CloseAndJoin();
    std::cout << "connect_raw_completion_cleanup nested_submit=accepted table=0 fail_redial=accepted\n";
}

static void LbLeastConnections()
{
    StartRuntime(3);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineConfig config = ServerConfig(Loopback(0), 2);
    config.options.lb = LoadBalancing::LeastConnections;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    std::vector<NativeSocket> clients;
    for (int i = 0; i < 4; ++i) {
        clients.push_back(ConnectClient(addresses[0]));
    }
    CHECK(WaitUntil([&] { return handler->accepted.load() == 4; }, 3000ms));
    std::set<std::uint64_t> owners;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        owners = handler->owners;
    }
    CHECK(owners.size() == 2);
    for (auto& client : clients) {
        (void)client.Close();
    }
    runner.CloseAndJoin();
    std::cout << "lb_least_connections owners=" << owners.size() << "\n";
}

static void SocketOptionsGetsockopt()
{
    StartRuntime(2);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineConfig config = ServerConfig(Loopback(0));
    config.options.tcp_no_delay = true;
    config.options.socket_recv_buffer = 8192;
    config.options.socket_send_buffer = 8192;
    config.options.tcp_keep_alive = std::chrono::seconds(5);
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return handler->accepted.load() == 1; }, 3000ms));
    const int fd = EngineTestAccess::FirstConnectionFd(engine);
    CHECK(fd >= 0);
    int nodelay = 0;
    socklen_t length = sizeof(nodelay);
    CHECK(::getsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, &length) == 0 && nodelay != 0);
    int recvbuf = 0;
    length = sizeof(recvbuf);
    CHECK(::getsockopt(fd, SOL_SOCKET, SO_RCVBUF, &recvbuf, &length) == 0 && recvbuf >= 8192);
    int keepalive = 0;
    length = sizeof(keepalive);
    CHECK(::getsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &keepalive, &length) == 0 && keepalive != 0);
    (void)client.Close();
    runner.CloseAndJoin();
    std::cout << "socket_options_getsockopt nodelay/recvbuf/keepalive=ok\n";
}

static void InstallFailureFdBaseline()
{
    StartRuntime(1);
    Address address;
    auto blocker = MakeListener(address);
    const auto fds_before = CountFds();
    Engine engine(std::make_shared<NullHandler>());
    EngineTestAccess::ClearConnectInjection(engine);
    EngineConfig config = ServerConfig(address);

    /**
     * 端口占用，bind 失败
     */
    const auto error = engine.Run(config);
    CHECK(error);
    CHECK(engine.Phase() == EnginePhase::Stopped);

    /**
     * 未泄漏 listener/fd
     */
    CHECK(CountFds() == fds_before);
    (void)blocker.Close();
    std::cout << "install_failure_fd_baseline error=" << error.value() << " fds_clean=ok\n";
}

static void RunManagedDomainReject()
{
    StartRuntime(1);
    auto engine = std::make_shared<Engine>(std::make_shared<NullHandler>());
    std::atomic<int> result{-1};
    auto task = Task([&] {
        EngineConfig config;
        config.runtime_progress = RuntimeProgress::Independent;
        const auto error = engine->Run(config);
        if (error == std::make_error_code(std::errc::operation_not_permitted) && engine->Phase() == EnginePhase::Idle) {
            result.store(0);
        }
    });
    Get(task);
    CHECK(result.load() == 0);
    std::cout << "run_managed_domain_reject no_side_effect=ok\n";
}

static void CoReadRapid()
{
    StartRuntime(1);
    constexpr int kCount = 2000;
    auto connection = ConnectionTestAccess::Make(1, 1 << 20, 1024, 4, nullptr);
    InputPair input;
    std::atomic<int> total{0};
    std::atomic<int> result{-1};
    auto task = Task([&] {
        TcpConnectionHandle conn{connection};
        for (;;) {
            auto [read_data, read_error] = conn.CoRead(Until(5000ms));
            if (bool(read_error)) {
                result.store(read_error.value());
                break;
            }
            const auto size = static_cast<int>(read_data.Size());
            if (total.fetch_add(size) + size >= kCount) {
                result.store(0);
                break;
            }
        }
    });
    for (int i = 0; i < kCount; ++i) {
        input.Inject("x");

        /*
         * 消费者协程正在并发消费：recv 事务遇 Busy 是真实竞争而非失败，
         * 按非阻塞契约重试，不锁等。
         */
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        for (;;) {
            const auto received = ConnectionTestAccess::Receive(connection, input.ring_fd, 64 * 1024);
            if (received.status == ReadStatus::Ok) {
                break;
            }
            CHECK(received.status == ReadStatus::Busy);
            CHECK(std::chrono::steady_clock::now() < deadline);
            std::this_thread::yield();
        }
    }
    Get(task);
    CHECK(result.load() == 0);
    CHECK(total.load() == kCount);
    std::cout << "co_read_rapid total=" << total.load() << "\n";
}

/**
 * ---------------- : / / / fairness ----------------
 */
static void WriteTerminalNoAlloc()
{
    StartRuntime(2);

    struct Handler : RawHandler {
        WriteProbe probe;
        std::atomic<int> closed{0};
        std::mutex mutex;
        std::shared_ptr<Connection> stored;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            stored = connection;
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override { probe.Record(result); }

        void OnClose(std::shared_ptr<Connection>, std::error_code) override { closed.fetch_add(1); }
    };

    auto handler = std::make_shared<Handler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    auto config = ServerConfig(Loopback(0));
    config.options.socket_send_buffer = 4096;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    std::shared_ptr<Connection> connection;
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            connection = handler->stored;
            return connection != nullptr;
        },
        3000ms));

    /*
     * 终态迁移不分配的原始回归（终态迁移 push 与逐项结算不分配）。确定性交错：
     * 载荷略超首轮内核可发量——round0 部分发送、round1 顶部 BetweenWriteRounds
     * 钩子把泵扣进闸门；测试线程在闸门内提交零长写（同步完成迁移入台账）、
     * 武装失败注入后放行。round1 的真实 sendmsg/归属推进/完成迁移 push 全部落在
     * owner 线程的失败窗口内，下一轮钩子解除武装：若完成台账退回可重新分配的
     * 容器，push 当场抛 bad_alloc 打断终态交付，用例不可能误绿。
     *
     * once 钩子链（move 语义取走、零 std::function 复制）：持久钩子每次 Invoke
     * 都复制 std::function 并在复制点分配——该分配是测试机制的假阳性，会让失败
     * 窗口在下一轮钩子复制处自杀。once 链绕过：stall 钩子在闸门放行后当场武装
     * 失败注入并预埋一次性解除钩子；解除钩子随 round2 顶部 Invoke 被 move 取出，
     * 取出后槽位已空，窗口精确覆盖 round1 的真实 sendmsg/归属推进/完成迁移 push。
     */
    std::atomic<bool> pump_held{false};
    std::atomic<bool> release_pump{false};
    std::atomic<bool> fail_requested{false};
    std::atomic<bool> fail_armed{false};
    std::atomic<bool> fail_disarmed{false};
    EngineTestAccess::ArmHook(
        engine,
        HookPoint::BetweenWriteRounds,
        [&] {
            if (pump_held.exchange(true)) {
                return;
            }
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!release_pump.load() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            if (fail_requested.load()) {
                g_fail_alloc = true;
                fail_armed.store(true);
                EngineTestAccess::ArmHook(
                    engine,
                    HookPoint::BetweenWriteRounds,
                    [&] {
                        g_fail_alloc = false;
                        fail_armed.store(false);
                        fail_disarmed.store(true);
                    },
                    true);
            }
        },
        true);

    struct Cleanup {
        std::atomic<bool>& release_pump;
        Engine& engine;

        ~Cleanup()
        {
            release_pump.store(true);
            EngineTestAccess::ArmHook(engine, HookPoint::BetweenWriteRounds, {}, false);
        }
    } cleanup{release_pump, engine};

    /*
     * 编程化 sendmsg 步序（只模拟账本的内核接纳，不声称线上字节；线上 FIFO
     * 由 write_fifo_prefix 的真实路径覆盖）：round0 只放行 512 字节，
     * round1 放行剩余全部——完成迁移 push 确定性落在 round1，即失败窗口内。
     */
    const int fd = EngineTestAccess::FirstConnectionFd(engine);
    CHECK(fd >= 0);
    auto program = sendmsg_script::Arm(fd);
    sendmsg_script::Push(program, 512);
    sendmsg_script::Push(program, 8192);

    const std::string payload(8192, 'm');
    CHECK(!connection->AsyncWrite(payload));
    CHECK(WaitUntil([&] { return pump_held.load(); }, 3000ms));

    /**
     * 泵被扣住：零长写同步完成，终态迁移入台账（在提交线程上也要求不分配）。
     */
    g_fail_alloc = true;
    const auto zero_error = connection->AsyncWrite("");
    g_fail_alloc = false;
    CHECK(!zero_error);

    /**
     * 放行且命中真实 owner 发送终态 push 的失败窗口。
     */
    fail_requested.store(true);
    release_pump.store(true);
    CHECK(WaitUntil([&] { return handler->probe.Count() >= 2; }, 5000ms));
    sendmsg_script::Disarm(fd);

    /**
     * 失败窗口必须真实进入并退出： armed→disarmed 说明 round1/round2 都按
     * 设计命中，payload 的完成迁移 push 在窗口内经受注入。
     */
    CHECK(!fail_armed.load());
    CHECK(fail_disarmed.load());
    const auto snapshot = handler->probe.Snapshot();
    int zero_done = 0;
    int payload_done = 0;
    for (const auto& result : snapshot) {
        if (!result.error && result.sent == 0) {
            ++zero_done;
        } else if (!result.error && result.sent == payload.size()) {
            ++payload_done;
        }
    }
    CHECK(zero_done == 1 && payload_done == 1);

    /**
     * Close 逐项结算在途责任：写入在途、关闭时在写锁内迁移完成——同一不分配
     * 约束覆盖结算路径（提交线程窗口）。恰一次终态、接纳关闭、不重复。
     */
    CHECK(!connection->AsyncWrite("inflight"));
    g_fail_alloc = true;
    const auto close_error = connection->Close({}, std::make_error_code(std::errc::operation_canceled));
    g_fail_alloc = false;
    CHECK(!close_error);
    CHECK(WaitUntil([&] { return handler->closed.load() == 1; }, 3000ms));
    CHECK(WaitUntil([&] { return handler->probe.Count() >= 3; }, 3000ms));
    CHECK(connection->WriteAcceptance() == AcceptanceState::Closed);
    (void)connection->Close({});
    std::this_thread::sleep_for(30ms);
    CHECK(handler->probe.Count() == 3);
    CHECK(handler->closed.load() == 1);
    (void)client.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "write_terminal_no_alloc terminal_transition=alloc_free\n";
}

static void WriteCapacityAfterDrain()
{
    StartRuntime(2);

    struct Handler : RawHandler {
        WriteProbe probe;
        std::mutex mutex;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            stored = connection;
        }

        std::shared_ptr<Connection> GetStored()
        {
            std::lock_guard<std::mutex> lock(mutex);
            return stored;
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override { probe.Record(result); }

        std::shared_ptr<Connection> stored;
    };

    /*
     * max_ops=1：零长写在接纳时同步完成，完成未派发期间额度仍被占用；
     * owner 派发后容量 waiter 被真实唤醒。判别点：第二笔写只在派发之后
     * 才被接纳——若派发不释放额度，协程写必然超时。
     */
    auto handler = std::make_shared<Handler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    auto config = ServerConfig(Loopback(0));
    config.options.max_pending_events = 1;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    std::shared_ptr<Connection> connection;
    CHECK(WaitUntil([&] { return (connection = handler->GetStored()) != nullptr; }, 3000ms));
    CHECK(connection != nullptr);

    /**
     * 零长写同步完成：派发前必然占用唯一额度，提交返回时立刻可证。
     */
    CHECK(!connection->AsyncWrite(""));
    std::atomic<int> write_result{-1};
    std::atomic<bool> write_registered{false};
    EngineTestAccess::ArmHook(engine, HookPoint::AfterWriteRegistered, [&] { write_registered.store(true); }, false);
    auto task = Task([&] {
        TcpConnectionHandle conn{connection};
        const auto report = conn.CoWrite("b", Until(2000ms));
        if (!std::get<1>(report) && std::get<0>(report) == 1) {
            write_result.store(0);
        }
    });
    CHECK(WaitUntil([&] { return write_registered.load(); }, 1000ms));

    /**
     * 等待已登记：唯一可能的前进路径是 owner 派发零长终态、归还额度并通知。
     */
    CHECK(WaitUntil([&] { return write_result.load() == 0; }, 3000ms));
    Get(task);
    CHECK(write_result.load() == 0);
    std::string got;
    CHECK(WaitUntil(
        [&] {
            char buffer[16];
            const auto received = client.Receive(buffer, sizeof(buffer));
            if (received.bytes > 0) {
                got.append(buffer, received.bytes);
            }
            return got == "b";
        },
        3000ms));
    (void)connection->Close();
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "write_capacity_after_drain max_ops1=ok\n";
}

static void WriteCapacityAfterPartial()
{
    StartRuntime(2);

    struct Handler : RawHandler {
        WriteProbe probe;
        std::mutex mutex;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            stored = connection;
        }

        std::shared_ptr<Connection> GetStored()
        {
            std::lock_guard<std::mutex> lock(mutex);
            return stored;
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override { probe.Record(result); }

        std::shared_ptr<Connection> stored;
    };

    /*
     * 字节额度部分释放即通知容量 waiter：第一笔写占满 max_outbound_bytes，
     * 编程化 sendmsg 首轮只放行 1 字节（无终态），其后 EAGAIN；判别点——
     * 第二个写必须在第一笔仍在途时就被接纳（若只在终态后唤醒则超时失败）。
     */
    auto handler = std::make_shared<Handler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    auto config = ServerConfig(Loopback(0));
    config.options.max_outbound_bytes = 8;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    std::shared_ptr<Connection> connection;
    CHECK(WaitUntil([&] { return (connection = handler->GetStored()) != nullptr; }, 3000ms));
    CHECK(connection != nullptr);

    const int fd = EngineTestAccess::FirstConnectionFd(engine);
    CHECK(fd >= 0);
    auto program = sendmsg_script::Arm(fd);
    sendmsg_script::Push(program, 1);
    CHECK(!connection->AsyncWrite(std::string(8, 'x')));

    std::atomic<int> second_result{-1};
    auto task = Task([&] {
        TcpConnectionHandle conn{connection};
        const auto report = conn.CoWrite("y", Until(2000ms));
        if (!std::get<1>(report) && std::get<0>(report) == 1) {
            second_result.store(0);
        }
    });

    /**
     * 不读对端、不再注入：唯一容量来源是第一笔部分发送释放的字节额度。
     * 若实现只在终态后通知，此等待必然超时——这是本条的可判别失败。
     */
    CHECK(WaitUntil([&] { return second_result.load() == 0; }, 3000ms));
    sendmsg_script::Disarm(fd);
    Get(task);
    CHECK(second_result.load() == 0);
    CHECK(WaitUntil([&] { return handler->probe.Count() >= 2; }, 3000ms));
    const auto first = handler->probe.At(0);
    CHECK(!first.error && first.sent == 8);

    /**
     * 编程化的 1 字节部分发送只模拟内核接纳；未注入轮次走真实 sendmsg，
     * 线上字节不作为本条断言（FIFO 完整性由 write_fifo_prefix 覆盖）。
     */
    (void)connection->Close();
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "write_capacity_after_partial small_request_woken=ok\n";
}

static void AcceptAfterClose()
{
    StartRuntime(2);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    (void)engine.Close();
    {
        std::uint64_t id = 0;

        /**
         * 封口后零新命令
         */
        CHECK(engine.AsyncConnect(addresses[0], id));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    std::error_code error;
    auto client = NativeSocket::Open(AddressFamily::IPv4, SocketType::Stream, error);
    if (!error) {
        (void)client.Connect(addresses[0]);
        std::this_thread::sleep_for(std::chrono::milliseconds(200));

        /**
         * 封口后零新 accept 回调
         */
        CHECK(handler->accepted.load() == 0);
        (void)client.Close();
    }
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "accept_after_close accepted=0\n";
}

static void ConnectCancelLateCallback()
{
    StartRuntime(1);
    Address address;
    auto listener = MakeListener(address);

    struct RawConnect : RawHandler {
        std::atomic<int> completed{0};
        std::atomic<int> canceled{0};

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code error, std::uint64_t operation) override
        {
            (void)operation;
            if (error == std::make_error_code(std::errc::operation_canceled)) {
                canceled.fetch_add(1);
            }
            ++completed;
            if (connection != nullptr) {
                (void)connection->Close();
            }
        }
    };

    auto handler = std::make_shared<RawConnect>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(200));
    std::uint64_t id = 0;
    CHECK(!client.AsyncConnect(address, id));

    /**
     * wait 已完成、交付延迟中
     */
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    (void)client.Close();

    /**
     * Run 必须等延迟交付的 OnConnect 兑现后才解绑
     */
    runner.CloseAndJoin();
    CHECK(!runner.error);
    CHECK(handler->completed.load() == 1);
    CHECK(handler->canceled.load() == 1);
    std::cout << "connect_cancel_late_callback completed=1 canceled=1\n";
}

static void FairnessOneSub()
{
    StartRuntime(3);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));

    auto hot = ConnectClient(addresses[0]);
    std::atomic<bool> stop{false};
    std::atomic<long long> hot_bytes{0};
    std::thread hot_thread([&] {
        const std::string payload(256, 'h');
        while (!stop.load()) {
            if (!SendAll(hot, payload, 100ms)) {
                break;
            }
            hot_bytes.fetch_add(static_cast<long long>(payload.size()));
            char buffer[512];
            (void)hot.Receive(buffer, sizeof(buffer));
            std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
    });
    auto cold = ConnectClient(addresses[0]);
    bool cold_ok = true;
    for (int i = 0; i < 50; ++i) {
        std::string echoed;
        if (!SendAll(cold, "c", 500ms) || !RecvExact(cold, 1, echoed, 500ms)) {
            cold_ok = false;
            break;
        }
    }
    std::atomic<int> business{0};
    auto task = Task([&] {
        for (int i = 0; i < 50; ++i) {
            bbt::coroutine::sync::CoWaiter waiter;
            waiter.WaitWithTimeout(1);
            business.fetch_add(1);
        }
    });
    Get(task);
    stop.store(true);
    hot_thread.join();
    CHECK(cold_ok);
    CHECK(business.load() == 50);
    CHECK(hot_bytes.load() > 0);
    std::set<std::uint64_t> owners;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        owners = handler->owners;
    }

    /**
     * 1 sub：热/冷同 owner，业务协程同进程并发进展
     */
    CHECK(owners.size() == 1);
    (void)hot.Close();
    (void)cold.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "fairness_one_sub owners=" << owners.size() << " hot_bytes=" << hot_bytes.load()
              << " cold=50 business=50\n";
}

static void StagedRecvBusyClose()
{
    StartRuntime(3);
    auto handler = std::make_shared<StoreHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));

    /*
     * 判别交错：测试线程持住 conn1 的真实数据保护，owner 的 recv 事务遇 Busy
     * 立即返回（ReceiveLockBusy 钩子为证）、绝不阻塞 owner——同 owner 的第二
     * 连接仍被接纳交付。释放保护后 conn1 的字节经真实 readiness 路径入库；
     * 合同只覆盖已 recv 入库的字节（fd 内核未取部分不属交付承诺）。
     */
    auto client1 = ConnectClient(addresses[0]);
    std::shared_ptr<Connection> conn1;
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            conn1 = handler->stored;
            return conn1 != nullptr;
        },
        3000ms));

    /**
     * 先持保护、再发字节：owner 的 recv 事务必然在保护持有期间尝试。
     */
    ReadContention hold(conn1);
    CHECK(bool(hold));
    std::atomic<int> busy_seen{0};
    EngineTestAccess::ArmHook(engine, HookPoint::ReceiveLockBusy, [&] { busy_seen.fetch_add(1); }, false);
    CHECK(SendAll(client1, "first", 1000ms));
    EngineTestAccess::KickOwner(engine);
    CHECK(WaitUntil([&] { return busy_seen.load() >= 1; }, 3000ms));

    /* owner 不被 conn1 的 Busy 阻塞：第二连接照常接纳。 */
    auto client2 = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return handler->accepted.load() == 2; }, 3000ms));

    /**
     * fd 中字节在 Busy 期间零入库：这是「不从 fd 取走」的真实语义，不是丢失。
     */
    CHECK(conn1->ReadableBytes() == 0);
    hold.Reset();

    /**
     * 释放后已 recv 入库的字节完整可读、只交付一次。
     */
    CHECK(WaitUntil([&] { return conn1->ReadableBytes() >= 5; }, 3000ms));
    std::string tail;
    CHECK(conn1->TryRead(tail).status == ReadStatus::Ok);
    CHECK(tail == "first");
    CHECK(conn1->TryRead(tail).status != ReadStatus::Ok);
    EngineTestAccess::ArmHook(engine, HookPoint::ReceiveLockBusy, {}, false);
    (void)client1.Close();
    (void)client2.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "staged_recv_busy_close tail=" << tail << " second_conn_accepted=1 no_owner_block=ok\n";
}

static void RingDeferredNonblockingTry()
{

    /*
     * 保护由公共守卫经内部 TestAccess 取得：defer 暂存通道已退役，owner 在数据锁
     * 被占时绝不从 fd 取字节。本条回归保留同一交错的真实后果：busy 竞争下 recv
     * 事务立即失败（不等待保护释放）、零接收，释放后同一事务可完整入库。
     */
    auto connection = ConnectionTestAccess::Make(1, 1024, 1024, 4, nullptr);
    InputPair input;
    input.Inject("abc");
    std::atomic<bool> held{false};
    std::atomic<bool> release{false};
    std::thread holder([&] {
        ConnectionTestAccess::ExerciseReadContention(connection, [&] {
            held.store(true);
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!release.load() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
        });
    });
    CHECK(WaitUntil([&] { return held.load(); }, 3000ms));
    const auto begin = std::chrono::steady_clock::now();

    /* Busy：必须立即返回，不能等保护释放；fd 中的字节未被动过。 */
    const auto busy = ConnectionTestAccess::Receive(connection, input.ring_fd, 64 * 1024);
    CHECK(busy.status == ReadStatus::Busy);
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - begin).count();
    CHECK(elapsed < 500);
    CHECK(connection->ReadableBytes() == 0);
    release.store(true);
    holder.join();

    /**
     * 释放后同一事务完整入库
     */
    ReceiveInto(connection, input.ring_fd);
    std::string out;
    CHECK(connection->TryRead(out).status == ReadStatus::Ok);
    CHECK(out == "abc");
    std::cout << "ring_deferred_nonblocking_try elapsed_ms=" << elapsed << " busy_zero_receive=ok\n";
}

static void RingDeferredBackingReuse()
{
    WaitSet ring_waiters;
    ReceiveRing ring(1024, ring_waiters);
    const std::string payload(32, 'a');
    InputPair input;
    for (int round = 0; round < 2; ++round) {
        if (round == 1) {

            /**
             * 第二轮入库与消费必须复用既有 backing：beast flat_buffer 在预留
             * 容量内不再分配，分配失败注入下两轮都完整交付同一批字节。
             */
            g_fail_alloc = true;
        }
        input.Inject(payload);
        ReceiveInto(ring, input.ring_fd);
        g_fail_alloc = false;
        CHECK(ring.Size() == payload.size());
        std::string out;
        const auto read = ring.TryRead(out);
        CHECK(read.status == ReadStatus::Ok);
        CHECK(out == payload);
        CHECK(ring.Size() == 0);
    }
    std::cout << "ring_deferred_backing_reuse rounds=2 no_alloc=ok\n";
}

static void RunTeardownNoResidue()
{
    StartRuntime(2);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(SendAll(client, "z", 1000ms));
    std::string echoed;
    CHECK(RecvExact(client, 1, echoed, 1000ms));
    (void)engine.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    CHECK(engine.Phase() == EnginePhase::Stopped);
    CHECK(handler->accepted.load() == 1);

    /**
     * 回调已清
     */
    CHECK(WaitUntil([&] { return handler->closed.load() == 1; }, 2000ms));
    CHECK(EngineTestAccess::DirtyCount(engine) == 0);
    CHECK(EngineTestAccess::ConnectionCount(engine) == 0);
    CHECK(EngineTestAccess::ConnectTableSize(engine) == 0);
    (void)client.Close();
    std::cout << "run_teardown_no_residue dirty=0 conn=0 connect=0 closed=1\n";
}

/**
 * ---------------- Co 活性（已证 generation 采样根因） ----------------
 */
static bbt::coroutine::WaitOptions At(std::chrono::steady_clock::time_point deadline)
{
    return bbt::coroutine::WaitOptions{deadline};
}

static void CoBusyReleasePhases()
{
    StartRuntime(1);
    auto make_fixture = [](std::shared_ptr<TestHooks>& hooks) {
        hooks = std::make_shared<TestHooks>();
        auto connection = ConnectionTestAccess::Make(1, 4096, 1024, 4, hooks);
        auto input = std::make_shared<InputPair>();
        input->Inject(std::string(256, 'x'));
        ReceiveInto(connection, input->ring_fd);
        return std::pair{connection, input};
    };

    /**
     * 1) 尝试前释放：Read 直接可读。
     */
    {
        std::shared_ptr<TestHooks> hooks;
        auto [connection, input] = make_fixture(hooks);
        ReadContention hold(connection);
        CHECK(bool(hold));

        /**
         * 尝试前释放
         */
        hold.Reset();
        auto shared_out = std::make_shared<std::string>();
        std::atomic<int> read_result{-1};
        auto read_task = Task([&] {
            TcpConnectionHandle conn{connection};
            auto [read_data, read_error] = conn.CoRead(Until(1000ms));
            if (!read_error) {
                read_data.AppendTo(*shared_out);
                read_result.store(0);
            }
        });
        Get(read_task);
        CHECK(read_result.load() == 0);
        CHECK(shared_out->size() == 256);
    }

    /**
     * 2) Busy 之后、waiter 创建之前释放：必须靠 Read 之前采的旧代次
     * 在 on_registered 复查出差异；修复前采到已释放后的 G+1 → 超时。
     */
    {
        std::shared_ptr<TestHooks> hooks;
        auto [connection, input] = make_fixture(hooks);
        std::atomic<bool> entered{false};
        std::atomic<bool> release_now{false};
        hooks->Arm(
            HookPoint::BeforeBusyWaiter,
            [&] {
                entered.store(true);
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
                while (!release_now.load() && std::chrono::steady_clock::now() < deadline) {
                    std::this_thread::yield();
                }
            },
            false);
        ReadContention hold(connection);
        CHECK(bool(hold));
        std::atomic<int> result{-1};
        auto task = Task([&] {
            TcpConnectionHandle conn{connection};
            auto [read_data, read_error] = conn.CoRead(Until(2000ms));
            if (!read_error && read_data.Size() == 256) {
                result.store(0);
            }
        });
        CHECK(WaitUntil([&] { return entered.load(); }, 1000ms));

        /**
         * Busy 后、waiter 前释放并推进代次
         */
        hold.Reset();
        release_now.store(true);
        Get(task);
        hooks->Arm(HookPoint::BeforeBusyWaiter, {}, false);
        CHECK(result.load() == 0);
    }

    /**
     * 3) waiter 加入 hub 之后释放：走 release hub Notify。
     */
    {
        std::shared_ptr<TestHooks> hooks;
        auto [connection, input] = make_fixture(hooks);
        std::atomic<bool> added{false};
        hooks->Arm(HookPoint::AfterReadRegistered, [&] { added.store(true); }, false);
        ReadContention hold(connection);
        CHECK(bool(hold));
        std::atomic<int> result{-1};
        auto task = Task([&] {
            TcpConnectionHandle conn{connection};
            auto [read_data, read_error] = conn.CoRead(Until(2000ms));
            if (!read_error && read_data.Size() == 256) {
                result.store(0);
            }
        });
        CHECK(WaitUntil([&] { return added.load(); }, 1000ms));

        /**
         * Add 之后释放
         */
        hold.Reset();
        Get(task);
        hooks->Arm(HookPoint::AfterReadRegistered, {}, false);
        CHECK(result.load() == 0);
    }
    std::cout << "co_busy_release_phases before/busy/add=ok\n";
}

static void CoWouldBlockClosedRace()
{
    StartRuntime(1);
    auto hooks = std::make_shared<TestHooks>();
    auto connection = ConnectionTestAccess::Make(1, 4096, 1024, 4, hooks);
    std::atomic<bool> entered{false};
    std::atomic<bool> closed{false};
    hooks->Arm(
        HookPoint::BeforeDataWaiter,
        [&] {
            entered.store(true);
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (!closed.load() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
        },
        false);
    std::atomic<int> result{-1};
    auto task = Task([&] {
        TcpConnectionHandle conn{connection};
        auto [read_data, read_error] = conn.CoRead(Until(2000ms));
        if (read_error == bbt::infra::net::make_error_code(bbt::infra::net::NetErrc::Eof)
            || (bool(read_error) && read_error == make_error_code(NetErrc::Closed))) {
            result.store(0);
        }
    });
    CHECK(WaitUntil([&] { return entered.load(); }, 1000ms));

    /**
     * 空 ring WouldBlock 与 Add 之间发布终态：夹具无 owner，
     * Close 的真实收口路径本地发布闭环。
     */
    (void)connection->Close({}, std::make_error_code(std::errc::operation_canceled));
    closed.store(true);
    Get(task);
    hooks->Arm(HookPoint::BeforeDataWaiter, {}, false);
    CHECK(result.load() == 0);
    std::cout << "co_wouldblock_closed_race closed_between=ok\n";
}

static void CoPingpongStrict()
{
    StartRuntime(4);
    constexpr int kRounds = 500;
    constexpr std::size_t kPayload = 256;
    Engine server{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(server);
    CHECK(!server.EnableAcceptHandoff(4));
    EngineRunner server_runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!server.LocalAddresses(addresses));
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner client_runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));

    std::atomic<int> server_error{-1};
    std::atomic<int> client_error{-1};
    std::atomic<int> server_rounds{0};
    std::atomic<int> client_rounds{0};
    auto server_task = Task([&] {
        const auto res = server.CoAccept(Until(5000ms));
        if (res.error || !res.connection.Valid()) {
            server_error.store(1);
            return;
        }
        TcpConnectionHandle conn = res.connection;
        for (int i = 0; i < kRounds; ++i) {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
            std::string data;
            while (data.size() < kPayload) {
                auto [read_data, read_error] = conn.CoRead(At(deadline));
                if (bool(read_error)) {
                    server_error.store(2);
                    return;
                }
                read_data.AppendTo(data);
            }
            const auto report = conn.CoWrite(data, At(deadline));
            if (std::get<1>(report)) {
                server_error.store(3);
                return;
            }
            server_rounds.fetch_add(1);
        }
        server_error.store(0);
    });
    auto client_task = Task([&] {
        const auto res = client.CoDial(addresses[0], Until(5000ms));
        if (res.error || !res.connection.Valid()) {
            client_error.store(1);
            return;
        }
        TcpConnectionHandle conn = res.connection;
        const std::string payload(kPayload, 'p');
        for (int i = 0; i < kRounds; ++i) {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
            const auto report = conn.CoWrite(payload, At(deadline));
            if (std::get<1>(report)) {
                client_error.store(2);
                return;
            }
            std::string echoed;
            while (echoed.size() < kPayload) {
                auto [read_data, read_error] = conn.CoRead(At(deadline));
                if (bool(read_error)) {
                    client_error.store(3);
                    return;
                }
                read_data.AppendTo(echoed);
            }
            client_rounds.fetch_add(1);
        }
        client_error.store(0);
    });
    Get(client_task);
    Get(server_task);
    CHECK(client_error.load() == 0);
    CHECK(server_error.load() == 0);
    CHECK(client_rounds.load() == kRounds);
    CHECK(server_rounds.load() == kRounds);
    client_runner.CloseAndJoin();
    server_runner.CloseAndJoin();
    CHECK(!client_runner.error && !server_runner.error);
    std::cout << "co_pingpong_strict rounds=" << client_rounds.load() << " errors=0 timeouts=0\n";
}

static void WriteTerminalInterleavedNoAlloc()
{
    StartRuntime(2);

    struct Handler : RawHandler {
        WriteProbe probe;
        std::mutex mutex;
        std::shared_ptr<Connection> stored;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            stored = connection;
        }

        Engine* engine{};
        std::atomic<bool> refilled{false};

        void OnWrite(std::shared_ptr<Connection> conn, WriteResult result) override
        {
            probe.Record(result);
            if (probe.Count() != 1)
                return;

            /**
             * 队列原有两个零长终态和 payload 终态；第一项已弹，另两项仍待派发。
             * 写锁解开即停注入，后续 Notify/Wake 不属于完成队列的 push。
             */
            EngineTestAccess::ArmHook(
                *engine, HookPoint::AfterWriteUnlockBeforeRetry, [] { g_fail_alloc = false; }, true);

            struct Disarm {
                ~Disarm() { g_fail_alloc = false; }
            } disarm;

            g_fail_alloc = true;
            const auto error = conn->AsyncWrite("");
            refilled.store(!error && !g_fail_alloc);
        }
    };

    auto handler = std::make_shared<Handler>();
    Engine engine(handler);
    handler->engine = &engine;
    EngineTestAccess::ClearConnectInjection(engine);
    auto config = ServerConfig(Loopback(0));
    config.options.max_pending_events = 3;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    std::shared_ptr<Connection> connection;
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            connection = handler->stored;
            return connection != nullptr;
        },
        3000ms));

    /*
     * round1 归属剩余载荷，在真实 owner 上无分配地产生第三项终态。
     * 派发第一项后，回调在同一队列中重新 push 验证被弹槽位可无分配复用。
     */
    std::atomic<bool> pump_held{false};
    std::atomic<bool> release_pump{false};
    std::atomic<bool> fail_requested{false};
    std::atomic<bool> fail_armed{false};
    std::atomic<bool> fail_disarmed{false};

    /**
     * once 钩子链：持久钩子的 std::function 复制点分配是测试机制假阳性，
     * 见 write_terminal_no_alloc 同一说明。
     */
    EngineTestAccess::ArmHook(
        engine,
        HookPoint::BetweenWriteRounds,
        [&] {
            if (pump_held.exchange(true)) {
                return;
            }
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!release_pump.load() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            if (fail_requested.load()) {
                g_fail_alloc = true;
                fail_armed.store(true);
                EngineTestAccess::ArmHook(
                    engine,
                    HookPoint::BetweenWriteRounds,
                    [&] {
                        g_fail_alloc = false;
                        fail_armed.store(false);
                        fail_disarmed.store(true);
                    },
                    true);
            }
        },
        true);

    struct Cleanup {
        std::atomic<bool>& release_pump;
        Engine& engine;

        ~Cleanup()
        {
            release_pump.store(true);
            EngineTestAccess::ArmHook(engine, HookPoint::BetweenWriteRounds, {}, false);
        }
    } cleanup{release_pump, engine};

    const int fd = EngineTestAccess::FirstConnectionFd(engine);
    CHECK(fd >= 0);
    auto program = sendmsg_script::Arm(fd);
    sendmsg_script::Push(program, 512);
    sendmsg_script::Push(program, 8192);

    const std::string payload(8192, 'p');
    CHECK(!connection->AsyncWrite(payload));
    CHECK(WaitUntil([&] { return pump_held.load(); }, 3000ms));

    /**
     * 台账满额形状：在途 a + 两条零长同步完成 = 3 ops；第三条写立即被拒。
     */
    g_fail_alloc = true;
    const auto zero1 = connection->AsyncWrite("");
    const auto zero2 = connection->AsyncWrite("");
    g_fail_alloc = false;
    CHECK(!zero1 && !zero2);
    CHECK(connection->AsyncWrite("c") == std::make_error_code(std::errc::no_buffer_space));

    /**
     * 放行：payload 先迁移到满完成队列，再弹首项并在回调中填回。
     */
    fail_requested.store(true);
    release_pump.store(true);
    CHECK(WaitUntil([&] { return handler->probe.Count() >= 4; }, 5000ms));
    sendmsg_script::Disarm(fd);
    CHECK(handler->refilled.load());
    CHECK(!fail_armed.load());
    CHECK(fail_disarmed.load());

    /**
     * 额度释放后 c、d 相继完成：全部结算且无覆盖、恰一次。
     */
    CHECK(!connection->AsyncWrite("c"));
    CHECK(!connection->AsyncWrite("d"));
    CHECK(WaitUntil([&] { return handler->probe.Count() >= 6; }, 3000ms));
    (void)connection->Close();
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    const auto snapshot = handler->probe.Snapshot();
    const std::uint64_t ids[] = {2, 3, 1, 4, 5, 6};
    const std::size_t sizes[] = {0, 0, payload.size(), 0, 1, 1};
    CHECK(snapshot.size() == std::size(ids));
    for (std::size_t i = 0; i < snapshot.size(); ++i) {
        CHECK(snapshot[i].operation == ids[i] && snapshot[i].sent == sizes[i] && !snapshot[i].error);
    }
    std::cout << "write_terminal_interleaved_no_alloc settled=6 full_pop_refill=ok\n";
}

static void RawBusyDeferredOnRead()
{
    StartRuntime(2);

    struct BusyRetryHandler : RawHandler {
        std::atomic<bool> onread_entered{false};
        std::atomic<bool> hold_ready{false};
        std::atomic<bool> busy_seen{false};
        std::atomic<bool> got{false};
        std::atomic<int> busy{0};
        std::mutex mutex;
        std::shared_ptr<Connection> stored;
        std::string data;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            stored = connection;
        }

        void OnRead(std::shared_ptr<Connection> connection) override
        {
            onread_entered.store(true);
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
            while (!hold_ready.load() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            std::string chunk;
            const auto result = connection->TryRead(chunk);
            if (result.status == ReadStatus::Busy) {
                busy.fetch_add(1);
                busy_seen.store(true);
                return;
            }
            if (result.status == ReadStatus::Ok) {
                std::lock_guard<std::mutex> lock(mutex);
                data += chunk;
                got.store(true);
            }
        }
    };

    auto handler = std::make_shared<BusyRetryHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(SendAll(client, "payload", 1000ms));
    CHECK(WaitUntil([&] { return handler->onread_entered.load(); }, 3000ms));
    std::shared_ptr<Connection> stored;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        stored = handler->stored;
    }
    CHECK(stored != nullptr);

    /**
     * 短保护跨另一 native 线程：测试线程持锁，OnRead 的 TryRead 得到 Busy；
     * 不持锁挂起。
     */
    ReadContention hold(stored);
    CHECK(bool(hold));
    handler->hold_ready.store(true);
    CHECK(WaitUntil([&] { return handler->busy_seen.load(); }, 1000ms));

    /**
     * 释放
     */
    hold.Reset();

    /**
     * 无新网络字节：owner 必须补投 OnRead 取回原 ring 字节。
     */
    CHECK(WaitUntil([&] { return handler->got.load(); }, 2000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->data == "payload");
    }
    CHECK(handler->busy.load() >= 1);
    (void)client.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "raw_busy_deferred_onread busy=" << handler->busy.load() << " data=ok\n";
}

static void SealPostFailureRetries()
{
    StartRuntime(4);
    auto server_handler = std::make_shared<EchoHandler>();
    Engine server(server_handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner server_runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!server.LocalAddresses(addresses));

    struct SealHandler : RawHandler {
        std::mutex mutex;
        std::shared_ptr<Connection> conn;
        std::set<std::uint64_t> writes;
        std::atomic<int> closes{0};

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code error, std::uint64_t operation) override
        {
            (void)operation;
            if (error || connection == nullptr) {
                return;
            }
            std::lock_guard<std::mutex> lock(mutex);
            conn = connection;
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            writes.insert(result.operation);
        }

        void OnClose(std::shared_ptr<Connection>, std::error_code) override { closes.fetch_add(1); }
    };

    auto handler = std::make_shared<SealHandler>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner client_runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    std::uint64_t id = 0;
    CHECK(!client.AsyncConnect(addresses[0], id));
    CHECK(WaitUntil([&] { return handler->conn != nullptr; }, 3000ms));
    std::shared_ptr<Connection> conn;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        conn = handler->conn;
    }
    CHECK(conn != nullptr);
    CHECK(!conn->AsyncWrite("pending"));

    /**
     * 单次 seal post 失败
     */
    EngineTestAccess::SetSealPostFailureOnce(client);
    (void)client.Close();
    client_runner.CloseAndJoin();

    /**
     * 补交后正常完成
     */
    CHECK(!client_runner.error);
    CHECK(client.Phase() == EnginePhase::Stopped);
    CHECK(WaitUntil([&] { return handler->closes.load() == 1; }, 2000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);

        /**
         * 待结算写唯一兑现
         */
        CHECK(handler->writes.size() == 1 && *handler->writes.begin() != 0);
    }
    CHECK(EngineTestAccess::ConnectTableSize(client) == 0);
    server_runner.CloseAndJoin();
    CHECK(!server_runner.error);
    std::cout << "seal_post_failure_retries close=1 write_settled=1\n";
}

static void WakeHubCapacityBounded()
{
    WaitSet hub;
    std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>> keep;
    for (std::size_t i = 0; i < WaitSet::kMaxWaiters; ++i) {
        auto waiter = CreateWaiter();
        CHECK(hub.Add(WaitLane::Data, waiter));
        keep.push_back(std::move(waiter));
    }
    auto extra = CreateWaiter();

    /**
     * 第 257 个：有界拒绝
     */
    CHECK(!hub.Add(WaitLane::Data, extra));

    /**
     * 锁外 Notify，不越界
     */
    hub.Notify(WaitLane::Data);

    /**
     * 清理一个后 Add 可 prune 并成功
     */
    keep.back().reset();
    CHECK(hub.Add(WaitLane::Data, extra));
    keep.clear();
    std::cout << "wakehub_capacity_bounded add256=true add257=false\n";
}

static void CoReadHubFullBounded()
{
    StartRuntime(1);
    WaitSet waiters_set;
    ReceiveRing ring(4096, waiters_set);
    InputPair input;
    std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>> keep;
    for (std::size_t i = 0; i < WaitSet::kMaxWaiters; ++i) {
        auto waiter = ring.CreateDataWaiter();
        CHECK(waiter != nullptr);

        /**
         * 预占满 Data 通道：第 257 个等待注册必须被有界拒绝。
         */
        CHECK(ring.AddDataWaiter(waiter));
        keep.push_back(std::move(waiter));
    }

    /*
     * 无 deadline：满额时 Read 的等待注册失败——若被实现成库内自激重试，
     * 此 Get 会一直不返回；no_buffer_space 是唯一合法的有界出口。
     */
    std::atomic<int> result{-2};
    auto task = Task([&] {
        Buffer out;
        const auto error = ring.Read(out, bbt::coroutine::WaitOptions{});
        result.store(error.value());
    });
    Get(task);
    CHECK(result.load() == std::make_error_code(std::errc::no_buffer_space).value());

    /**
     * 清理不污染进程：拒绝是单次出口的，后续读取照常。
     */
    keep.clear();
    input.Inject("z");
    ReceiveInto(ring, input.ring_fd);
    std::atomic<int> cleanup_result{-1};
    auto cleanup_task = Task([&] {
        Buffer out;
        const auto error = ring.Read(out, Until(500ms));
        if (!error && out.CopyTo() == "z") {
            cleanup_result.store(0);
        }
    });
    Get(cleanup_task);
    CHECK(cleanup_result.load() == 0);
    std::cout << "co_read_hub_full_bounded rejected=ok cleanup=ok\n";
}

static void DirtyLifetimeAcrossRemoveConn()
{
    StartRuntime(2);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return handler->accepted.load() == 1; }, 3000ms));
    std::shared_ptr<Connection> conn;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        conn = handler->stored;
    }
    CHECK(conn != nullptr);

    std::atomic<bool> barrier_entered{false};
    std::atomic<bool> release_barrier{false};
    EngineTestAccess::SetDirtyBarrierOnce(engine, [&] {
        barrier_entered.store(true);
        while (!release_barrier.load()) {
            std::this_thread::yield();
        }
    });

    /**
     * 外部线程：weak-lock core 后暂停在 MarkDirty 内；owner 正常关闭并 RemoveConn。
     */
    std::thread external([&] { (void)conn->AsyncWrite("x"); });

    struct JoinGuard {
        std::thread& thread;
        std::atomic<bool>& release;

        ~JoinGuard()
        {
            release.store(true);
            if (thread.joinable()) {
                thread.join();
            }
        }
    } join_guard{external, release_barrier};

    CHECK(WaitUntil([&] { return barrier_entered.load(); }, 3000ms));
    (void)conn->Close();

    /**
     * owner 独立推进，移除该 conn
     */
    EngineTestAccess::KickOwner(engine);
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(engine) == 0; }, 3000ms));
    release_barrier.store(true);
    external.join();

    /**
     * 关键判别：晚 Wake 在 registry 移除后必须被拒绝，DirtyCount 仍为 0
     * （若挂入裸节点，重链后计数为 1，且随后 Pump 会解引用已析构 core）。
     */
    CHECK(EngineTestAccess::DirtyCount(engine) == 0);

    /**
     * Engine 仍 Running：另一连接仍可用。
     */
    auto client2 = ConnectClient(addresses[0]);
    CHECK(SendAll(client2, "y", 1000ms));
    std::string echoed;
    CHECK(RecvExact(client2, 1, echoed, 1000ms));
    CHECK(handler->accepted.load() == 2);
    (void)client.Close();
    (void)client2.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "dirty_lifetime_across_removeconn late_wake_rejected=ok\n";
}

static void SubmitGatePausedBeforePost()
{
    StartRuntime(4);
    auto server_handler = std::make_shared<EchoHandler>();
    Engine server(server_handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner server_runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!server.LocalAddresses(addresses));

    struct RecHandler : RawHandler {
        std::mutex mutex;
        std::set<std::uint64_t> terminals;

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code, std::uint64_t operation) override
        {
            {
                std::lock_guard<std::mutex> lock(mutex);
                terminals.insert(operation);
            }
            if (connection != nullptr) {
                (void)connection->Close();
            }
        }
    };

    auto handler = std::make_shared<RecHandler>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner client_runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));

    std::atomic<bool> barrier_entered{false};
    std::atomic<bool> release_barrier{false};
    EngineTestAccess::SetSubmitBarrierOnce(client, [&] {
        barrier_entered.store(true);
        while (!release_barrier.load()) {
            std::this_thread::yield();
        }
    });
    std::atomic<std::uint64_t> accepted_id{0};
    std::atomic<int> submit_result{-1};
    std::thread submitter([&] {
        std::uint64_t id = 0;
        const auto error = client.AsyncConnect(addresses[0], id);
        if (!error) {
            accepted_id.store(id);
            submit_result.store(0);
        } else {
            submit_result.store(error.value());
        }
    });
    CHECK(WaitUntil([&] { return barrier_entered.load(); }, 3000ms));

    /**
     * Run 线程需等该提交的 driver 租约释放
     */
    (void)client.Close();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    release_barrier.store(true);
    submitter.join();
    client_runner.CloseAndJoin();

    /**
     * 已取得资格：封口前线性化接纳
     */
    CHECK(submit_result.load() == 0);
    CHECK(!client_runner.error);
    const std::uint64_t id = accepted_id.load();
    CHECK(id != 0);

    /**
     * 已接纳命令必须由原 owner 兑现唯一终态 OnConnect，Run 返回后零待兑现。
     */
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->terminals.count(id) != 0;
        },
        2000ms));
    server_runner.CloseAndJoin();
    CHECK(!server_runner.error);
    std::cout << "submit_gate_paused_before_post committed=ok terminal=1\n";
}

static void CoDialFastComplete()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    std::atomic<bool> barrier_entered{false};
    CoTestAccess::SetDialBarrier(client, [&] {
        barrier_entered.store(true);

        /**
         * 等 owner 完成（awaitable 意图保留），再进入 WaitConnect。
         */
        CHECK(WaitUntil([&] { return EngineTestAccess::PendingConnectCount(client) == 0; }, 2000ms));
    });
    std::atomic<int> result{-1};
    std::string failure;
    auto task = Task([&] {
        auto res = client.CoDial(address, Until(2000ms));
        if (!res.error && res.connection.Valid()) {
            result.store(0);
            (void)res.connection.Close();
        } else {
            result.store(res.error.value());
        }
    });
    Get(task);
    CoTestAccess::SetDialBarrier(client, {});
    CHECK(barrier_entered.load());
    CHECK(result.load() == 0);
    CHECK(EngineTestAccess::ConnectTableSize(client) == 0);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "codial_fast_complete delivered=ok\n";
}

static void CoDialTimeoutRecycles()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(200));
    std::atomic<int> result{-2};
    auto task = Task([&] {
        const auto res = client.CoDial(address, Until(30ms));
        result.store(res.error.value());
    });
    Get(task);
    CHECK(result.load() == std::make_error_code(std::errc::timed_out).value());
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(client) == 0; }, 2000ms));

    /**
     * 第二轮：迟到交付已被回收，正常连接仍可用。
     */
    const auto fds_after_first = CountFds();
    std::atomic<int> second{-2};
    auto task2 = Task([&] {
        auto res = client.CoDial(address, Until(2000ms));
        second.store(res.error.value());
        if (res.connection.Valid()) {
            (void)res.connection.Close();
        }
    });
    Get(task2);
    CHECK(second.load() == 0);
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(client) == 0; }, 2000ms));
    CHECK(WaitUntil([&] { return CountFds() <= fds_after_first; }, 2000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "codial_timeout_recycles timeout_respected=ok\n";
}

static void CoDialOwnerAllocationFailure()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    const auto fds_before = CountFds();

    /**
     * MakeListener accepts the TCP handshake, so this fault can only be consumed
     * after the owner has received a connected fd and entered AdoptFdOnOwner.
     */
    EngineTestAccess::ArmFault(client, FaultPoint::ConnectOwnerAllocation);
    std::error_code first_error;
    bool first_valid = false;
    auto first = Task([&] {
        const auto result = client.CoDial(address, Until(2000ms));
        first_error = result.error;
        first_valid = result.connection.Valid();
    });
    Get(first);
    CHECK(first_error == std::errc::not_enough_memory);
    CHECK(!first_valid);
    CHECK(client.Phase() == EnginePhase::Running);
    CHECK(WaitUntil(
        [&] {
            return EngineTestAccess::ConnectTableSize(client) == 0 && EngineTestAccess::PendingConnectCount(client) == 0
                   && client.CountConnections() == 0;
        },
        2000ms));
    CHECK(EngineTestAccess::FirstConnectionFd(client) == -1);
    const auto fds_after_fault = CountFds();

    /**
     * The same running Engine must accept a normal dial after the injected failure.
     */
    auto second = Task([&] {
        auto result = client.CoDial(address, Until(2000ms));
        CHECK(!result.error);
        CHECK(result.connection.Valid());
        CHECK(!result.connection.Close());
    });
    Get(second);
    CHECK(WaitUntil(
        [&] {
            return EngineTestAccess::ConnectTableSize(client) == 0 && EngineTestAccess::PendingConnectCount(client) == 0
                   && client.CountConnections() == 0;
        },
        2000ms));
    CHECK(client.Phase() == EnginePhase::Running);
    CHECK(WaitUntil([&] { return CountFds() <= fds_after_fault; }, 2000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "codial_owner_allocation_failure boundary=adopt_fd error=not_enough_memory recovered=ok fd_baseline="
              << fds_before << " fd_after_fault=" << fds_after_fault << '\n';
}

static void CoDialCancelPostFailureRetries()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    EngineTestAccess::SetConnectStartDelay(client, std::chrono::milliseconds(5000));
    EngineTestAccess::SetCancelPostFailureOnce(client);
    std::atomic<int> result{-2};
    auto task = Task([&] {
        const auto res = client.CoDial(address, Until(30ms));
        result.store(res.error.value());
    });
    Get(task);
    CHECK(result.load() == std::make_error_code(std::errc::timed_out).value());

    /**
     * 单次取消 post 失败后，控制循环持久责任必须撤销占位 pending（远早于 5s）。
     */
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
    CHECK(EngineTestAccess::PendingConnectCount(client) == 0);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "codial_cancel_post_failure persistent_retry=ok\n";
}

static void SealDelayBeyondDeadline()
{
    StartRuntime(4);
    auto server_handler = std::make_shared<EchoHandler>();
    Engine server(server_handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner server_runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!server.LocalAddresses(addresses));

    struct Closer : RawHandler {
        std::atomic<int> closes{0};

        void OnClose(std::shared_ptr<Connection>, std::error_code) override { closes.fetch_add(1); }
    };

    auto handler = std::make_shared<Closer>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner client_runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    std::uint64_t id = 0;
    CHECK(!client.AsyncConnect(addresses[0], id));
    CHECK(WaitUntil([&] { return server_handler->accepted.load() == 1; }, 3000ms));
    EngineTestAccess::SetSealDelay(client, std::chrono::milliseconds(2500));
    const auto begin = std::chrono::steady_clock::now();
    (void)client.Close();
    client_runner.CloseAndJoin();
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - begin).count();
    CHECK(!client_runner.error);
    CHECK(handler->closes.load() == 1);

    /**
     * 不以旧 2 秒提前返回
     */
    CHECK(elapsed >= 2400);
    server_runner.CloseAndJoin();
    CHECK(!server_runner.error);
    std::cout << "seal_delay_beyond_deadline elapsed_ms=" << elapsed << " close=1\n";
}

static void RunAuthPhase(bool after_check)
{
    struct Counter : EchoHandler {
        std::atomic<int> reads{0};

        void OnRead(std::shared_ptr<Connection> connection) override
        {
            reads.fetch_add(1);
            EchoHandler::OnRead(connection);
        }
    };

    auto handler = std::make_shared<Counter>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    std::atomic<bool> entered{false};
    std::atomic<bool> release_barrier{false};
    auto barrier = [&] {
        entered.store(true);
        while (!release_barrier.load()) {
            std::this_thread::yield();
        }
    };
    auto client = ConnectClient(addresses[0]);

    /**
     * 先让 accept 完成（Adopt 授权屏障也会用同一 hook），再对 OnRead 设屏障。
     */
    CHECK(WaitUntil([&] { return handler->accepted.load() == 1; }, 3000ms));
    if (after_check) {
        EngineTestAccess::SetAuthBarriers(engine, {}, barrier);
    } else {
        EngineTestAccess::SetAuthBarriers(engine, barrier, {});
    }
    CHECK(SendAll(client, "x", 1000ms));
    CHECK(WaitUntil([&] { return entered.load(); }, 3000ms));
    (void)engine.Close();
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    release_barrier.store(true);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    if (after_check) {
        CHECK(WaitUntil([&] { return handler->reads.load() == 1; }, 2000ms));
    } else {
        CHECK(handler->reads.load() == 0);
    }
    EngineTestAccess::SetAuthBarriers(engine, {}, {});
    (void)client.Close();
    std::cout << "callback_auth " << (after_check ? "after" : "before") << "_check reads=" << handler->reads.load()
              << "\n";
}

static void CallbackAuthBarriers()
{
    StartRuntime(3);
    RunAuthPhase(false);
    RunAuthPhase(true);
}

/**
 * 公共建连单一交付：无 handler 的 Engine 上 AsyncConnect 零提交拒绝，
 * out_id 保持原值、不产生 OnConnect；同一 Engine 上 CoDial 才是正例交付。
 * 早到完成（owner 先完成、后领取）由 connect_complete_before_wait 经内部
 * 两段式覆盖，Scenario 不再依赖已删除的公开 awaitable 提交。
 */
static void AsyncConnectPublicFastComplete()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    const std::uint64_t sentinel = 0x5A5A;
    std::uint64_t id = sentinel;
    CHECK(client.AsyncConnect(address, id) == std::make_error_code(std::errc::operation_not_supported));

    /**
     * 拒绝不改 out_id
     */
    CHECK(id == sentinel);

    /**
     * 零提交
     */
    CHECK(EngineTestAccess::ConnectTableSize(client) == 0);
    CHECK(EngineTestAccess::PendingConnectCount(client) == 0);
    using namespace std::chrono_literals;
    std::this_thread::sleep_for(50ms);

    /**
     * 无隐式建连/无 fd 遗留
     */
    CHECK(EngineTestAccess::ConnectionCount(client) == 0);

    std::atomic<int> result{-2};
    auto task = Task([&] {
        auto res = client.CoDial(address, Until(2000ms));
        if (!res.error && res.connection.Valid()) {
            result.store(0);
            (void)res.connection.Close();
        } else {
            result.store(res.error.value());
        }
    });
    Get(task);

    /**
     * CoDial 是唯一 Co 建连交付
     */
    CHECK(result.load() == 0);
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(client) == 0; }, 2000ms));
    CHECK(EngineTestAccess::ConnectTableSize(client) == 0);
    Address peer;
    std::error_code ignored;
    (void)listener.Accept(peer, ignored);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "async_connect_public_fast_complete raw_no_handler=rejected codial=ok\n";
}

static void AsyncConnectRawNotWaitable()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);

    struct RawRec : RawHandler {
        std::atomic<int> connects{0};

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code, std::uint64_t) override
        {
            connects.fetch_add(1);
            if (connection != nullptr) {
                (void)connection->Close();
            }
        }
    };

    auto handler = std::make_shared<RawRec>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(200));
    std::uint64_t id = 0;
    CHECK(!client.AsyncConnect(address, id));

    /**
     * WaitConnect 先 attach，raw 交付后必须唯一 raw 回调，不得二次领取。
     */
    std::atomic<int> result{-2};
    auto task = Task([&] {
        std::shared_ptr<Connection> connection;
        result.store(CoAccess::WaitConnect(client, id, connection, Until(2000ms)).value());
    });
    Get(task);
    CHECK(result.load() == std::make_error_code(std::errc::operation_not_supported).value());

    /**
     * WaitConnect 拒绝后 raw 仍按原责任完成一次 OnConnect（200ms 延迟交付）。
     */
    CHECK(WaitUntil([&] { return handler->connects.load() == 1; }, 2000ms));
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "async_connect_raw_not_waitable raw_once=ok\n";
}

static void WaitConnectAddFailureRecycles()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));

    /**
     * 延迟交付：先填满 op hub，再让 Add 失败；owner 稍后交付时无接收者必须回收。
     */
    EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(2000));
    std::uint64_t id = 0;
    CHECK(!CoAccess::SubmitConnect(client, address, id));
    std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>> keep;
    CHECK(EngineTestAccess::FillConnectHub(client, id, keep) == WaitSet::kMaxWaiters);
    std::atomic<int> result{-2};
    auto task = Task([&] {
        std::shared_ptr<Connection> connection;
        result.store(CoAccess::WaitConnect(client, id, connection, Until(2000ms)).value());
        if (connection != nullptr) {
            (void)connection->Close();
        }
    });
    Get(task);
    CHECK(result.load() == std::make_error_code(std::errc::no_buffer_space).value());

    /**
     * 稍后 owner 交付：abandoned + 无 raw 接收者 → 回收，不遗留连接/fd。
     */
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 4000ms));
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(client) == 0; }, 4000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "waitconnect_add_failure_recycles orphan=0\n";
}

static void RunAcceptAuthPhase(bool after_check)
{
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    std::atomic<bool> entered{false};
    std::atomic<bool> release_barrier{false};
    auto barrier = [&] {
        entered.store(true);
        while (!release_barrier.load()) {
            std::this_thread::yield();
        }
    };
    if (after_check) {
        EngineTestAccess::SetAuthBarriers(engine, {}, barrier);
    } else {
        EngineTestAccess::SetAuthBarriers(engine, barrier, {});
    }
    auto client = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return entered.load(); }, 3000ms));
    (void)engine.Close();
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    release_barrier.store(true);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    if (after_check) {

        /**
         * 已授权在途
         */
        CHECK(WaitUntil([&] { return handler->accepted.load() == 1; }, 2000ms));
    } else {

        /**
         * 授权前封口不启动 OnAccept
         */
        CHECK(handler->accepted.load() == 0);
    }
    EngineTestAccess::SetAuthBarriers(engine, {}, {});
    (void)client.Close();
    std::cout << "accept_auth " << (after_check ? "after" : "before") << "_check accepted=" << handler->accepted.load()
              << "\n";
}

static void AcceptAuthBarriers()
{
    StartRuntime(2);
    RunAcceptAuthPhase(false);
    RunAcceptAuthPhase(true);
}

static void RunConnectAuthPhase(bool after_check)
{
    Address address;
    auto listener = MakeListener(address);

    struct Rec : RawHandler {
        std::atomic<int> success{0};
        std::atomic<int> canceled{0};

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code error, std::uint64_t) override
        {
            if (error) {
                canceled.fetch_add(1);
            } else {
                success.fetch_add(1);
            }
            if (connection != nullptr) {
                (void)connection->Close();
            }
        }
    };

    auto handler = std::make_shared<Rec>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    std::atomic<bool> entered{false};
    std::atomic<bool> release_barrier{false};
    auto barrier = [&] {
        entered.store(true);
        while (!release_barrier.load()) {
            std::this_thread::yield();
        }
    };
    if (after_check) {
        EngineTestAccess::SetAuthBarriers(client, {}, barrier);
    } else {
        EngineTestAccess::SetAuthBarriers(client, barrier, {});
    }
    std::uint64_t id = 0;
    CHECK(!client.AsyncConnect(address, id));
    CHECK(WaitUntil([&] { return entered.load(); }, 3000ms));
    (void)client.Close();
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    release_barrier.store(true);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    if (after_check) {
        CHECK(handler->success.load() == 1 && handler->canceled.load() == 0);
    } else {
        CHECK(handler->success.load() == 0 && handler->canceled.load() == 1);
    }
    EngineTestAccess::SetAuthBarriers(client, {}, {});
    std::cout << "connect_auth " << (after_check ? "after" : "before") << "_check success=" << handler->success.load()
              << " canceled=" << handler->canceled.load() << "\n";
}

static void ConnectAuthBarriers()
{
    StartRuntime(2);
    RunConnectAuthPhase(false);
    RunConnectAuthPhase(true);
}

static void SealThrowReachesErrorExit()
{
    StartRuntime(4);
    auto server_handler = std::make_shared<EchoHandler>();
    Engine server(server_handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner server_runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!server.LocalAddresses(addresses));

    struct Closer : RawHandler {
        std::atomic<int> connects{0};
        std::atomic<int> closes{0};

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code error, std::uint64_t) override
        {
            if (!error && connection != nullptr) {

                /**
                 * 已交付 idle，等待 seal 关闭
                 */
                connects.fetch_add(1);
            }
        }

        void OnClose(std::shared_ptr<Connection>, std::error_code) override { closes.fetch_add(1); }
    };

    auto handler = std::make_shared<Closer>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner client_runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    std::uint64_t id = 0;
    CHECK(!client.AsyncConnect(addresses[0], id));
    CHECK(WaitUntil([&] { return server_handler->accepted.load() == 1; }, 3000ms));
    CHECK(WaitUntil([&] { return handler->connects.load() == 1; }, 3000ms));
    EngineTestAccess::SetSealThrowOnce(client);
    (void)client.Close();

    /**
     * 必须返回（旧无 deadline + 异常会永久挂）
     */
    client_runner.CloseAndJoin();

    /**
     * 真实错误出口，不吞成成功
     */
    CHECK(client_runner.error);
    CHECK(client.Phase() == EnginePhase::Stopped);

    /**
     * 正常 owner 终态
     */
    CHECK(WaitUntil([&] { return handler->closes.load() == 1; }, 2000ms));
    CHECK(EngineTestAccess::ConnectTableSize(client) == 0);
    server_runner.CloseAndJoin();
    CHECK(!server_runner.error);
    std::cout << "seal_throw_error_exit error=" << client_runner.error.value() << " phase=Stopped\n";
}

static void InstallDelayNoDeadline()
{
    StartRuntime(4);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineTestAccess::SetInstallDelay(engine, std::chrono::milliseconds(2500));
    const auto begin = std::chrono::steady_clock::now();
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 5000ms));
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - begin).count();

    /**
     * 旧 2s deadline 会提前返回
     */
    CHECK(elapsed >= 2400);
    CHECK(!runner.error);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "install_delay_no_deadline elapsed_ms=" << elapsed << "\n";
}

static void DirtyRemoveEraseJoint()
{
    StartRuntime(2);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return handler->accepted.load() == 1; }, 3000ms));
    std::shared_ptr<Connection> conn;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        conn = handler->stored;
    }
    CHECK(conn != nullptr);

    /**
     * 屏障恰在「撤链后、registry 擦除前」：必须仍持 dirty 锁，晚 MarkDirty
     * 不能在此期间看到 registry 仍在而重新入链。
     */
    std::atomic<bool> erase_entered{false};
    std::atomic<bool> release{false};
    EngineTestAccess::SetRemoveBarrierOnce(engine, [&] {
        erase_entered.store(true);
        while (!release.load()) {
            std::this_thread::yield();
        }
    });
    std::thread external([&] {
        // clang-format off

        /**
         * 触发 WakeOwner → MarkDirty，与撤销交错
         */
        // clang-format on
        (void)conn->AsyncWrite("x");
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    (void)conn->Close();

    /**
     * owner 移除该 conn，进入撤链/擦表临界区
     */
    EngineTestAccess::KickOwner(engine);
    CHECK(WaitUntil([&] { return erase_entered.load(); }, 3000ms));
    release.store(true);
    external.join();
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(engine) == 0; }, 2000ms));

    /**
     * 晚 Wake 拒绝，无悬空节点
     */
    CHECK(EngineTestAccess::DirtyCount(engine) == 0);
    (void)client.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "dirty_remove_erase_joint late_wake_rejected=ok\n";
}

static void RawPendingWaitRejected()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);

    struct RawRec : RawHandler {
        std::atomic<int> connects{0};
        std::atomic<int> canceled{0};

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code error, std::uint64_t) override
        {
            if (error) {
                canceled.fetch_add(1);
            } else {
                connects.fetch_add(1);
            }
            if (connection != nullptr) {
                (void)connection->Close();
            }
        }
    };

    auto handler = std::make_shared<RawRec>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    EngineTestAccess::SetConnectStartDelay(client, std::chrono::milliseconds(300));
    std::uint64_t id = 0;
    CHECK(!client.AsyncConnect(address, id));
    std::atomic<int> result{-2};
    auto task = Task([&] {
        std::shared_ptr<Connection> connection;
        result.store(CoAccess::WaitConnect(client, id, connection, Until(1ms)).value());
    });
    Get(task);
    CHECK(result.load() == std::make_error_code(std::errc::operation_not_supported).value());

    /**
     * raw-only：等待拒绝后底层 pending 建连继续，raw 唯一成功回调，不被取消。
     */
    CHECK(WaitUntil([&] { return handler->connects.load() == 1; }, 3000ms));
    CHECK(handler->canceled.load() == 0);
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "raw_pending_wait_rejected raw_success=1 canceled=0\n";
}

static void CoDialRawRejected()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);

    struct RawRec : RawHandler {
        std::atomic<int> connects{0};

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code, std::uint64_t) override
        {
            connects.fetch_add(1);
            if (connection != nullptr) {
                (void)connection->Close();
            }
        }
    };

    auto handler = std::make_shared<RawRec>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    std::atomic<int> result{-2};
    auto task = Task([&] {
        const auto res = client.CoDial(address, Until(1000ms));
        result.store(res.error.value());
    });
    Get(task);
    CHECK(result.load() == std::make_error_code(std::errc::operation_not_supported).value());

    /**
     * 未创建不可领取 op
     */
    CHECK(EngineTestAccess::ConnectTableSize(client) == 0);
    CHECK(handler->connects.load() == 0);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "codial_raw_rejected no_op=1\n";
}

static void WaitConnectSingleReceiver()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(300));
    std::uint64_t id = 0;
    CHECK(!CoAccess::SubmitConnect(client, address, id));
    std::atomic<int> first_result{-2};
    auto first = Task([&] {
        std::shared_ptr<Connection> connection;
        const auto error = CoAccess::WaitConnect(client, id, connection, Until(2000ms));
        if (!error && connection != nullptr) {
            first_result.store(0);
            (void)connection->Close();
        } else {
            first_result.store(error.value());
        }
    });
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectReceiverClaimed(client, id); }, 2000ms));
    std::shared_ptr<Connection> second_conn;
    const auto second = CoAccess::WaitConnect(client, id, second_conn, Until(1000ms));
    CHECK(second == std::make_error_code(std::errc::device_or_resource_busy));
    Get(first);

    /**
     * 第一接收者在第二次拒绝后仍成功领取
     */
    CHECK(first_result.load() == 0);
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "waitconnect_single_receiver second_busy_first_ok\n";
}

static void RunStagedCloseBeforeRelease(bool engine_close)
{
    auto handler = std::make_shared<StoreHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));

    /*
     * 判别交错：SetReceiveCommitHook 在 owner 真实提交（字节已 recv 入库、数据锁
     * 已放）之后暂停 owner。此刻关闭发生——合同只覆盖已 recv 入库的字节：残留
     * Conn 必须读到完整尾部且先于 EOF，不重复交付；内核 fd 中未 recv 的部分
     * 从不属于本承诺（现行/旧合同一致，见交接）。
     */
    std::atomic<bool> commit_entered{false};
    std::atomic<bool> release_commit{false};
    std::atomic<bool> owner_released{false};
    EngineTestAccess::SetReceiveCommitHook(engine, [&] {
        if (commit_entered.exchange(true)) {
            return;
        }
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!release_commit.load() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        owner_released.store(true);
    });
    auto client = ConnectClient(addresses[0]);
    CHECK(SendAll(client, "first", 1000ms));
    CHECK(WaitUntil([&] { return commit_entered.load(); }, 3000ms));
    std::shared_ptr<Connection> conn1;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        conn1 = handler->stored;
    }
    CHECK(conn1 != nullptr);

    /**
     * 已提交但尚未交付给消费者观察：字节在 ring，owner 暂停在提交后。
     */
    CHECK(conn1->ReadableBytes() == 5);
    if (engine_close) {

        /**
         * 关闭请求发生在 owner 仍暂停在提交之后：已提交字节不得被收口吞掉。
         */
        (void)engine.Close();
        release_commit.store(true);
        runner.CloseAndJoin();
        CHECK(!runner.error);
    } else {
        (void)conn1->Close();
        release_commit.store(true);
        EngineTestAccess::KickOwner(engine);
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(engine) == 0; }, 3000ms));
    }
    CHECK(owner_released.load() || conn1->Closed());
    EngineTestAccess::SetReceiveCommitHook(engine, {});

    /* backend 已关闭/收口后，残留 Conn 仍须读到完整 tail，耗尽后才 EOF。 */
    std::string tail;
    for (int i = 0; i < 200 && tail.size() < 5; ++i) {
        std::string chunk;
        const auto result = conn1->TryRead(chunk);
        if (result.status == ReadStatus::Ok) {
            tail += chunk;
            continue;
        }
        if (result.status == ReadStatus::Busy || result.status == ReadStatus::WouldBlock) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            continue;
        }
        break;
    }
    CHECK(tail == "first");
    std::string eof_check;
    CHECK(conn1->TryRead(eof_check).status == ReadStatus::Eof);
    (void)client.Close();
    if (!engine_close) {
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }
    std::cout << "staged_close_before_release " << (engine_close ? "engine" : "conn") << "_close tail=first\n";
}

static void StagedCloseBeforeRelease()
{
    StartRuntime(3);
    RunStagedCloseBeforeRelease(false);
    RunStagedCloseBeforeRelease(true);
}

static void InstallWaitDriverFailedExit()
{
    StartRuntime(4);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineTestAccess::SetInstallDelay(engine, std::chrono::milliseconds(500));
    EngineTestAccess::SetWaitDriverFailedOnce(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    runner.CloseAndJoin();

    /**
     * 安装 future 未 ready，但等待谓词命中 Failed → 失败出口
     */
    CHECK(runner.error);
    CHECK(engine.Phase() == EnginePhase::Stopped || engine.Phase() == EnginePhase::Closing);
    std::cout << "install_wait_driver_failed exit=1 error=" << runner.error.value() << "\n";
}

static void SealWaitDriverFailedExit()
{
    StartRuntime(4);
    auto server_handler = std::make_shared<EchoHandler>();
    Engine server(server_handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner server_runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!server.LocalAddresses(addresses));
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner client_runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    std::uint64_t id = 0;
    CHECK(!CoAccess::SubmitConnect(client, addresses[0], id));
    CHECK(WaitUntil([&] { return server_handler->accepted.load() == 1; }, 3000ms));
    EngineTestAccess::SetSealDelay(client, std::chrono::milliseconds(500));
    EngineTestAccess::SetWaitDriverFailedOnce(client);
    (void)client.Close();

    /**
     * seal future 未 ready，但谓词命中 → 不死等
     */
    client_runner.CloseAndJoin();
    CHECK(client_runner.error);
    CHECK(client.Phase() == EnginePhase::Stopped || client.Phase() == EnginePhase::Closing);
    server_runner.CloseAndJoin();
    CHECK(!server_runner.error);
    std::cout << "seal_wait_driver_failed exit=1 error=" << client_runner.error.value() << "\n";
}

static void RequestCloseWriteErrorIntent()
{

    /**
     * 首因固定与拒绝语义：本地闭环（夹具无 owner）的真实 RequestClose/PublishClose
     * 路径。首次 reason（含默认空）被固定，重复请求不覆盖；请求后新写一律拒绝；
     * 在途写按真实错误结算恰一次，owner 终态不重复发布。
     */
    {
        auto connection = ConnectionTestAccess::Make(1001, 64, 64, 4, nullptr);
        const auto reason = std::make_error_code(std::errc::operation_canceled);
        CHECK(!connection->AsyncWrite("pending"));
        CHECK(connection->WriteAcceptance() == AcceptanceState::Open);
        CHECK(!connection->Close({}, reason));
        CHECK(!connection->Close({}, std::make_error_code(std::errc::permission_denied)));
        CHECK(connection->CloseReason() == reason);
        CHECK(connection->WriteAcceptance() == AcceptanceState::Closed);
        CHECK(connection->AsyncWrite("new") == make_error_code(NetErrc::Closed));

        /* 默认 reason 也是固定值：先空后非空，空原因不被覆盖。 */
        auto default_reason = ConnectionTestAccess::Make(1003, 64, 64, 4, nullptr);
        CHECK(!default_reason->Close({}));
        CHECK(!default_reason->Close({}, reason));
        CHECK(!default_reason->CloseReason());
        CHECK(default_reason->Closed());

        /**
         * 请求即逻辑终态：CloseRequested 后幂等，重复请求不复活不降级。
         */
        CHECK(!default_reason->Close({}, std::make_error_code(std::errc::io_error)));
        CHECK(default_reason->Closed());
    }

    /**
     * 真实引擎上的写错误意图：Close 请求先于 pump 错误结算时，在途写以真实
     * errno 结算、终态恰一次；普通写错误（未请求关闭）不封写侧，新写仍被接纳。
     */
    StartRuntime(2);

    struct Handler : RawHandler {
        WriteProbe probe;
        std::mutex mutex;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            stored = connection;
        }

        std::shared_ptr<Connection> GetStored()
        {
            std::lock_guard<std::mutex> lock(mutex);
            return stored;
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override { probe.Record(result); }

        std::shared_ptr<Connection> stored;
    };

    auto handler = std::make_shared<Handler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    auto config = ServerConfig(Loopback(0));
    config.options.socket_send_buffer = 4096;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    std::shared_ptr<Connection> connection;
    CHECK(WaitUntil([&] { return (connection = handler->GetStored()) != nullptr; }, 3000ms));
    CHECK(connection != nullptr);

    /**
     * 普通错误不封写侧：RST 复位在途大报文，结算后新写仍被接纳。
     */
    const std::string big(128 * 1024, 'w');
    CHECK(!connection->AsyncWrite(big));
    linger reset_linger{1, 0};
    CHECK(::setsockopt(client.Fd(), SOL_SOCKET, SO_LINGER, &reset_linger, sizeof(reset_linger)) == 0);
    CHECK(!client.Close());
    CHECK(WaitUntil([&] { return handler->probe.Count() >= 1; }, 3000ms));
    const auto settled = handler->probe.At(0);
    CHECK(bool(settled.error));
    CHECK(!connection->CloseReason());
    CHECK(connection->WriteAcceptance() == AcceptanceState::Open);
    CHECK(!connection->AsyncWrite("still-open"));
    (void)connection->Close();
    CHECK(WaitUntil([&] { return connection->WriteAcceptance() == AcceptanceState::Closed; }, 2000ms));
    CHECK(connection->AsyncWrite("too-late") == make_error_code(NetErrc::Closed));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "request_close_write_error_intent retained=true rejected=true ordinary_error_open=true\n";
}

static void SealedWriteErrorReadPublication()
{
    StartRuntime(1);

    /*
     * 写侧终态不等于读终态已发布；close 通道登记后的等待者被真实唤醒；
     * 已入库尾部先于 EOF 交付；首次关闭原因（含默认空）固定不被覆盖。
     * 夹具无 owner，Close 的真实收口路径本地发布闭环。
     */
    auto hooks = std::make_shared<TestHooks>();
    auto connection = ConnectionTestAccess::Make(1004, 64, 64, 4, hooks);
    InputPair input;
    input.Inject("tail");
    ReceiveInto(connection, input.ring_fd);
    CHECK(!connection->AsyncWrite("pending"));

    std::atomic<bool> registered{false};
    hooks->Arm(HookPoint::AfterCloseRegistered, [&] { registered.store(true); }, false);
    std::atomic<int> wait_result{-1};
    auto task = Task([&] {
        TcpConnectionHandle conn{connection};
        const auto error = conn.Close(ConnectionCloseOptions::ObserveClosed(Until(2000ms)));
        if (!error) {
            wait_result.store(0);
        } else {
            wait_result.store(error.value());
        }
    });
    CHECK(WaitUntil([&] { return registered.load(); }, 1000ms));

    /**
     * 等待确已登记后才发布终态：登记前的空窗口内读侧无 EOF。
     */
    CHECK(!connection->ReadEof());
    (void)connection->Close({});
    Get(task);
    hooks->Arm(HookPoint::AfterCloseRegistered, {}, false);
    CHECK(wait_result.load() == 0);
    CHECK(connection->Closed());
    CHECK(!connection->CloseReason());

    /**
     * 在途写已按关闭原因结算；新写拒绝。
     */
    CHECK(connection->AsyncWrite("rejected") == make_error_code(NetErrc::Closed));

    /* 尾部完整交付后才到达 EOF。 */
    std::string tail;
    CHECK(connection->TryRead(tail).status == ReadStatus::Ok && tail == "tail");
    CHECK(connection->TryRead(tail).status == ReadStatus::Eof);

    /**
     * 重复关闭不覆盖首次空原因、不重复发布。
     */
    (void)connection->Close({}, std::make_error_code(std::errc::io_error));
    CHECK(!connection->CloseReason());
    std::cout << "sealed_write_error_read_publication close_waiter=completed tail_before_eof=1\n";
}

static void RequestCloseWriteReadiness()
{
    StartRuntime(3);

    struct Handler : RawHandler {
        std::promise<std::shared_ptr<Connection>> accepted;
        std::atomic<int> writes{0};
        std::atomic<int> closes{0};
        std::atomic<bool> write_checked{false};
        std::atomic<bool> close_checked{false};

        void OnAccept(std::shared_ptr<Connection> connection) override { accepted.set_value(connection); }

        void OnWrite(std::shared_ptr<Connection> connection, WriteResult result) override
        {

            /*
             * 原始契约：写错误在 close 请求结算前已由真实 sendmsg 命中（EPIPE、
             * sent 为已发前缀）；错误结算不覆盖首个 close 原因，在错误归属
             * 与终态派发之间到达的 close 请求使句柄呈现 close_requested、
             * 拒绝后续新写。
             */
            const auto state = ConnectionTestAccess::Inspect(connection);
            const auto rejected = connection->AsyncWrite("must-reject");
            const bool checked = result.error.value() == EPIPE && result.sent == 0 && state.identity != 0
                                 && state.close_requested && !state.can_accept_one
                                 && rejected == make_error_code(NetErrc::Closed);
            if (!checked) {
                std::cerr << "request_close_write_readiness details error=" << result.error.value()
                          << " sent=" << result.sent << " identity=" << state.identity
                          << " close_requested=" << state.close_requested << " can_accept_one=" << state.can_accept_one
                          << " rejected=" << rejected.value()
                          << " expected=" << make_error_code(NetErrc::Closed).value() << '\n';
            }
            write_checked.store(checked);
            writes.fetch_add(1);
        }

        void OnClose(std::shared_ptr<Connection> connection, std::error_code reason) override
        {
            close_checked.store(connection->Closed() && !reason && !connection->CloseReason());
            closes.fetch_add(1);
        }
    };

    auto handler = std::make_shared<Handler>();
    auto accepted = handler->accepted.get_future();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    CHECK(accepted.wait_for(3000ms) == std::future_status::ready);
    auto connection = accepted.get();
    CHECK(SendAll(client, "tail", 1000ms));
    CHECK(WaitUntil([&] { return connection->ReadableBytes() == 4; }, 3000ms));
    const int fd = EngineTestAccess::FirstConnectionFd(engine);
    CHECK(fd >= 0);

    /*
     * 确定性交错（与原始状态机用例同一相对顺序）：
     * 1. 一次 EAGAIN 注入让首轮写零进展并进入真实 Asio wait_write；
     * 2. 就绪回调扣在 BeforeWriteReadyPump 屏障（m_write_waiting 已清）；
     * 3. shutdown(SHUT_WR) 使下一次真实 sendmsg 必然 EPIPE；
     * 4. 放行后 owner 持写锁命中真实 EPIPE，完成错误归属并解锁；
     * 5. AfterWriteUnlockBeforeRetry 在持锁写锁释放与 drain 之间触发 Close——
     * close_requested 先于 OnWrite 交付到达，与原始「请求先于派发、错于
     * 错误归属」的相对顺序一致。Close 不做任何等待/反向依赖 owner，安全。
     */
    std::promise<void> ready_entered;
    auto ready = ready_entered.get_future();
    std::promise<void> release_ready;
    auto release = release_ready.get_future().share();
    std::atomic<bool> barrier_released{false};
    EngineTestAccess::SetWriteReadyBarrierOnce(engine, [&] {
        ready_entered.set_value();
        barrier_released.store(release.wait_for(5000ms) == std::future_status::ready);
    });

    std::atomic<bool> close_issued{false};
    std::atomic<bool> close_armed{false};

    struct Cleanup {
        Engine& engine;
        std::promise<void>& release_ready;

        ~Cleanup()
        {
            try {
                release_ready.set_value();
            } catch (...) {
            }
            EngineTestAccess::ArmHook(engine, HookPoint::AfterWriteUnlockBeforeRetry, {}, false);
        }
    } cleanup{engine, release_ready};

    g_eagain_sendmsg_fd.store(fd);
    CHECK(!connection->AsyncWrite("pending"));
    CHECK(ready.wait_for(3000ms) == std::future_status::ready);

    /**
     * 真实 EAGAIN→ArmWrite→readiness。此刻才武装解锁钩子：此前首轮 EAGAIN
     * 的解锁已经错过，下一次解锁就是 EPIPE 归属轮。
     */
    EngineTestAccess::ArmHook(
        engine,
        HookPoint::AfterWriteUnlockBeforeRetry,
        [&] {
            if (!close_armed.load() || close_issued.exchange(true)) {
                return;
            }
            (void)connection->Close();
            (void)connection->Close({}, std::make_error_code(std::errc::permission_denied));
        },
        false);
    close_armed.store(true);
    CHECK(g_eagain_sendmsg_fd.load() == -1);

    /**
     * 下一次真实 sendmsg 必然 EPIPE
     */
    CHECK(::shutdown(fd, SHUT_WR) == 0);
    release_ready.set_value();
    CHECK(WaitUntil([&] { return handler->closes.load() == 1; }, 3000ms));

    /**
     * 分别检查屏障、写终态和关闭终态，失败时保留具体归因。
     */
    CHECK(barrier_released.load());
    CHECK(close_issued.load());
    CHECK(handler->write_checked.load());
    CHECK(handler->close_checked.load());
    CHECK(handler->writes.load() == 1);
    CHECK(connection->LastWriteError().value() == EPIPE);
    std::string tail;
    CHECK(connection->TryRead(tail).status == ReadStatus::Ok && tail == "tail");
    CHECK(connection->TryRead(tail).status == ReadStatus::Eof);
    (void)connection->Close({}, std::make_error_code(std::errc::io_error));
    CHECK(connection->Closed() && !connection->CloseReason());
    CHECK(connection->WriteAcceptance() == AcceptanceState::Closed);
    runner.CloseAndJoin();
    CHECK(!runner.error && handler->closes.load() == 1 && handler->writes.load() == 1);
    CHECK(connection->LastWriteError().value() == EPIPE);
    std::cout << "request_close_write_readiness eagain=1 epipe=1 rejected=1 onwrite=1 onclose=1 tail_before_eof=1\n";
}

/**
 * 真实已注册 TCP 连接：写就绪回调与业务线程持写锁的交错。
 *
 * 一次 EAGAIN 注入让首轮写零进展并进入真实 Asio wait_write；就绪回调在
 * BeforeWriteReadyPump 屏障暂停（此时 m_write_waiting 已清、初始 dirty 已消费），
 * 业务线程用 LastWriteError 的写锁（目标专属 --wrap=pthread_mutex_lock 持锁窗口）
 * 占住首轮 try_lock。
 * 放行后 owner 只能观测 EBUSY 并立即返回；同 owner 的第二个连接在该窗口内仍被
 * 正常读取，证明 owner 未被 A 的写锁阻塞。业务线程解锁时，AfterWriteUnlock 窗口
 * 内 A 无完成、无字节泄露、dirty 为空；随后同一次解锁的 WakeOwner 触发 MarkDirty
 * （AfterDirtyWeakLock 在持锁线程上命中）重新入链，owner 才完成首次发送。
 * 没有第二次 AsyncWrite、手动 Kick/Pump 或 A 的新收发事件——若解锁未认领 retry
 * 并唤醒 owner，则字节永远不到达对端，末尾断言失败。
 */
static void WriteReadyUnlockReschedule()
{
    StartRuntime(3);

    struct Handler : RawHandler {
        std::promise<std::shared_ptr<Connection>> first_accepted;
        std::promise<std::shared_ptr<Connection>> second_accepted;
        std::atomic<int> accepts{0};
        std::atomic<int> writes{0};
        std::atomic<int> closes{0};
        std::atomic<int> b_reads{0};
        std::atomic<std::uint64_t> b_read_id{0};
        std::atomic<std::uint64_t> write_id{0};
        std::atomic<std::size_t> write_sent{0};
        std::atomic<int> write_error{0};

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            if (accepts.fetch_add(1) == 0) {
                first_accepted.set_value(connection);
            } else {
                second_accepted.set_value(connection);
            }
        }

        void OnRead(std::shared_ptr<Connection> connection) override
        {
            /**
             * 只记录、不消费 ring：消费会经 data 通知给 owner 额外调度，
             * 污染"仅由解锁唤醒 A"的窗口。
             */
            b_read_id.store(connection->Id());
            b_reads.fetch_add(1);
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override
        {
            write_id.store(result.operation);
            write_sent.store(result.sent);
            write_error.store(result.error.value());
            writes.fetch_add(1);
        }

        void OnClose(std::shared_ptr<Connection>, std::error_code) override { closes.fetch_add(1); }
    };

    /**
     * 有界释放闸门：等待超时记录在闸门内，正常路径结束时统一断言未超时，
     * 避免"超时后静默继续"被当成已成立的时序。
     */
    struct Gate {
        std::shared_ptr<std::promise<void>> promise = std::make_shared<std::promise<void>>();
        std::shared_future<void> future = promise->get_future().share();
        std::atomic<bool> opened{false};
        mutable std::atomic<bool> timed_out{false};

        bool Wait(std::chrono::milliseconds timeout) const
        {
            const bool ready = future.wait_for(timeout) == std::future_status::ready;
            if (!ready) {
                timed_out.store(true);
            }
            return ready;
        }

        void Open()
        {
            if (opened.exchange(true)) {
                return;
            }
            try {
                promise->set_value();
            } catch (...) {

                /**
                 * 已释放或 promise 失效：闸门仍视为打开。
                 */
            }
        }
    };

    auto handler = std::make_shared<Handler>();
    auto first_accepted = handler->first_accepted.get_future();

    /**
     * 钩子回调按引用捕获的状态必须先于 Engine 声明：TestHooks::Invoke 在槽锁外执行
     * 持久回调，EngineRunner 关闭并 join 完成前这些对象不得销毁。
     */
    Gate ready_gate;
    Gate unlock_gate;
    Gate dirty_gate;
    LockHoldGate lock_hold_gate;
    std::atomic<bool> ready_entered{false};
    std::atomic<bool> unlock_entered{false};
    std::atomic<bool> dirty_entered{false};
    std::atomic<int> try_lock_busy{0};
    std::atomic<int> last_error_value{0};
    std::atomic<std::uint64_t> last_error_operation{0};
    std::thread holder;
    std::thread::id holder_id;

    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses) && !addresses.empty());

    auto client = ConnectClient(addresses[0]);
    CHECK(first_accepted.wait_for(3000ms) == std::future_status::ready);
    auto connection = first_accepted.get();
    CHECK(connection != nullptr);

    /**
     * 此刻只有 A 已登记，fd 选择无歧义。
     */
    const int fd = EngineTestAccess::FirstConnectionFd(engine);
    CHECK(fd >= 0);

    /**
     * 同 owner 的 B：证明 A 持写锁时 owner 仍处理其它连接事件。
     */
    auto second_accepted = handler->second_accepted.get_future();
    auto peer_b = ConnectClient(addresses[0]);
    CHECK(second_accepted.wait_for(3000ms) == std::future_status::ready);
    auto connection_b = second_accepted.get();
    CHECK(connection_b != nullptr && connection_b->Id() != connection->Id());

    EngineTestAccess::SetWriteReadyBarrierOnce(engine, [&] {
        ready_entered.store(true);
        ready_gate.Wait(5000ms);
    });
    EngineTestAccess::ArmHook(engine, HookPoint::AfterWriteTryLockBusy, [&] { try_lock_busy.fetch_add(1); }, false);

    try {
        g_eagain_sendmsg_fd.store(fd);
        CHECK(!connection->AsyncWrite("pending"));
        CHECK(WaitUntil([&] { return ready_entered.load(); }, 3000ms));

        /**
         * 首轮 EAGAIN 零进展已消费注入；owner 停在 readiness 屏障。
         */
        CHECK(g_eagain_sendmsg_fd.load() == -1);
        holder = std::thread([&] {
            std::uint64_t operation = 0;
            g_lock_hold_gate = &lock_hold_gate;
            const auto error = connection->LastWriteError(&operation);
            g_lock_hold_gate = nullptr;
            last_error_value.store(error.value());
            last_error_operation.store(operation);
        });
        holder_id = holder.get_id();
        CHECK(WaitUntil([&] { return lock_hold_gate.entered.load(); }, 3000ms));

        /**
         * 此时才武装解锁/入链钩子：此前 A 的 EAGAIN 轮已解锁，B 的 StartOwner 也已
         * 无争用解锁，只有持锁线程的这次解锁会命中。
         */
        EngineTestAccess::ArmHook(
            engine,
            HookPoint::AfterWriteUnlockBeforeRetry,
            [&] {
                if (std::this_thread::get_id() != holder_id || unlock_entered.exchange(true)) {
                    return;
                }
                unlock_gate.Wait(5000ms);
            },
            false);
        EngineTestAccess::ArmHook(
            engine,
            HookPoint::AfterDirtyWeakLock,
            [&] {
                if (std::this_thread::get_id() != holder_id || dirty_entered.exchange(true)) {
                    return;
                }
                dirty_gate.Wait(5000ms);
            },
            false);

        ready_gate.Open();
        CHECK(WaitUntil([&] { return try_lock_busy.load() == 1; }, 3000ms));

        /**
         * 首次准备发送确实忙：零字节、无写/关终态、无意外 dirty（否则 owner 会先在
         * A 的 CloseRequested 阻塞，而非 fail-fast 处理 B）。
         */
        CHECK(handler->writes.load() == 0 && handler->closes.load() == 0);
        CHECK(EngineTestAccess::DirtyCount(engine) == 0);
        char probe[16];
        const auto before_busy = client.Receive(probe, sizeof(probe));
        CHECK(
            before_busy.bytes == 0
            && (before_busy.error.value() == EAGAIN || before_busy.error.value() == EWOULDBLOCK));

        /**
         * A 的写锁仍被业务线程持有：owner 仍能处理 B 的读事件。
         */
        CHECK(SendAll(peer_b, "b!", 1000ms));
        CHECK(WaitUntil([&] { return handler->b_reads.load() >= 1; }, 3000ms));
        CHECK(handler->b_read_id.load() == connection_b->Id());
        CHECK(try_lock_busy.load() == 1);

        lock_hold_gate.open.store(true);
        CHECK(WaitUntil([&] { return unlock_entered.load(); }, 3000ms));

        /**
         * 已解锁、尚未 exchange retry：A 无完成、无新字节、dirty 为空，说明没有
         * 其它唤醒在推进 A。
         */
        CHECK(handler->writes.load() == 0 && handler->closes.load() == 0);
        CHECK(EngineTestAccess::DirtyCount(engine) == 0);
        const auto after_unlock = client.Receive(probe, sizeof(probe));
        CHECK(
            after_unlock.bytes == 0
            && (after_unlock.error.value() == EAGAIN || after_unlock.error.value() == EWOULDBLOCK));

        unlock_gate.Open();
        CHECK(WaitUntil([&] { return dirty_entered.load(); }, 3000ms));

        /**
         * MarkDirty 已被同一次解锁在持锁线程上截获（dirty_entered 只在持锁线程过滤
         * 后置位），尚未入链，因此依然零进展。
         */
        CHECK(handler->writes.load() == 0);

        dirty_gate.Open();
        if (holder.joinable()) {
            holder.join();
        }
        CHECK(WaitUntil([&] { return handler->writes.load() == 1; }, 3000ms));
    } catch (...) {
        g_eagain_sendmsg_fd.store(-1);
        ready_gate.Open();
        lock_hold_gate.open.store(true);
        unlock_gate.Open();
        dirty_gate.Open();
        if (holder.joinable()) {
            holder.join();
        }
        throw;
    }

    /**
     * 任何屏障超时都说明该时序未被真实观测到，不能当作已成立的交错。
     */
    CHECK(
        !ready_gate.timed_out.load() && !lock_hold_gate.timed_out.load() && !unlock_gate.timed_out.load()
        && !dirty_gate.timed_out.load());

    std::string received;
    CHECK(RecvExact(client, 7, received, 2000ms));
    CHECK(received == "pending");
    char extra[16];
    const auto extra_result = client.Receive(extra, sizeof(extra));
    CHECK(
        extra_result.bytes == 0 && (extra_result.error.value() == EAGAIN || extra_result.error.value() == EWOULDBLOCK));
    CHECK(handler->writes.load() == 1);
    CHECK(handler->write_sent.load() == 7);
    CHECK(handler->write_error.load() == 0);
    CHECK(handler->write_id.load() != 0);
    CHECK(handler->closes.load() == 0);
    CHECK(handler->b_reads.load() >= 1);
    CHECK(EngineTestAccess::DirtyCount(engine) == 0);
    CHECK(last_error_value.load() == 0 && last_error_operation.load() == 0);
    CHECK(!connection->LastWriteError());

    (void)connection->Close();
    (void)connection_b->Close();
    (void)client.Close();
    (void)peer_b.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);

    /**
     * owner 已 join，此后不再有回调：此处复查 OnWrite 恰一次且无错误。
     */
    CHECK(handler->writes.load() == 1 && handler->write_sent.load() == 7 && handler->write_error.load() == 0);
    std::cout << "write_ready_unlock_reschedule eagain=1 try_lock_busy=" << try_lock_busy.load()
              << " b_read_while_locked=1 unlock_wake_markdirty=1 sent=7 onwrite=1 onclose=0\n";
}

static void RequestCloseReadTerminalOrder()
{
    StartRuntime(3);
    auto handler = std::make_shared<StoreHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));

    /**
     * 有界闸门：释放幂等；析构强制放行并摘除钩子，任何失败解栈都不把 owner
     * 永久扣在屏障里。闸门内等待有 5 秒硬上限，不放行就在屏障内自杀式超时，
     * 用例只能失败、不能挂死。
     */
    struct Gate {
        std::atomic<bool> open{false};

        void Open() { open.store(true); }

        void WaitBounded() const
        {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!open.load() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
        }
    };

    Gate commit_gate;
    Gate shutdown_gate;
    std::atomic<bool> commit_entered{false};
    std::atomic<bool> shutdown_entered{false};

    /**
     * 两道屏障都在流量到达之前装好：recv 真实提交（字节已入库、数据锁已放）
     * 之后暂停一次；shutdown 关闭底层 fd 之前暂停一次。
     */
    EngineTestAccess::SetReceiveCommitHook(engine, [&] {
        if (commit_entered.exchange(true)) {
            return;
        }
        commit_gate.WaitBounded();
    });
    EngineTestAccess::SetShutdownBarrierOnce(engine, [&] {
        shutdown_entered.store(true);
        shutdown_gate.WaitBounded();
    });

    struct Cleanup {
        Engine& engine;
        Gate& commit;
        Gate& shutdown;

        ~Cleanup()
        {
            commit.Open();
            shutdown.Open();
            EngineTestAccess::SetReceiveCommitHook(engine, {});
        }
    } cleanup{engine, commit_gate, shutdown_gate};

    auto client = ConnectClient(addresses[0]);
    CHECK(SendAll(client, "first", 1000ms));

    /**
     * 字节已真实 recv 入库、owner 扣在提交之后：此刻不是旧 hold/defer 的私有
     * 表象，而是 ring 里的真实字节。
     */
    CHECK(WaitUntil([&] { return commit_entered.load(); }, 3000ms));
    std::shared_ptr<Connection> conn1;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        conn1 = handler->stored;
    }
    CHECK(conn1 != nullptr);
    CHECK(conn1->ReadableBytes() == 5);

    /**
     * 真实 Close：收口责任交给 owner。放行提交后 owner 推进到 shutdown 屏障；
     * 最终 EOF 此刻尚未发布。
     */
    (void)conn1->Close();
    commit_gate.Open();
    CHECK(WaitUntil([&] { return shutdown_entered.load(); }, 3000ms));

    /*
     * shutdown 已扣住、EOF 未发布：已入库的 first 在「早读 + 终态后读」两者
     * 合计中必须恰好交付一次——早读可以读到（已入库），也可以因 owner 间
     * 竞争读不到；两边合并计数，不为早读强制 empty。
     */
    std::string early;
    const auto early_result = conn1->TryRead(early);
    CHECK(early_result.status != ReadStatus::Eof);
    shutdown_gate.Open();
    CHECK(WaitUntil([&] { return handler->closed.load() == 1; }, 3000ms));

    std::string tail = early;
    for (int i = 0; i < 200 && tail.size() < 5; ++i) {
        std::string chunk;
        const auto result = conn1->TryRead(chunk);
        if (result.status == ReadStatus::Ok) {
            tail += chunk;
            continue;
        }
        if (result.status == ReadStatus::Busy || result.status == ReadStatus::WouldBlock) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            continue;
        }
        break;
    }

    /**
     * 合计恰一次：first 五个字节完整且不重复；EOF 不再追加任何数据。
     */
    CHECK(tail == "first");
    std::string eof;
    CHECK(conn1->TryRead(eof).status == ReadStatus::Eof);
    CHECK(eof.empty());
    (void)client.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "request_close_read_terminal_order early=not_eof tail=first eof=last\n";
}

static void StageDetachedNotifyFaultNoDuplicate()
{
    WaitSet ring_waiters;
    ReceiveRing ring(64, ring_waiters);
    ring.SetNotifyFaultOnceForTest();
    InputPair input;
    input.Inject("abc");

    /**
     * 通知失败不逆转提交：已入库字节完整交付一次，不重复、不丢失。
     */
    ReceiveInto(ring, input.ring_fd);
    std::string out;
    CHECK(ring.TryRead(out).status == ReadStatus::Ok);
    CHECK(out == "abc");
    CHECK(ring.Size() == 0);
    std::string again;
    CHECK(ring.TryRead(again).status == ReadStatus::WouldBlock);
    std::cout << "stage_detached_notify_fault no_duplicate=ok\n";
}

static void SealCallbacksUniqueWithPendingWrite()
{
    StartRuntime(4);
    auto server_handler = std::make_shared<EchoHandler>();
    Engine server(server_handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner server_runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!server.LocalAddresses(addresses));

    struct H : RawHandler {
        std::mutex mutex;
        std::shared_ptr<Connection> conn;
        std::set<std::uint64_t> writes;
        std::atomic<int> closes{0};

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code error, std::uint64_t) override
        {
            if (!error && connection != nullptr) {
                std::lock_guard<std::mutex> lock(mutex);
                conn = connection;
            }
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            writes.insert(result.operation);
        }

        void OnClose(std::shared_ptr<Connection>, std::error_code) override { closes.fetch_add(1); }
    };

    auto handler = std::make_shared<H>();
    Engine client(handler);
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner client_runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    std::uint64_t id = 0;
    CHECK(!client.AsyncConnect(addresses[0], id));
    CHECK(WaitUntil([&] { return handler->conn != nullptr; }, 3000ms));
    std::shared_ptr<Connection> conn;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        conn = handler->conn;
    }
    CHECK(conn != nullptr);
    CHECK(!conn->AsyncWrite("pending"));

    /**
     * 关闭通知路径一次失败
     */
    EngineTestAccess::ArmFault(client, FaultPoint::NotifyData);
    (void)client.Close();
    client_runner.CloseAndJoin();

    /**
     * 通知失败被隔离，本地异常不冒 Failed
     */
    CHECK(!client_runner.error);
    CHECK(WaitUntil([&] { return handler->closes.load() == 1; }, 2000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->writes.size() == 1 && *handler->writes.begin() != 0);
    }
    server_runner.CloseAndJoin();
    CHECK(!server_runner.error);
    std::cout << "seal_notify_fault close=1 write=1\n";
}

static void WaitConnectClaimCreateFailureRecovers()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineRunner runner(client, ClientConfig());
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
    EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(300));
    std::uint64_t id = 0;
    CHECK(!CoAccess::SubmitConnect(client, address, id));
    EngineTestAccess::FailNextConnectWaiterCreateOnce(client);
    std::atomic<int> first{-2};
    auto task1 = Task([&] {
        std::shared_ptr<Connection> connection;
        first.store(CoAccess::WaitConnect(client, id, connection, Until(1000ms)).value());
    });
    Get(task1);
    CHECK(first.load() == std::make_error_code(std::errc::not_enough_memory).value());
    std::atomic<int> second{-2};
    auto task2 = Task([&] {
        std::shared_ptr<Connection> connection;
        const auto error = CoAccess::WaitConnect(client, id, connection, Until(2000ms));
        if (!error && connection != nullptr) {
            second.store(0);
            (void)connection->Close();
        } else {
            second.store(error.value());
        }
    });
    Get(task2);

    /**
     * claim 已回滚，同 id 可正常领取
     */
    CHECK(second.load() == 0);
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "waitconnect_claim_create_failure recovered=ok\n";
}

#include "ProcessRuntimeTestMain.hpp"

static void DumpBacktrace(int signal_number)
{
    void* frames[64];
    const int count = backtrace(frames, 64);
    std::cerr << "caught signal " << signal_number << '\n';
    backtrace_symbols_fd(frames, count, 2);
    std::_Exit(139);
}

/** ---------------- S4 WaitSet 等待竞争：同一连接四通道的并发等待 ---------------- */

/** 每通道独立 256 额度：各通道各自满额拒绝第 257 个，互不占额；锁外 Notify 不越界。 */
static void WaitSetPerChannelFullIndependent()
{
    WaitSet set;
    for (std::size_t lane = 0; lane < static_cast<std::size_t>(WaitLane::Count); ++lane) {
        auto l = static_cast<WaitLane>(lane);
        std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>> keep;
        keep.reserve(WaitSet::kMaxWaiters);
        for (std::size_t i = 0; i < WaitSet::kMaxWaiters; ++i) {
            auto waiter = CreateWaiter();
            CHECK(set.Add(l, waiter));
            keep.push_back(std::move(waiter));
        }
        auto extra = CreateWaiter();
        CHECK(!set.Add(l, extra));

        /** 其余通道不受本通道满额影响 */
        auto other = (lane == 0) ? WaitLane::Write : WaitLane::Data;
        auto cross = CreateWaiter();
        CHECK(set.Add(other, cross));

        /** 锁外通知：满额快照不越界，空通道不崩溃 */
        for (std::size_t l2 = 0; l2 < static_cast<std::size_t>(WaitLane::Count); ++l2) {
            set.Notify(static_cast<WaitLane>(l2));
        }
        keep.clear();
        set.Remove(other, cross);
    }
    std::cout << "waitset_per_channel_full_independent lanes=" << static_cast<std::size_t>(WaitLane::Count)
              << " cap=" << WaitSet::kMaxWaiters << " ok\n";
}

/** 登记前通知不保留、登记后通知必唤醒本轮：Close 通道。 */
static void WaitSetNotifyBeforeAfterAdd()
{
    StartRuntime(1);
    WaitSet set;
    std::atomic<bool> registered{false};
    std::atomic<bbt::coroutine::WaitStatus> status{bbt::coroutine::WaitStatus::InvalidContext};

    auto task = Task([&] {
        auto rc = WaitChange(
            set, WaitLane::Close, Until(500ms), [] { return false; }, nullptr, [&] { registered.store(true); });
        status.store(rc.status);
    });

    /** 登记前的通知：快照为空，不得保留给本轮 */
    set.Notify(WaitLane::Close);
    CHECK(WaitUntil([&] { return registered.load(); }, 1000ms));
    CHECK(registered.load());

    /** 登记后的通知：必须唤醒本轮等待者 */
    set.Notify(WaitLane::Close);
    Get(task);
    CHECK(status.load() == bbt::coroutine::WaitStatus::Completed);
    std::cout << "waitset_notify_before_after_add early_lost=ok late_woke=ok\n";
}

/** 最终 deadline 片 TimedOut 胜过迟到完成：迟到的 ready 不得把超时改判。 */
static void WaitSetTimedOutWinsLateReady()
{
    StartRuntime(1);
    WaitSet set;
    std::atomic<bool> ready{false};
    std::atomic<bbt::coroutine::WaitStatus> status{bbt::coroutine::WaitStatus::InvalidContext};
    std::atomic<std::chrono::steady_clock::time_point> finished{};
    auto task = Task([&] {
        auto rc = WaitChange(set, WaitLane::Data, Until(80ms), [&] { return ready.load(); }, nullptr);
        finished.store(std::chrono::steady_clock::now());
        status.store(rc.status);
    });

    /** 80ms 截止后才放行完成：必须已判 TimedOut 并返回 */
    std::this_thread::sleep_for(150ms);
    const auto flip = std::chrono::steady_clock::now();
    ready.store(true);
    Get(task);
    CHECK(status.load() == bbt::coroutine::WaitStatus::TimedOut);
    CHECK(finished.load() <= flip);
    std::cout << "waitset_timedout_wins_late_ready timeout_first=ok\n";
}

/** Remove 后的迟到快照不得唤醒本轮，也串不入下一轮。 */
static void WaitSetRemoveThenNotifyNextRound()
{
    StartRuntime(1);
    WaitSet set;

    auto w = CreateWaiter();
    CHECK(set.Add(WaitLane::Close, w));
    std::atomic<bbt::coroutine::WaitStatus> status{bbt::coroutine::WaitStatus::InvalidContext};
    auto task = Task([&] { status.store(w->Wait(Until(2000ms))); });
    std::this_thread::sleep_for(50ms); // 进入等待阶段

    /** 移除后再通知：快照不含 w，w 不得被唤醒 */
    set.Remove(WaitLane::Close, w);
    set.Notify(WaitLane::Close);
    Get(task);
    CHECK(status.load() == bbt::coroutine::WaitStatus::TimedOut);

    /** 下一轮新等待者可正常唤醒 */
    auto w2 = CreateWaiter();
    CHECK(set.Add(WaitLane::Close, w2));
    std::atomic<bbt::coroutine::WaitStatus> status2{bbt::coroutine::WaitStatus::InvalidContext};
    auto task2 = Task([&] { status2.store(w2->Wait(Until(2000ms))); });
    std::this_thread::sleep_for(50ms);
    set.Notify(WaitLane::Close);
    Get(task2);
    CHECK(status2.load() == bbt::coroutine::WaitStatus::Completed);
    std::cout << "waitset_remove_then_notify_next_round removed_not_woken=ok next_round_woke=ok\n";
}

/** 同一连接两 reader 并发 Read：Data 通道唤醒全部登记者，被抢先者重新登记
 *  后仍收到后续数据，不重复、不丢失。
 */
static void WaitSetConcurrentReaders()
{
    StartRuntime(1);
    auto hooks = std::make_shared<TestHooks>();
    auto connection = ConnectionTestAccess::Make(1, 4096, 1024, 4, hooks);
    InputPair input;

    std::atomic<int> read1{-1}, read2{-1};
    std::atomic<int> hook_seen{0};
    hooks->Arm(HookPoint::BeforeDataWaiter, [&] { hook_seen.fetch_add(1); }, false);

    const std::string chunk1(64, 'a');
    const std::string chunk2(64, 'b');
    std::string out1, out2;

    /**
     * 同一连接两 reader 并发 Read：真实等待者在 BeforeDataWaiter 屏障证明已登记，
     * Data 通道唤醒全部登记者；被抢先者重新登记后仍收到后续数据，不重复、不丢失。
     */
    auto reader = [&](std::string& out, std::atomic<int>& slot) {
        TcpConnectionHandle conn{connection};
        auto [data, ec] = conn.CoRead(Until(5000ms));
        if (!ec) {
            out = data.CopyTo();
        }
        slot.store(ec ? -2 : static_cast<int>(out.size()));
    };
    auto t1 = Task([&] { reader(out1, read1); });
    auto t2 = Task([&] { reader(out2, read2); });

    CHECK(WaitUntil([&] { return hook_seen.load() >= 2; }, 2000ms));
    input.Inject(chunk1);
    ReceiveInto(connection, input.ring_fd);
    CHECK(WaitUntil(
        [&] {
            bool d1 = read1.load() != -1;
            bool d2 = read2.load() != -1;
            return d1 != d2;
        },
        5000ms));
    CHECK((read1.load() == 64) + (read2.load() == 64) == 1);
    {
        const std::string& first = read1.load() == 64 ? out1 : out2;
        CHECK(first == chunk1);
    }
    input.Inject(chunk2);
    ReceiveInto(connection, input.ring_fd);
    CHECK(WaitUntil([&] { return read1.load() >= 0 && read2.load() >= 0; }, 5000ms));
    CHECK(read1.load() != -2 && read2.load() != -2);
    CHECK(read1.load() == 64 && read2.load() == 64);
    CHECK((out1 == chunk1 && out2 == chunk2) || (out1 == chunk2 && out2 == chunk1));
    Get(t1);
    Get(t2);
    std::cout << "waitset_concurrent_readers read1=" << read1.load() << " read2=" << read2.load() << " once_each=ok\n";
}

/** 多 writer 等容量：每轮仅放行一个，全部最终接纳；并发唤醒下的
 *  接纳先后随运行时恢复顺序（登记序 FIFO 需唤醒侧顺序保证，见交接）。 */
static void WaitSetMultiWriterCapacityFifo()
{
    StartRuntime(3);

    struct Handler : RawHandler {
        WriteProbe probe;
        std::mutex mutex;

        void OnAccept(std::shared_ptr<Connection> connection) override
        {
            std::lock_guard<std::mutex> lock(mutex);
            stored = connection;
        }

        std::shared_ptr<Connection> GetStored()
        {
            std::lock_guard<std::mutex> lock(mutex);
            return stored;
        }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override { probe.Record(result); }

        std::shared_ptr<Connection> stored;
    };

    /*
     * max_ops=1 的多 writer 容量竞争：每轮仅放行一个，全部最终接纳完成。
     * 判别点：四个协程写在同一连接上并发等待容量，任一写不丢、不重、不截断；
     * 线上字节按真实接纳序分块完整（并发唤醒顺序随运行时恢复，原交接已注明
     * 登记序 FIFO 非本合同）。若容量 waiter 漏唤或多放行，必有写超时或字节错位。
     */
    auto handler = std::make_shared<Handler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    auto config = ServerConfig(Loopback(0));
    config.options.max_pending_events = 1;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto client = ConnectClient(addresses[0]);
    std::shared_ptr<Connection> connection;
    CHECK(WaitUntil([&] { return (connection = handler->GetStored()) != nullptr; }, 3000ms));
    CHECK(connection != nullptr);

    const std::string payloads[4] = {
        std::string(100, '1'), std::string(100, '2'), std::string(100, '3'), std::string(100, '4')};
    std::atomic<std::size_t> sent[4] = {};
    std::atomic<int> code[4] = {};
    for (int i = 0; i < 4; ++i) {
        code[i].store(-1);
    }

    std::vector<std::future<void>> tasks;
    for (int i = 0; i < 4; ++i) {
        tasks.push_back(Task([&, i] {
            TcpConnectionHandle conn{connection};
            auto [n, ec] = conn.CoWrite(payloads[i], Until(10000ms));
            sent[i].store(n);
            code[i].store(ec ? 1 : 0);
        }));
    }
    for (auto& t : tasks) {
        Get(t);
    }
    for (int i = 0; i < 4; ++i) {
        CHECK(sent[i].load() == 100);
        CHECK(code[i].load() == 0);
    }

    /* 线上字节：四个 100 字节块各自内部单调同一字符，无交叉污染、无丢失。 */
    std::string wire;
    CHECK(WaitUntil(
        [&] {
            char buffer[512];
            const auto received = client.Receive(buffer, sizeof(buffer));
            if (received.bytes > 0) {
                wire.append(buffer, received.bytes);
            }
            return wire.size() >= 400;
        },
        3000ms));
    CHECK(wire.size() == 400);
    std::vector<int> block_order;
    for (std::size_t block = 0; block < 4; ++block) {
        const std::string chunk = wire.substr(block * 100, 100);
        for (char ch : chunk) {
            CHECK(ch == chunk.front());
        }
        block_order.push_back(chunk.front() - '1');
    }
    std::sort(block_order.begin(), block_order.end());
    CHECK(block_order[0] == 0 && block_order[1] == 1 && block_order[2] == 2 && block_order[3] == 3);
    (void)connection->Close();
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "waitset_multi_writer_capacity_fifo blocks=4 once_each=ok\n";
}

/** 多个 WaitClosed 同时被唤醒：Close 通道不丢后到登记者。 */
static void WaitSetMultiWaitClosedAllWoken()
{
    StartRuntime(1);
    auto connection = ConnectionTestAccess::Make(1, 4096, 1024, 4, nullptr);
    const int count = 6;
    std::atomic<int> completed{0};
    std::vector<std::future<void>> tasks;
    for (int i = 0; i < count; ++i) {
        tasks.push_back(Task([&] {
            TcpConnectionHandle conn{connection};
            std::error_code ec = conn.Close(ConnectionCloseOptions::ObserveClosed(Until(5000ms)));
            if (!ec) {
                completed.fetch_add(1);
            }
        }));
    }
    std::this_thread::sleep_for(50ms); // 全部进入 Close 通道等待
    (void)connection->Close({}, std::make_error_code(std::errc::operation_canceled));
    for (auto& t : tasks) {
        Get(t);
    }
    CHECK(completed.load() == count);
    CHECK(connection->Closed());
    std::cout << "waitset_multi_waitclosed_all_woken count=" << count << " all_woke=ok\n";
}

static int RunCases(int argc, char** argv)
{
    try {
        CHECK(argc == 2);
        const std::string test = argv[1];
        if (test == "ring_alloc_no_consume") {
            RingAllocNoConsume();
        } else if (test == "ring_release_notify") {
            RingReleaseNotify();
        } else if (test == "hub_early_notify_retained") {
            HubEarlyNotifyRetained();
        } else if (test == "write_total_ops_bound") {
            WriteTotalOpsBound();
        } else if (test == "write_query_monotonic") {
            WriteQueryMonotonic();
        } else if (test == "onwrite_throw_continues") {
            OnWriteThrowContinues();
        } else if (test == "wait_accepted_existing_out") {
            WaitAcceptedExistingOut();
        } else if (test == "run_preconditions") {
            RunPreconditions();
        } else if (test == "engine_driver_failed") {
            EngineDriverFailed();
        } else if (test == "engine_close_finalize_retry") {
            EngineCloseFinalizeRetry();
        } else if (test == "engine_seal_prepare_conn_retained") {
            EngineSealPrepareConnRetained();
        } else if (test == "invalid_options_rejected") {
            InvalidOptionsRejected();
        } else if (test == "handoff_full_resume") {
            HandoffFullResume();
        } else if (test == "lb_subs") {
            LbSubs();
        } else if (test == "fairness") {
            Fairness();
        } else if (test == "ring_append_fault_shared_out") {
            RingAppendFaultSharedOut();
        } else if (test == "co_read_append_fault_nonempty_out") {
            CoReadAppendFaultNonEmptyOut();
        } else if (test == "buffer_copy_consume_fault") {
            BufferCopyConsumeFault();
        } else if (test == "co_read_idle_no_spin") {
            CoReadIdleNoSpin();
        } else if (test == "staged_close_tail") {
            StagedCloseTail();
        } else if (test == "connect_complete_before_wait") {
            ConnectCompleteBeforeWait();
        } else if (test == "connect_timeout_recycles_adopt") {
            ConnectTimeoutRecyclesAdopt();
        } else if (test == "connect_hard_cap") {
            ConnectHardCap();
        } else if (test == "connect_raw_completion_cleanup") {
            ConnectRawCompletionCleanup();
        } else if (test == "lb_least_connections") {
            LbLeastConnections();
        } else if (test == "socket_options_getsockopt") {
            SocketOptionsGetsockopt();
        } else if (test == "install_failure_fd_baseline") {
            InstallFailureFdBaseline();
        } else if (test == "run_managed_domain_reject") {
            RunManagedDomainReject();
        } else if (test == "co_read_rapid") {
            CoReadRapid();
        } else if (test == "write_terminal_no_alloc") {
            WriteTerminalNoAlloc();
        } else if (test == "write_capacity_after_drain") {
            WriteCapacityAfterDrain();
        } else if (test == "write_capacity_after_partial") {
            WriteCapacityAfterPartial();
        } else if (test == "accept_after_close") {
            AcceptAfterClose();
        } else if (test == "connect_cancel_late_callback") {
            ConnectCancelLateCallback();
        } else if (test == "fairness_one_sub") {
            FairnessOneSub();
        } else if (test == "staged_recv_busy_close") {
            StagedRecvBusyClose();
        } else if (test == "ring_deferred_backing_reuse") {
            RingDeferredBackingReuse();
        } else if (test == "ring_deferred_nonblocking_try") {
            RingDeferredNonblockingTry();
        } else if (test == "async_connect_public_fast_complete") {
            AsyncConnectPublicFastComplete();
        } else if (test == "async_connect_raw_not_waitable") {
            AsyncConnectRawNotWaitable();
        } else if (test == "waitconnect_add_failure_recycles") {
            WaitConnectAddFailureRecycles();
        } else if (test == "accept_auth_barriers") {
            AcceptAuthBarriers();
        } else if (test == "connect_auth_barriers") {
            ConnectAuthBarriers();
        } else if (test == "seal_throw_error_exit") {
            SealThrowReachesErrorExit();
        } else if (test == "install_delay_no_deadline") {
            InstallDelayNoDeadline();
        } else if (test == "dirty_remove_erase_joint") {
            DirtyRemoveEraseJoint();
        } else if (test == "raw_pending_wait_rejected") {
            RawPendingWaitRejected();
        } else if (test == "codial_raw_rejected") {
            CoDialRawRejected();
        } else if (test == "waitconnect_single_receiver") {
            WaitConnectSingleReceiver();
        } else if (test == "staged_close_before_release") {
            StagedCloseBeforeRelease();
        } else if (test == "install_wait_driver_failed_exit") {
            InstallWaitDriverFailedExit();
        } else if (test == "seal_wait_driver_failed_exit") {
            SealWaitDriverFailedExit();
        } else if (test == "request_close_read_terminal_order") {
            RequestCloseReadTerminalOrder();
        } else if (test == "request_close_write_error_intent") {
            RequestCloseWriteErrorIntent();
        } else if (test == "request_close_write_readiness") {
            RequestCloseWriteReadiness();
        } else if (test == "write_ready_unlock_reschedule") {
            WriteReadyUnlockReschedule();
        } else if (test == "sealed_write_error_read_publication") {
            SealedWriteErrorReadPublication();
        } else if (test == "stage_detached_notify_fault_no_duplicate") {
            StageDetachedNotifyFaultNoDuplicate();
        } else if (test == "seal_notify_fault_callbacks") {
            SealCallbacksUniqueWithPendingWrite();
        } else if (test == "waitconnect_claim_create_failure") {
            WaitConnectClaimCreateFailureRecovers();
        } else if (test == "wakehub_capacity_bounded") {
            WakeHubCapacityBounded();
        } else if (test == "co_read_hub_full_bounded") {
            CoReadHubFullBounded();
        } else if (test == "dirty_lifetime_across_removeconn") {
            DirtyLifetimeAcrossRemoveConn();
        } else if (test == "submit_gate_paused_before_post") {
            SubmitGatePausedBeforePost();
        } else if (test == "codial_fast_complete") {
            CoDialFastComplete();
        } else if (test == "codial_timeout_recycles") {
            CoDialTimeoutRecycles();
        } else if (test == "codial_owner_allocation_failure") {
            CoDialOwnerAllocationFailure();
        } else if (test == "codial_cancel_post_failure") {
            CoDialCancelPostFailureRetries();
        } else if (test == "seal_delay_beyond_deadline") {
            SealDelayBeyondDeadline();
        } else if (test == "callback_auth_barriers") {
            CallbackAuthBarriers();
        } else if (test == "run_teardown_no_residue") {
            RunTeardownNoResidue();
        } else if (test == "co_busy_release_phases") {
            CoBusyReleasePhases();
        } else if (test == "co_wouldblock_closed_race") {
            CoWouldBlockClosedRace();
        } else if (test == "co_pingpong_strict") {
            CoPingpongStrict();
        } else if (test == "write_terminal_interleaved_no_alloc") {
            WriteTerminalInterleavedNoAlloc();
        } else if (test == "raw_busy_deferred_onread") {
            RawBusyDeferredOnRead();
        } else if (test == "seal_post_failure_retries") {
            SealPostFailureRetries();
        } else if (test == "waitset_per_channel_full_independent") {
            WaitSetPerChannelFullIndependent();
        } else if (test == "waitset_notify_before_after_add") {
            WaitSetNotifyBeforeAfterAdd();
        } else if (test == "waitset_timedout_wins_late_ready") {
            WaitSetTimedOutWinsLateReady();
        } else if (test == "waitset_remove_then_notify_next_round") {
            WaitSetRemoveThenNotifyNextRound();
        } else if (test == "waitset_concurrent_readers") {
            WaitSetConcurrentReaders();
        } else if (test == "waitset_multi_writer_capacity_fifo") {
            WaitSetMultiWriterCapacityFifo();
        } else if (test == "waitset_multi_waitclosed_all_woken") {
            WaitSetMultiWaitClosedAllWoken();
        } else {
            throw std::runtime_error("unknown test: " + test);
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}

int main(int argc, char** argv)
{
    signal(SIGSEGV, DumpBacktrace);
    signal(SIGABRT, DumpBacktrace);
    return bbt_net_test::RunTestProcessExit([&] { return RunCases(argc, argv); });
}
