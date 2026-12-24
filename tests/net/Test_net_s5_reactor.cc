/**
 * @file Test_net_s5_reactor.cc
 * S5 Reactor 确定性交错测试：dirty 登记去重、晚 Wake 寿命边界、ShutdownOwner 分阶段收口。
 *
 * 单 Connection 候选合并 ConnCore/ConnectionState 后，成员登记、dirty 链与
 * ShutdownOwner 阶段全部由唯一 Connection + Reactor 承载；本文件按同一真实
 * 风险在真实 Engine + loopback 上重建证据，竞态由 EngineTestAccess 屏障在
 * 目标阶段内同步制造，不睡眠、不改产品代码。
 *
 * 用例清单（ctest 名 net.s5_<行为>）：
 *   s5_wake_registered_once    同一连接重复 Wake 只入链一次；泵后 OnClose 恰 1
 *   s5_wake_late_window        Wake 已进入 MarkDirty 尚未登记时连接被驱逐，
 *                              放行后不入链、不访问已收口资源
 *   s5_wake_reactor_destroyed  Engine/Reactor 先销毁：残留句柄 Close/Wake 走
 *                              过期弱引用早退，不访问已拆对象；EOF 尾部顺序
 *   s5_wake_driver_unbound     在途 Wake 放行前，descriptor 已物理关闭、owner
 *                              已解绑、Released 已发布；放行后晚 Wake 早退
 *   s5_shutdownowner_stages    ShutdownOwner 推进到收口，OnClose 恰一、幂等；
 *                              OnClose 抛出仍收口；driver Failed 不伪造回调
 *   s5_shutdownowner_stage_faults 每个收口阶段注入故障后停在该阶段，续推完成，
 *                              OnClose 恰一次；EOF 尾部交付顺序
 *   s5_removeconn_dirty_window RemoveConn 撤链/擦除窗口内的晚 Wake 不重新入链，
 *                              DirtyCount 归 0、不访问已拆对象
 */
#define BOOST_TEST_NO_MAIN
#define BOOST_TEST_ALTERNATIVE_INIT_API
#include <boost/test/included/unit_test.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>

#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>

#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>

#include <bbt/coroutine/coroutine.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <fcntl.h>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace bbt::infra::net;
using namespace std::chrono_literals;

namespace {

static void Check(bool value, const char* expression, int line)
{
    if (!value) {
        throw std::runtime_error("line " + std::to_string(line) + ": " + expression);
    }
}

#define CHECK(expression) Check(static_cast<bool>(expression), #expression, __LINE__)

static bool WaitUntil(const std::function<bool()>& predicate, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::yield();
    }
    return predicate();
}

Address Loopback(int port)
{
    std::error_code error;
    Address address = Address::Ip("127.0.0.1", port, error);
    return address;
}

EngineConfig ServerConfig(const Address& listen)
{
    EngineConfig config;
    config.listen_addresses = {listen};
    config.runtime_progress = RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    return config;
}

void StartRuntime(std::size_t workers)
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = workers;
    g_bbt_coroutine_config->m_cfg_stack_size = 65536;
    g_scheduler->Start();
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

/**
 * 屏障守卫：CHECK 抛异常时先放行 owner/在途线程再 join，不让 joinable
 * std::thread 析构终止进程；正常路径幂等。
 */
struct BarrierGuard {
    std::mutex& mtx;
    std::atomic<bool>& release;
    std::condition_variable& cv;
    EngineRunner& runner;

    ~BarrierGuard() noexcept
    {
        {
            std::lock_guard<std::mutex> lock(mtx);
            release.store(true, std::memory_order_release);
        }
        cv.notify_all();
        runner.CloseAndJoin();
    }
};

/**
 * 可重复进入的阶段屏障：每次进入计一格并等待对应放行代次；测试线程
 * 逐格放行，钩子在 owner 线程执行期间引擎其余部分不被阻塞。
 */
struct StageGate {
    std::mutex mtx;
    std::condition_variable cv;
    std::atomic<int> entered{0};
    int released{0};
    bool open{false};

    std::function<void()> Hook()
    {
        return [this] {
            const int ticket = entered.fetch_add(1) + 1;
            std::unique_lock<std::mutex> lock(mtx);
            cv.wait(lock, [&] { return open || released >= ticket; });
        };
    }

    void ReleaseOne()
    {
        {
            std::lock_guard<std::mutex> lock(mtx);
            ++released;
        }
        cv.notify_all();
    }

    void OpenAll()
    {
        {
            std::lock_guard<std::mutex> lock(mtx);
            open = true;
        }
        cv.notify_all();
    }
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

bool SendAll(NativeSocket& client, const std::string& payload, std::chrono::milliseconds timeout)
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
            pollfd descriptor{static_cast<int>(client.Handle()), POLLOUT, 0};
            (void)::poll(&descriptor, 1, 10);
            continue;
        }
        return false;
    }
    return true;
}

/** 原始回调计数：accepted 与存下首条连接句柄，onClose 计数用于断言恰一次。 */
struct CountingHandler : RawHandler {
    std::atomic<int> accepted{0};
    std::atomic<int> onClose{0};
    std::mutex mutex;
    std::shared_ptr<Connection> stored;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        std::lock_guard<std::mutex> lock(mutex);

        /**
         * 先在锁内发布句柄，再置就绪：accepted>=1 时必可读到非空 stored。
         */
        stored = std::move(connection);
        accepted.fetch_add(1, std::memory_order_release);
    }

    void OnClose(std::shared_ptr<Connection>, std::error_code) override { onClose.fetch_add(1); }
};

/**
 * 对象级 driver 观察版 handler：OnClose 在 owner 短回调域执行时，
 * 驱动本回调的 driver/context 必须仍然有效——按弱引用现场采样，不成为保活方。
 */
struct DriverProbeHandler : CountingHandler {
    std::vector<std::weak_ptr<ReactorDriver>> drivers;
    std::atomic<int> drivers_live_at_close{-1};
    std::atomic<std::size_t> driver_count_at_close{0};

    void OnClose(std::shared_ptr<Connection> connection, std::error_code reason) override
    {
        std::size_t live = 0;
        for (const auto& weak : drivers) {
            live += weak.lock() ? 1 : 0;
        }
        drivers_live_at_close.store(static_cast<int>(live));
        driver_count_at_close.store(drivers.size());
        CountingHandler::OnClose(std::move(connection), reason);
    }
};

/**
 * OnClose 抛出版本：验证 owner 回调异常在调用点隔离、收口仍完成且恰一次。
 */
struct ThrowingHandler : RawHandler {
    std::atomic<int> accepted{0};
    std::atomic<int> onClose{0};
    std::mutex mutex;
    std::shared_ptr<Connection> stored;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        stored = std::move(connection);
        accepted.fetch_add(1, std::memory_order_release);
    }

    void OnClose(std::shared_ptr<Connection>, std::error_code) override
    {
        onClose.fetch_add(1);
        throw std::runtime_error("s5 close callback");
    }
};

const std::error_code kCloseReason = std::make_error_code(std::errc::operation_canceled);

/**
 * 交付一条真实 loopback 连接并取出服务端句柄与其 fd。
 */
struct DeliveredConn {
    std::shared_ptr<Connection> conn;
    int fd{-1};
};

DeliveredConn DeliverOne(Engine& engine, CountingHandler& handler, NativeSocket& client, const Address& address)
{
    DeliveredConn out;
    bool ok = false;
    client = ConnectClient(address, ok);
    CHECK(ok);
    CHECK(WaitUntil([&] { return handler.accepted.load() >= 1; }, 10000ms));
    {
        std::lock_guard<std::mutex> lock(handler.mutex);
        out.conn = handler.stored;
    }
    CHECK(out.conn);
    out.fd = EngineTestAccess::FirstConnectionFd(engine);
    CHECK(out.fd >= 0);
    return out;
}

/**
 * ----------------------------------------------------------------
 * 端到端用例：真实 Engine + loopback TCP
 * ----------------------------------------------------------------
 *
 * 同一连接重复 Wake 只入链一次。
 *
 * 时序：服务端读入字节后，recv 提交的唤醒进入 AfterDirtyWeakLock 窗口并被
 * 屏障阻塞（尚未登记）；测试线程再发起 Close() 导致第二次 Wake。阻塞期脏链
 * 不被泵走：连续采样 DirtyCount<=1；放行后第一次 Wake 重入发现已入链，不重复
 * 登记；泵后脏链归 0、OnClose 恰 1。
 */
static void S5WakeRegisteredOnce()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine engine(handler);

    /**
     * Idle 阶段预装 test_hooks：Running 后 owner 才创建，之后才能按阶段武装屏障。
     */
    EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));

    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    CHECK(!addresses.empty());

    NativeSocket client;
    auto delivered = DeliverOne(engine, *handler, client, addresses[0]);
    auto conn = delivered.conn;

    std::mutex mtx;
    std::condition_variable cv;
    std::atomic<bool> hook_entered{false};
    std::atomic<bool> release{false};

    /* 声明在被钩子捕获的对象之后，最先析构 */
    BarrierGuard guard{mtx, release, cv, runner};

    /**
     * 已进入 MarkDirty，尚未登记入链
     */
    EngineTestAccess::SetDirtyBarrierOnce(engine, [&] {
        hook_entered = true;
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [&] { return release.load(); });
    });

    /**
     * Wake #1：服务端读入 'x' → recv 提交 → NotifyDataChanged → WakeOwner 阻塞于登记前。
     */
    CHECK(SendAll(client, "x", 5000ms));
    CHECK(WaitUntil([&] { return hook_entered.load(); }, 10000ms));

    /**
     * Wake #2：同一连接 Close() → RequestClose → WakeOwner，在 Wake #1 登记前完成。
     */
    CHECK(!conn->Close());

    /**
     * 阻塞期采样：连续读取 DirtyCount 不超过 1（登记去重），无重复入链。
     */
    CHECK(WaitUntil([&] { return EngineTestAccess::DirtyCount(engine) == 1; }, 10000ms));
    for (int i = 0; i < 2000; ++i) {
        CHECK(EngineTestAccess::DirtyCount(engine) <= 1);
        std::this_thread::yield();
    }

    {
        std::lock_guard<std::mutex> lock(mtx);
        release = true;
    }
    cv.notify_all();

    /**
     * 泵入链：CloseRequested → ShutdownOwner → OnClose ×1 → Released → RemoveConn。
     */
    CHECK(WaitUntil(
        [&] { return EngineTestAccess::DirtyCount(engine) == 0 && ConnectionTestAccess::OwnerReclaimed(*conn); },
        10000ms));
    CHECK(handler->onClose == 1);

    runner.CloseAndJoin();
    CHECK(!runner.error);
}

/**
 * Wake 已进入 MarkDirty 尚未登记时连接被驱逐：放行后不入链。
 *
 * 时序：晚 Wake（残留句柄的空读触发）在 AfterDirtyWeakLock 屏障内被扣住；
 * 主线程 Close 并完成收口、RemoveConn 撤链擦除；放行后晚 Wake 续行发现登记
 * 已不在，不入链、不访问已收口对象。
 */
static void S5WakeLateWindow()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine engine(handler);

    /**
     * Idle 阶段预装 test_hooks：Running 后 owner 才创建，之后才能按阶段武装屏障。
     */
    EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));

    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    CHECK(!addresses.empty());

    NativeSocket client;
    auto delivered = DeliverOne(engine, *handler, client, addresses[0]);
    auto conn = delivered.conn;

    std::mutex mtx;
    std::condition_variable cv;
    std::atomic<bool> hook_entered{false};
    std::atomic<bool> release{false};
    BarrierGuard guard{mtx, release, cv, runner};

    EngineTestAccess::SetDirtyBarrierOnce(engine, [&] {
        hook_entered = true;
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [&] { return release.load(); });
    });

    /* 晚 Wake：空 ring 上的残留读走 WouldBlock → WakeOwnerOnly → MarkDirty，扣在登记前。 */
    std::atomic<bool> wake_done{false};
    std::thread wake_thread([&] {
        std::string sink;
        (void)conn->TryRead(sink);
        wake_done.store(true);
    });

    struct WakeJoiner {
        std::thread& thread;
        std::mutex& mtx;
        std::atomic<bool>& release;
        std::condition_variable& cv;

        ~WakeJoiner()
        {
            {
                std::lock_guard<std::mutex> lock(mtx);
                release.store(true);
            }
            cv.notify_all();
            if (thread.joinable())
                thread.join();
        }
    } wake_joiner{wake_thread, mtx, release, cv};

    /**
     * 进入目标阶段
     */
    CHECK(WaitUntil([&] { return hook_entered.load(); }, 10000ms));

    /**
     * 窗口内驱逐连接：主线程 Close 的 Wake 直接登记（屏障已被消耗），owner
     * 完成 ShutdownOwner 并 RemoveConn。
     */
    CHECK(!conn->Close());
    CHECK(WaitUntil([&] { return ConnectionTestAccess::OwnerReclaimed(*conn); }, 10000ms));
    CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(engine) == 0; }, 10000ms));
    CHECK(handler->onClose == 1);

    /**
     * 放行晚 Wake：续行发现登记已撤，不入链、DirtyCount 归 0、不崩溃。
     */
    {
        std::lock_guard<std::mutex> lock(mtx);
        release = true;
    }
    cv.notify_all();
    wake_thread.join();
    CHECK(wake_done.load());
    CHECK(EngineTestAccess::DirtyCount(engine) == 0);

    /**
     * 收口回调恰一次，晚 Wake 不伪造第二份责任
     */
    CHECK(handler->onClose == 1);

    (void)client.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
}

/**
 * Engine/Reactor 先销毁：残留句柄的 Close/Wake 走过期弱引用早退。
 *
 * 残留 shared_ptr 不延寿 descriptor/context：收口后 fd 物理关闭、Released
 * 发布，引擎销毁后 conn->Close() 走「owner 过期 + 已释放」的本地闭环，
 * 不触碰已拆 Reactor/driver；尾部字节先于 EOF 交付且只交付一次。
 */
static void S5WakeReactorDestroyed()
{
    StartRuntime(2);
    const std::string tail = "s5-residue-tail";
    std::shared_ptr<Connection> conn;
    int fd = -1;
    {
        auto handler = std::make_shared<CountingHandler>();
        Engine engine(handler);

        /**
         * Idle 阶段预装 test_hooks：Running 后 owner 才创建，之后才能按阶段武装屏障。
         */
        EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
        EngineRunner runner(engine, ServerConfig(Loopback(0)));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));
        std::vector<Address> addresses;
        CHECK(!engine.LocalAddresses(addresses));
        CHECK(!addresses.empty());

        NativeSocket client;
        auto delivered = DeliverOne(engine, *handler, client, addresses[0]);
        conn = delivered.conn;
        fd = delivered.fd;

        /**
         * 尾部数据 + 半关闭：EOF 与尾字节同窗口到达。
         */
        CHECK(SendAll(client, tail, 5000ms));
        CHECK(::shutdown(client.Handle(), SHUT_WR) == 0);
        CHECK(WaitUntil([&] { return conn->ReadEof(); }, 10000ms));

        /**
         * 物理收口后引擎整代停止：fd 已关、Released 已发布，句柄仍可查。
         */
        CHECK(!conn->Close());
        CHECK(WaitUntil([&] { return ConnectionTestAccess::OwnerReclaimed(*conn); }, 10000ms));
        CHECK(handler->onClose == 1);
        runner.CloseAndJoin();
        CHECK(!runner.error);
        CHECK(engine.Phase() == EnginePhase::Stopped);
        (void)client.Close();

        /**
         * engine/handler 在此出作用域销毁：Reactor、driver 与 impl 全部拆除。
         */
    }

    /**
     * descriptor 在残留句柄存活期间已物理关闭：不以句柄存活续命 fd/context。
     */
    CHECK(::fcntl(fd, F_GETFD) < 0);
    CHECK(ConnectionTestAccess::OwnerReclaimed(*conn));

    /**
     * 晚 Wake：owner 弱引用已过期，Close/Wake 走本地闭环，不访问已拆对象。
     */
    CHECK(!conn->Close());
    std::string out;
    const auto first = conn->TryRead(out);
    CHECK(first.status == ReadStatus::Ok);

    /**
     * 尾部先于 EOF 完整交付，残留引用可消费已收字节
     */
    CHECK(out == tail);
    out.clear();
    const auto second = conn->TryRead(out);
    CHECK(second.status == ReadStatus::Eof);

    /**
     * 无重复字节
     */
    CHECK(out.empty());
}

/**
 * 在途 Wake 放行前，descriptor 已物理关闭、owner 已解绑、Released 已发布。
 *
 * 时序：Close 的 Wake 在 AfterDirtyWeakLock 屏障内被扣住（在途）；主线程推动
 * Engine 整代停止——owner 完成 ShutdownOwner、物理关闭 fd、解绑 driver；
 * 全程在途 Wake 未放行。断言三点皆已成立后放行：晚 Wake 在租约/封口检查处
 * 早退，不登记、不唤醒、不访问已拆对象。
 */
static void S5WakeDriverUnbound()
{
    StartRuntime(2);
    auto probe = std::make_shared<DriverProbeHandler>();
    Engine engine(probe);

    /**
     * Idle 阶段预装 test_hooks：Running 后 owner 才创建，之后才能按阶段武装屏障。
     */
    EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));

    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    CHECK(!addresses.empty());

    NativeSocket client;
    auto delivered = DeliverOne(engine, *probe, client, addresses[0]);
    auto conn = delivered.conn;
    const int fd = delivered.fd;

    /*
     * 对象级观察：只借弱引用取本代已绑定 driver。向量非空证明观察目标真实
     * 存在；测试线程不成为 context 的保活方。probe 在 Running 前已是 handler，
     * 此刻补上观察槽——OnClose 时驱动回调的 driver/context 必须仍有效。
     */
    const auto drivers = EngineTestAccess::ObserveBoundDrivers(engine);
    CHECK(!drivers.empty());
    {
        std::size_t live = 0;
        for (const auto& weak : drivers) {
            live += weak.lock() ? 1 : 0;
        }

        /**
         * Running 期全部 driver 存活
         */
        CHECK(live == drivers.size());
    }
    probe->drivers = drivers;

    std::mutex mtx;
    std::condition_variable cv;
    std::atomic<bool> hook_entered{false};
    std::atomic<bool> release{false};

    EngineTestAccess::SetDirtyBarrierOnce(engine, [&] {
        hook_entered = true;
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [&] { return release.load(); });
    });

    /* 在途 Wake：conn->Close() 的 WakeOwner 在登记前被屏障扣住。 */
    std::atomic<bool> wake_returned{false};
    std::thread wake_thread([&] {
        (void)conn->Close();
        wake_returned.store(true);
    });

    struct WakeJoiner {
        std::thread& thread;
        std::mutex& mtx;
        std::atomic<bool>& release;
        std::condition_variable& cv;

        ~WakeJoiner()
        {

            /**
             * 任何 CHECK 失败都先放行再 join，不让 joinable 线程析构 terminate。
             */
            {
                std::lock_guard<std::mutex> lock(mtx);
                release.store(true);
            }
            cv.notify_all();
            if (thread.joinable())
                thread.join();
        }
    } wake_joiner{wake_thread, mtx, release, cv};

    CHECK(WaitUntil([&] { return hook_entered.load(); }, 10000ms));

    /**
     * 在途 Wake 未放行期间整代停止：ShutdownOwner 关闭 fd、解除绑定、发布回收。
     */
    runner.CloseAndJoin();
    CHECK(!runner.error);
    CHECK(engine.Phase() == EnginePhase::Stopped);
    CHECK(ConnectionTestAccess::OwnerReclaimed(*conn));

    /**
     * descriptor 先于放行物理关闭
     */
    CHECK(::fcntl(fd, F_GETFD) < 0);
    CHECK(probe->onClose == 1);

    /**
     * 对象级次序：OnClose 时刻（descriptor 已销毁）驱动回调的各 driver 全部
     * 仍存活——回调本就运行在其 context 上，不存在「先拆 context 再回调」。
     */
    CHECK(probe->driver_count_at_close.load() == drivers.size());
    CHECK(probe->drivers_live_at_close.load() == static_cast<int>(drivers.size()));

    /**
     * 证明 Wake 仍在途，以上事实先于其放行
     */
    CHECK(!wake_returned.load());

    /**
     * 对象级证明：driver/context 在 wake 放行前已全部析构。
     */
    {
        std::size_t expired = 0;
        for (const auto& weak : drivers) {
            expired += weak.expired() ? 1 : 0;
        }

        /**
         * 全部 bound driver expired，无残存保活方
         */
        CHECK(expired == drivers.size());
    }

    /**
     * 放行：租约已过期/服务已封口，MarkDirty 早退，不登记、不崩溃。
     */
    {
        std::lock_guard<std::mutex> lock(mtx);
        release = true;
    }
    cv.notify_all();
    wake_thread.join();
    CHECK(wake_returned.load());
    CHECK(EngineTestAccess::DirtyCount(engine) == 0);
    CHECK(engine.CountConnections() == 0);
    (void)client.Close();
}

/**
 * ShutdownOwner：推进到收口，OnClose 恰一次，重复关闭幂等；
 * OnClose 抛出仍收口；driver Failed 的控制域收口不伪造用户回调。
 */
static void S5ShutdownOwnerStages()
{
    StartRuntime(2);

    /**
     * 正常推进：Close → 收口完成，OnClose 恰一次，重复 Close 幂等不重复派发。
     */
    {
        auto handler = std::make_shared<CountingHandler>();
        Engine engine(handler);

        /**
         * Idle 阶段预装 test_hooks：Running 后 owner 才创建，之后才能按阶段武装屏障。
         */
        EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
        EngineRunner runner(engine, ServerConfig(Loopback(0)));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));
        std::vector<Address> addresses;
        CHECK(!engine.LocalAddresses(addresses));
        NativeSocket client;
        auto delivered = DeliverOne(engine, *handler, client, addresses[0]);
        auto conn = delivered.conn;

        CHECK(!conn->Close());
        CHECK(WaitUntil([&] { return ConnectionTestAccess::OwnerReclaimed(*conn); }, 10000ms));
        CHECK(conn->Closed());
        CHECK(handler->onClose == 1);

        /**
         * 幂等：不重复收口、不重复回调
         */
        CHECK(!conn->Close());
        CHECK(handler->onClose == 1);
        (void)client.Close();
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * OnClose 抛出：owner 在调用点隔离用户异常，收口仍完成且恰一次。
     */
    {
        auto handler = std::make_shared<ThrowingHandler>();
        Engine engine(handler);

        /**
         * Idle 阶段预装 test_hooks：Running 后 owner 才创建，之后才能按阶段武装屏障。
         */
        EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
        EngineRunner runner(engine, ServerConfig(Loopback(0)));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));
        std::vector<Address> addresses;
        CHECK(!engine.LocalAddresses(addresses));
        NativeSocket client;
        bool ok = false;
        client = ConnectClient(addresses[0], ok);
        CHECK(ok);
        CHECK(WaitUntil([&] { return handler->accepted.load() >= 1; }, 10000ms));
        std::shared_ptr<Connection> conn;
        {
            std::lock_guard<std::mutex> lock(handler->mutex);
            conn = handler->stored;
        }
        CHECK(conn);
        CHECK(!conn->Close());
        CHECK(WaitUntil([&] { return ConnectionTestAccess::OwnerReclaimed(*conn); }, 10000ms));
        CHECK(handler->onClose == 1);

        /**
         * 异常被隔离计数，不逃逸、不吞没
         */
        CHECK(engine.HandlerErrorCount() == 1);
        (void)client.Close();
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * driver Failed：控制域 CancelControl 冻结收口，不调用用户回调；整代
     * 以真实错误出口结束。
     */
    {
        auto handler = std::make_shared<CountingHandler>();
        Engine engine(handler);

        /**
         * Idle 阶段预装 test_hooks：Running 后 owner 才创建，之后才能按阶段武装屏障。
         */
        EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
        EngineRunner runner(engine, ServerConfig(Loopback(0)));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));
        std::vector<Address> addresses;
        CHECK(!engine.LocalAddresses(addresses));
        NativeSocket client;
        auto delivered = DeliverOne(engine, *handler, client, addresses[0]);
        auto conn = delivered.conn;

        CHECK(!EngineTestAccess::InjectDriverFailure(engine));
        CHECK(WaitUntil([&] { return ConnectionTestAccess::OwnerReclaimed(*conn); }, 10000ms));

        /**
         * Failed 冻结收口，不伪造 OnClose
         */
        CHECK(handler->onClose == 0);
        runner.CloseAndJoin();
        CHECK(runner.error);
        CHECK(engine.Phase() == EnginePhase::Stopped);
        (void)client.Close();
    }
}

/**
 * 收口各阶段注入一次故障：首次推进停在该阶段，续推从故障阶段完成，
 * OnClose 恰好一次，不重复派发；fd/终态/回收的相对顺序逐阶段断言，
 * 尾部字节先于 EOF 交付且只一次。
 *
 * 中间状态采样点确定性化：BeforeShutdownStage 重复屏障把第二次推进扣在
 * 入口——此刻状态恰好等于首次推进在故障点返回时的现场，无竞态采样。
 */
static void S5ShutdownOwnerStageFaults()
{
    StartRuntime(2);
    const std::string tail = "s5-stage-tail";

    struct CaseDef {
        FaultPoint fault;
        bool fd_closed_at_pause;
        bool closed_at_pause;
        int onclose_at_pause;
    };

    const CaseDef cases[] = {
        {FaultPoint::CloseBackend, false, false, 0},
        {FaultPoint::PublishCloseState, true, false, 0},
        {FaultPoint::DeliverCloseCallbacks, true, true, 0},
        {FaultPoint::PublishOwnerReleased, true, true, 1},
    };

    for (const auto& def : cases) {
        auto handler = std::make_shared<CountingHandler>();
        Engine engine(handler);

        /**
         * Idle 阶段预装 test_hooks：Running 后 owner 才创建，之后才能按阶段武装屏障。
         */
        EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
        EngineRunner runner(engine, ServerConfig(Loopback(0)));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));
        std::vector<Address> addresses;
        CHECK(!engine.LocalAddresses(addresses));
        NativeSocket client;
        auto delivered = DeliverOne(engine, *handler, client, addresses[0]);
        auto conn = delivered.conn;
        const int fd = delivered.fd;

        /**
         * 尾部字节先入 ring（owner 真实 recv 提交）。
         */
        CHECK(SendAll(client, tail, 5000ms));
        CHECK(WaitUntil([&] { return conn->ReadableBytes() == tail.size(); }, 10000ms));

        /* 重复屏障：每次 ShutdownOwner 入口扣一格。 */
        StageGate gate;
        EngineTestAccess::ArmHook(engine, HookPoint::BeforeShutdownStage, gate.Hook(), false);
        EngineTestAccess::ArmFault(engine, def.fault);

        CHECK(!conn->Close());

        /**
         * 第一次推进：入口（格 1）→ 放行 → 故障点返回，回收未完成。
         */
        CHECK(WaitUntil([&] { return gate.entered.load() >= 1; }, 10000ms));
        gate.ReleaseOne();

        /**
         * 第二次推进由故障后的 WakeOwner 驱动：入口（格 2）扣住 = 故障现场。
         */
        CHECK(WaitUntil([&] { return gate.entered.load() >= 2; }, 10000ms));

        /**
         * 故障现场断言：阶段边界的状态恰好停住。
         */
        CHECK(!ConnectionTestAccess::OwnerReclaimed(*conn));
        CHECK(conn->Closed() == def.closed_at_pause);
        CHECK(handler->onClose == def.onclose_at_pause);
        if (def.fd_closed_at_pause) {
            CHECK(::fcntl(fd, F_GETFD) < 0);
        } else {
            CHECK(::fcntl(fd, F_GETFD) >= 0);
        }

        /**
         * 放行续推：故障已消耗，推进到收口完成；不再有故障点停留。
         */
        gate.ReleaseOne();
        CHECK(WaitUntil([&] { return ConnectionTestAccess::OwnerReclaimed(*conn); }, 10000ms));
        CHECK(conn->Closed());
        CHECK(handler->onClose == 1);
        gate.OpenAll();
        EngineTestAccess::ArmHook(engine, HookPoint::BeforeShutdownStage, {}, false);

        /**
         * 幂等：重复 Close 不重复收口、不重复回调。
         */
        CHECK(!conn->Close());
        CHECK(handler->onClose == 1);

        /* EOF 顺序：尾部先于 EOF 交付且只一次；残留引用在收口后仍可消费。 */
        std::string out;
        const auto first = conn->TryRead(out);
        CHECK(first.status == ReadStatus::Ok);
        CHECK(out == tail);
        out.clear();
        const auto second = conn->TryRead(out);
        CHECK(second.status == ReadStatus::Eof);
        CHECK(out.empty());

        (void)client.Close();
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }
}

/**
 * RemoveConn 撤链/擦除窗口内的晚 Wake 不重新入链。
 *
 * 时序：客户端半关闭使服务端读 EOF 并收口；RemoveConn 在撤链后、擦除前被
 * 屏障扣住（仍持登记锁）；此刻晚 Wake 进入 MarkDirty 阻塞于同一把锁——
 * 它到达窗口时登记必已擦除。放行后擦除完成、晚 Wake 查无登记，不入链。
 */
static void S5RemoveConnDirtyWindow()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine engine(handler);

    /**
     * Idle 阶段预装 test_hooks：Running 后 owner 才创建，之后才能按阶段武装屏障。
     */
    EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));

    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    CHECK(!addresses.empty());

    NativeSocket client;
    auto delivered = DeliverOne(engine, *handler, client, addresses[0]);
    auto conn = delivered.conn;

    std::mutex mtx;
    std::condition_variable cv;
    std::atomic<bool> remove_entered{false};
    std::atomic<bool> release{false};
    BarrierGuard guard{mtx, release, cv, runner};

    /**
     * 撤链完成、擦除未行，仍持登记锁
     */
    EngineTestAccess::SetRemoveBarrierOnce(engine, [&] {
        remove_entered = true;
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [&] { return release.load(); });
    });

    /**
     * 触发收口：EOF 只终结读方向，连接收口须显式 Close；ShutdownOwner 完成
     * 后 RemoveConn 进入窗口并被扣住。
     */
    CHECK(::shutdown(client.Handle(), SHUT_WR) == 0);
    const auto first_reason = std::make_error_code(std::errc::operation_canceled);
    CHECK(!conn->Close(first_reason));
    CHECK(WaitUntil([&] { return remove_entered.load(); }, 10000ms));
    CHECK(conn->Closed());
    CHECK(conn->CloseReason() == first_reason);
    CHECK(handler->onClose == 1);

    /*
     * 晚 Wake：空读走 EOF 终态 → WakeOwnerOnly → MarkDirty，阻塞于登记锁。
     * 探测钩子只能在 RemoveConn 已扣住后武装——否则会被收口自身的 Wake 消耗。
     */
    std::atomic<bool> wake_entered{false};
    std::atomic<bool> wake_done{false};
    constexpr int close_count = 4;
    std::vector<std::thread> closers(close_count);
    int ready_to_close = 0;
    std::atomic<int> returned{0};
    std::error_code close_results[close_count];
    EngineTestAccess::ArmHook(engine, HookPoint::AfterDirtyWeakLock, [&] { wake_entered.store(true); }, true);
    std::thread wake_thread([&] {
        std::string sink;
        (void)conn->TryRead(sink);
        wake_done.store(true);
    });

    struct WakeJoiner {
        std::thread& thread;
        std::vector<std::thread>& closers;
        std::mutex& mtx;
        std::atomic<bool>& release;
        std::condition_variable& cv;

        ~WakeJoiner()
        {
            {
                std::lock_guard<std::mutex> lock(mtx);
                release.store(true);
            }
            cv.notify_all();
            if (thread.joinable())
                thread.join();
            for (auto& closer : closers) {
                if (closer.joinable())
                    closer.join();
            }
        }
    } wake_joiner{wake_thread, closers, mtx, release, cv};

    CHECK(WaitUntil([&] { return wake_entered.load(); }, 10000ms));

    /**
     * 晚 Wake 已进 MarkDirty 但未完成：RemoveConn 仍持锁，擦除必然尚未发生。
     */
    CHECK(!wake_done.load());

    /**
     * 同一窗口内四个调用者到齐再发起 Close；它们须在登记锁放行前成功返回。
     */
    for (int i = 0; i < close_count; ++i) {
        closers[i] = std::thread([&, i] {
            {
                std::unique_lock<std::mutex> lock(mtx);
                if (++ready_to_close == close_count)
                    cv.notify_all();
                cv.wait(lock, [&] { return ready_to_close == close_count || release.load(); });
            }
            close_results[i] = conn->Close(std::make_error_code(std::errc::timed_out));
            ++returned;
        });
    }
    CHECK(WaitUntil([&] { return returned.load() == close_count; }, 1000ms));
    for (const auto& result : close_results)
        CHECK(!result);
    CHECK(conn->CloseReason() == first_reason);
    CHECK(!wake_done.load());

    /**
     * 放行：擦除先于晚 Wake 取锁完成（同一把互斥锁排序），晚 Wake 查无登记。
     */
    {
        std::lock_guard<std::mutex> lock(mtx);
        release = true;
    }
    cv.notify_all();
    wake_thread.join();
    CHECK(wake_done.load());
    CHECK(EngineTestAccess::DirtyCount(engine) == 0);
    CHECK(EngineTestAccess::ConnectionCount(engine) == 0);
    CHECK(ConnectionTestAccess::OwnerReclaimed(*conn));

    /**
     * EOF 收口的 OnClose 恰一次，无伪造重复
     */
    CHECK(handler->onClose == 1);

    (void)client.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
}

static int RunCases(int argc, char** argv)
{
    try {
        CHECK(argc == 2);
        const std::string test = argv[1];
        if (test == "wake_registered_once") {
            S5WakeRegisteredOnce();
        } else if (test == "wake_late_window") {
            S5WakeLateWindow();
        } else if (test == "wake_reactor_destroyed") {
            S5WakeReactorDestroyed();
        } else if (test == "wake_driver_unbound") {
            S5WakeDriverUnbound();
        } else if (test == "shutdownowner_stages") {
            S5ShutdownOwnerStages();
        } else if (test == "shutdownowner_stage_faults") {
            S5ShutdownOwnerStageFaults();
        } else if (test == "removeconn_dirty_window") {
            S5RemoveConnDirtyWindow();
        } else {
            throw std::runtime_error("unknown test: " + test);
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}

} // namespace

#include "ProcessRuntimeTestMain.hpp"

int main(int argc, char** argv)
{
    return bbt_net_test::RunTestProcessExit([&] { return RunCases(argc, argv); });
}
