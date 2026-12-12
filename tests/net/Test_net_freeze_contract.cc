
/**
 * net 最小 API 冻结契约测试（计划 / –）。
 *
 * 与 b4_contract / r2_tcp 的分工：这里只针对"冻结后的公共面"与取消的内部接缝
 * 做可判别回归，不重复业务往返。每个用例名对应计划 的一行场景：
 * co_context_gate 四个 Co 入口在非法执行域零消费/零提交/零建连
 * options_contract 保留字段边界 + 默认值（编译期删除由负向 TU 证明）
 * write_output_reuse 写输出只描述本次调用；真实前缀、逐笔回调与关闭首因
 * output_preservation 失败不覆盖调用者 out（CoRead/CoAccept/CoDial）
 * connect_delivery raw 单一交付：out_id/回调 once+相等/拒绝不变；
 * 早到交付用提交后屏障确定性制造（回调确在返回前）
 * connect_failure_cleanup 未交付退出全回收（建立失败/满额/超时/取消）
 * accept_configuration 无 handler 无 handoff 拒绝 + handler/handoff 共存
 *
 * 编译期"公共面不含 State/内部构造/测试屏障/旧等待 API"由
 * net.freeze_public_surface（tests/net/consumers/expect_public_surface.cmake +
 * consumers/public_surface_negative/neg_*.cc）以正向 TU 与逐项负向 TU 证明。
 * 本文件除公共头外只经 detail/TestAccess、detail/CoInternal、detail/EngineTestAccess
 * 注入交错与内部状态；这些接缝不回到公共面，也不被公共 consumer 引用。
 */
#include <bbt/infra/CloseOptions.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/IConnection.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>

#include <bbt/infra/net/Types.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/OptionsNormalize.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <csignal>
#include <cstdlib>
#include <new>
#include <execinfo.h>
#include <filesystem>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/LocalThread.hpp>

using namespace bbt::infra::net;
using namespace std::chrono_literals;

/**
 * ---- 分配失败注入（仅本可执行文件；thread_local 只影响设置它的线程）----
 */
namespace {
thread_local bool g_fail_alloc = false;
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
        "net.freeze");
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

static std::size_t CountFds()
{
    return static_cast<std::size_t>(
        std::distance(std::filesystem::directory_iterator("/proc/self/fd"), std::filesystem::directory_iterator{}));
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

static EngineConfig ServerConfig(const Address& listen, std::size_t subs = 1)
{
    EngineConfig config;
    config.listen_addresses = {listen};
    config.runtime_progress = RuntimeProgress::Independent;
    config.options.num_event_loop = static_cast<std::int64_t>(subs);
    return config;
}

static EngineConfig ClientConfig()
{
    EngineConfig config;
    config.runtime_progress = RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    return config;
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

struct NullHandler : RawHandler {};

static void ReceiveBytes(const std::shared_ptr<Connection>& connection, std::string_view bytes)
{
    int pair[2];
    CHECK(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0);
    const auto written = ::write(pair[0], bytes.data(), bytes.size());
    const auto received = ConnectionTestAccess::Receive(connection, pair[1], bytes.size());
    ::close(pair[0]);
    ::close(pair[1]);
    CHECK(written == static_cast<ssize_t>(bytes.size()));
    CHECK(received.status == ReadStatus::Ok && received.bytes == bytes.size());
}

/**
 * co_context_gate
 */
namespace {

struct GateProbe {
    std::error_code read_error;
    std::error_code write_error;
    std::error_code accept_error;
    std::error_code dial_error;
    std::size_t sent{0};
    std::string read_out;
};

/**
 * 在给定调用域内跑四个 Co 入口；调用者预先放好"快路径"条件（有数据/零长写/
 * 已就绪 handoff 队列），从而证明拒绝发生在消费/提交/出队之前。
 */
GateProbe RunAllCoEntries(
    const std::shared_ptr<Connection>& connection,
    Engine& accept_engine,
    Engine& dial_engine,
    const Address& dial_address)
{
    GateProbe probe;
    TcpConnectionHandle co_conn{connection};
    auto [read_data, read_error] = co_conn.CoRead(Until(50ms));
    probe.read_error = read_error;
    if (!read_error) {
        read_data.AppendTo(probe.read_out);
    }
    const auto report = co_conn.CoWrite("", Until(50ms));
    probe.write_error = std::get<1>(report);
    probe.sent = std::get<0>(report);
    const auto accepted = accept_engine.CoAccept(Until(50ms));
    probe.accept_error = accepted.error;
    const auto dialed = dial_engine.CoDial(dial_address, Until(50ms));
    probe.dial_error = dialed.error;
    return probe;
}

void CheckGateProbe(const GateProbe& probe, const char* domain)
{
    const auto not_permitted = std::make_error_code(std::errc::operation_not_permitted);
    CHECK(probe.read_error == not_permitted);
    CHECK(probe.write_error == not_permitted);
    CHECK(probe.accept_error == not_permitted);
    CHECK(probe.dial_error == not_permitted);
    CHECK(probe.sent == 0);

    /**
     * CoRead 失败不改 out
     */
    CHECK(probe.read_out.empty());
    std::cout << "co_context_gate domain=" << domain << " all=operation_not_permitted\n";
}

// clang-format off
}
// clang-format on

static void CoContextGate()
{

    /**
     * server 占 main+1 sub，host 另占 1 sub
     */
    StartRuntime(4);

    /**
     * 服务端：handler + handoff，用来观察"已就绪 accept 是否被出队"。
     */
    struct GateHandler : RawHandler {
        std::mutex mutex;
        std::packaged_task<GateProbe()> probe;

        void OnRead(std::shared_ptr<Connection>) override
        {
            std::packaged_task<GateProbe()> once;
            {
                std::lock_guard<std::mutex> lock(mutex);
                once = std::move(probe);
            }
            if (once.valid())
                once();
        }
    };

    auto handler = std::make_shared<GateHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    CHECK(!server.EnableAcceptHandoff(4));
    EngineRunner server_runner(server, ServerConfig(Loopback(0), 1));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> server_addresses;
    CHECK(!server.LocalAddresses(server_addresses));

    /**
     * client-only + handoff：用于非法域 CoAccept（无 main owner → not_supported 是
     * 合法域下的结果，这里只关心 gate 先行，所以另建一个已配置 handoff 的 server）。
     */
    Engine host{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(host);
    EngineRunner host_runner(host, ClientConfig());
    CHECK(WaitUntil([&] { return host.Phase() == EnginePhase::Running; }, 3000ms));

    /* 两个写名额中预占一个，非法域返回后还能占用且只能占用剩余的一个。 */
    auto connection = ConnectionTestAccess::Make(7, 4096, 1024, 2, nullptr);
    ReceiveBytes(connection, "pending-bytes");
    CHECK(!connection->AsyncWrite("queued"));
    const auto ring_before = connection->ReadableBytes();
    CHECK(ConnectionTestAccess::Inspect(connection).can_accept_one);
    const auto queue_before = ConnectionTestAccess::Inspect(connection).access_generation;

    /**
     * 让 handoff 队列里真实有一个已接纳连接（否则"不出队"无法判别）。
     */
    auto client = ConnectClient(server_addresses[0]);
    CHECK(WaitUntil([&] { return server.CountConnections() >= 1; }, 3000ms));

    const auto connect_table_before = EngineTestAccess::ConnectTableSize(host);

    /**
     * 域 1：普通线程（未启动 TLS 的调用线程）。
     */
    CheckGateProbe(RunAllCoEntries(connection, server, host, server_addresses[0]), "plain_thread");

    /**
     * 域 2：runtime 已启动、本线程显式开启 TLS 协程使用，但仍未持有协程上下文
     * （idle：LocalThread 允许用协程，GetLocalCoroutineId 仍为 0）。与域 1 的
     * 区别是可判别事实：TLS 开关为 true，gate 仍须按 coroutine_id 拒绝。
     */
    std::exception_ptr idle_thread_error;
    std::thread idle_thread([&] {
        try {
            bbt::coroutine::detail::LocalThread::GetTLSInst()->SetEnableUseCo(true);
            CHECK(bbt::coroutine::GetLocalCoroutineId() == 0);
            CheckGateProbe(
                RunAllCoEntries(connection, server, host, server_addresses[0]), "runtime_idle_thread_tls_enabled");
        } catch (...) {
            idle_thread_error = std::current_exception();
        }
    });
    idle_thread.join();
    if (idle_thread_error) {
        std::rethrow_exception(idle_thread_error);
    }

    /* 在真实 owner OnRead 内重试；该连接已交付到 handoff，拒绝不能取走它。 */
    std::future<GateProbe> owner_probe;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        handler->probe = std::packaged_task<GateProbe()>(
            [&] { return RunAllCoEntries(connection, server, host, server_addresses[0]); });
        owner_probe = handler->probe.get_future();
    }
    CHECK(::send(client.Fd(), "g", 1, MSG_NOSIGNAL) == 1);
    CHECK(owner_probe.wait_for(3s) == std::future_status::ready);
    CheckGateProbe(owner_probe.get(), "raw_owner_on_read");

    /**
     * 零副作用：数据未消费、无新活动写、handoff 队列未被弹走、零新建连。
     */
    CHECK(connection->ReadableBytes() == ring_before);
    CHECK(!connection->AsyncWrite("remaining-slot"));
    CHECK(connection->AsyncWrite("over-limit") == std::errc::no_buffer_space);
    CHECK(ConnectionTestAccess::Inspect(connection).access_generation == queue_before);
    CHECK(EngineTestAccess::ConnectTableSize(host) == connect_table_before);
    CHECK(host.CountConnections() == 0);

    /**
     * 队列里的连接仍在
     */
    CHECK(server.CountConnections() >= 1);

    /**
     * 已就绪 handoff 仍可被合法域（协程）取走：证明拒绝路径零出队。
     */
    std::atomic<int> accepted{-1};
    auto task = Task([&] {
        auto res = server.CoAccept(Until(3000ms));
        if (!res.error && res.connection.Valid()) {
            accepted.store(1);
            (void)res.connection.Close();
        }
    });
    Get(task);
    CHECK(accepted.load() == 1);

    /**
     * 受管协程正向对照：同样四个入口在合法域成功（CoDial 到 server 地址）。
     */
    std::atomic<int> positive{-1};
    auto positive_task = Task([&] {
        auto pos = ConnectionTestAccess::Make(8, 4096, 1024, 4, nullptr);
        ReceiveBytes(pos, "in-domain");
        TcpConnectionHandle co_pos{pos};
        std::string out;
        auto [read_data, read_error] = co_pos.CoRead(Until(2000ms));
        if (!read_error) {
            read_data.AppendTo(out);
        }
        if (out != "in-domain") {
            return;
        }

        /**
         * 已接纳后无 owner 推进：超时返回零字节并撤销未发部分。
         */
        const auto report = co_pos.CoWrite("x", Until(300ms));
        const auto write_error = std::get<1>(report);
        const auto sent = std::get<0>(report);
        if (write_error != std::errc::timed_out || sent != 0) {
            return;
        }
        auto res = host.CoDial(server_addresses[0], Until(3000ms));
        if (res.error || !res.connection.Valid()) {
            return;
        }
        (void)res.connection.Close();
        positive.store(1);
    });
    Get(positive_task);
    CHECK(positive.load() == 1);

    (void)client.Close();
    server_runner.CloseAndJoin();
    host_runner.CloseAndJoin();
    std::cout << "co_context_gate positive_control=ok queue_preserved=ok\n";
}

/**
 * options_contract（编译期删除项在 net.freeze_public_surface 负向 TU）
 */
static void OptionsContract()
{

    /**
     * 默认：loop=1（不做 CPU 推导）、总量界 1MiB、pending 1024、keepalive 关闭。
     */
    NormalizedOptions defaults;
    CHECK(!NormalizeOptions(Options{}, defaults));
    CHECK(defaults.num_event_loop == 1);
    CHECK(defaults.max_inbound_bytes == 1024 * 1024);
    CHECK(defaults.max_outbound_bytes == 1024 * 1024);
    CHECK(defaults.max_pending_events == 1024);
    CHECK(defaults.tcp_keep_alive == std::chrono::seconds{0});
    CHECK(defaults.tcp_keep_interval == std::chrono::seconds{0});
    CHECK(defaults.tcp_keep_count == 0);
    CHECK(defaults.socket_recv_buffer == 0);
    CHECK(defaults.socket_send_buffer == 0);
    CHECK(defaults.tcp_no_delay);
    CHECK(!defaults.reuse_addr);
    CHECK(!defaults.reuse_port);

    /**
     * 显式 loop 与负值（失败不改 out）。
     */
    {
        Options options;
        options.num_event_loop = 3;
        NormalizedOptions out;
        CHECK(!NormalizeOptions(options, out));
        CHECK(out.num_event_loop == 3);
    }
    {
        Options options;
        options.num_event_loop = -1;
        NormalizedOptions out;
        out.num_event_loop = 777;
        out.max_pending_events = 4321;
        CHECK(NormalizeOptions(options, out) == std::make_error_code(std::errc::invalid_argument));
        CHECK(out.num_event_loop == 777);
        CHECK(out.max_pending_events == 4321);
    }

/**
 * num_event_loop 的可表示范围：只断言本平台真能表达的结论，不机械复制
 * "32 位也拒绝"。64 位下 int64 正值都能用 size_t 表示，归一化不设固定上界。
 */
#if SIZE_MAX < UINT64_MAX

    /**
     * 32 位目标：int64 正值不能全部用 size_t 表示，server 还要额外 +1 main 槽，
     * 所以归一化必须拒绝，且失败路径不改 out。
     */
    {
        const std::int64_t unusable[] = {
            static_cast<std::int64_t>(std::numeric_limits<std::size_t>::max()),
            std::int64_t{1} << 62,
            std::numeric_limits<std::int64_t>::max()};
        for (const auto loops_value : unusable) {
            Options options;
            options.num_event_loop = loops_value;
            NormalizedOptions out;
            out.num_event_loop = 777;
            out.max_pending_events = 4321;
            CHECK(NormalizeOptions(options, out) == std::make_error_code(std::errc::result_out_of_range));
            CHECK(out.num_event_loop == 777);
            CHECK(out.max_pending_events == 4321);
        }
    }
#else

    /**
     * 64 位目标：归一化接受，worker 槽不足属运行期资源事实，由 Engine::Run 拒绝。
     */
    {
        Options options;
        options.num_event_loop = std::numeric_limits<std::int64_t>::max();
        NormalizedOptions out;
        CHECK(!NormalizeOptions(options, out));
        CHECK(out.num_event_loop == static_cast<std::size_t>(std::numeric_limits<std::int64_t>::max()));
    }
#endif

    /**
     * 资源界 0 / 1 / 4096 / 超范围：小值必须可用（旧 cap 交叉校验已删除）。
     */
    const auto bounds = [](std::int64_t inbound, std::int64_t outbound, std::int64_t events) {
        Options options;
        options.max_inbound_bytes = inbound;
        options.max_outbound_bytes = outbound;
        options.max_pending_events = events;
        NormalizedOptions out;
        return std::make_pair(NormalizeOptions(options, out), out);
    };
    CHECK(bounds(0, 1024, 1024).first == std::make_error_code(std::errc::invalid_argument));
    CHECK(bounds(1, 1, 1).first == std::error_code{});
    CHECK(bounds(1, 1, 1).second.max_inbound_bytes == 1);
    CHECK(bounds(1, 1, 1).second.max_outbound_bytes == 1);
    CHECK(bounds(1, 1, 1).second.max_pending_events == 1);
    CHECK(bounds(4096, 4096, 1).second.max_inbound_bytes == 4096);
    CHECK(bounds(-1, 1024, 1024).first == std::make_error_code(std::errc::invalid_argument));
    {
        Options options;
        options.max_pending_events = std::numeric_limits<std::int64_t>::max();
        NormalizedOptions out;

        /**
         * 64 位平台上 int64 max 恰好落在 size_t 范围内：合法且不截断。
         */
        const auto error = NormalizeOptions(options, out);
        CHECK(!error);
        CHECK(out.max_pending_events == static_cast<std::size_t>(std::numeric_limits<std::int64_t>::max()));
    }

    /**
     * keepalive：默认 interval=idle/5、count=5、最小 1s；非法值逐项拒绝。
     */
    {
        Options options;
        options.tcp_keep_alive = std::chrono::seconds{11};
        NormalizedOptions out;
        CHECK(!NormalizeOptions(options, out));
        CHECK(out.tcp_keep_interval == std::chrono::seconds{2});
        CHECK(out.tcp_keep_count == 5);
    }
    {
        Options options;
        options.tcp_keep_alive = std::chrono::seconds{1};
        NormalizedOptions out;
        CHECK(!NormalizeOptions(options, out));
        CHECK(out.tcp_keep_interval == std::chrono::seconds{1});
    }
    {
        Options options;
        options.tcp_keep_interval = std::chrono::seconds{-1};
        NormalizedOptions out;
        CHECK(NormalizeOptions(options, out) == std::make_error_code(std::errc::invalid_argument));
    }
    {
        Options options;
        options.tcp_keep_count = std::int64_t{std::numeric_limits<std::int32_t>::max()} + 1;
        NormalizedOptions out;
        CHECK(NormalizeOptions(options, out) == std::make_error_code(std::errc::result_out_of_range));
    }
    {
        Options options;
        options.socket_send_buffer = -1;
        NormalizedOptions out;
        CHECK(NormalizeOptions(options, out) == std::make_error_code(std::errc::result_out_of_range));
    }
    {

        /**
         * 合法枚举原样保留；非法枚举拒绝（不再有 LogLevel 这类占位字段）。
         */
        Options options;
        options.lb = static_cast<LoadBalancing>(42);
        NormalizedOptions out;
        CHECK(NormalizeOptions(options, out) == std::make_error_code(std::errc::invalid_argument));
    }

    /**
     * 极端 num_event_loop 经真实 Engine::Run：必须返回错误而不是抛异常，且 phase
     * 落在 Stopped（旧行为抛 std::length_error 并停在 Starting，Engine 永久作废）。
     * 客户端（无 main 槽）与服务端（合法 handler + handoff，多一个 main 槽）各跑一遍。
     */
    StartRuntime(2);
    const auto extreme_config = [](bool as_server, std::int64_t loops) {
        EngineConfig config;
        config.runtime_progress = RuntimeProgress::Independent;
        config.options.num_event_loop = loops;
        if (as_server) {
            config.listen_addresses = {Loopback(0)};
        }
        return config;
    };
    const auto loop_space_exhausted = std::make_error_code(std::errc::no_buffer_space);
    const std::int64_t extreme_loops[] = {std::int64_t{1} << 62, std::numeric_limits<std::int64_t>::max()};
    for (const auto loops_value : extreme_loops) {
        {
            Engine client{std::shared_ptr<RawHandler>()};
            EngineTestAccess::ClearConnectInjection(client);
            std::error_code error;
            bool threw = false;
            try {
                error = client.Run(extreme_config(false, loops_value));
            } catch (...) {
                threw = true;
            }
            CHECK(!threw);
            CHECK(error == loop_space_exhausted);
            CHECK(client.Phase() == EnginePhase::Stopped);
        }
        {
            auto handler = std::make_shared<NullHandler>();
            Engine server(handler);
            EngineTestAccess::ClearConnectInjection(server);
            CHECK(!server.EnableAcceptHandoff(4));
            std::error_code error;
            bool threw = false;
            try {
                error = server.Run(extreme_config(true, loops_value));
            } catch (...) {
                threw = true;
            }
            CHECK(!threw);
            CHECK(error == loop_space_exhausted);
            CHECK(server.Phase() == EnginePhase::Stopped);
        }
    }

    /**
     * 正对照：同一 runtime 上普通客户端仍能启动 —— 极端值失败没有留下 driver 占用
     * （拒绝发生在 reserve/登记之前，走既有 fail 回滚）。
     */
    {
        Engine normal{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(normal);
        EngineRunner normal_runner(normal, ClientConfig());
        CHECK(WaitUntil([&] { return normal.Phase() == EnginePhase::Running; }, 3000ms));
    }

    std::cout << "options_contract defaults/bounds/keepalive/extreme_loop=ok\n";
}

/**
 * write_output_reuse
 */
static void WriteOutputReuse()
{
    StartRuntime(3);

    struct Recorder : RawHandler {
        std::promise<std::shared_ptr<Connection>> accepted;
        std::vector<WriteResult> writes;
        std::error_code close_reason;
        bool closed_before_release{false};

        void OnAccept(std::shared_ptr<Connection> raw) override { accepted.set_value(std::move(raw)); }

        void OnWrite(std::shared_ptr<Connection>, WriteResult result) override { writes.push_back(result); }

        void OnClose(std::shared_ptr<Connection> raw, std::error_code reason) override
        {
            close_reason = reason;
            closed_before_release = raw->Closed() && !raw->Released();
        }
    };

    auto handler = std::make_shared<Recorder>();
    auto accepted = handler->accepted.get_future();
    Engine engine(handler);
    auto config = ServerConfig(Loopback(0));
    config.options.socket_send_buffer = 4096;
    EngineRunner runner(engine, config);
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    auto peer = ConnectClient(addresses.at(0));
    CHECK(accepted.wait_for(3s) == std::future_status::ready);
    auto raw = accepted.get();
    TcpConnectionHandle live{raw};
    auto limited = ConnectionTestAccess::Make(1, 4096, 256, 4, nullptr);
    auto basic = Task([&] {
        auto output = live.CoWrite("hello", Until(2000ms));
        CHECK(std::get<0>(output) == 5 && !std::get<1>(output));
        output = TcpConnectionHandle{nullptr}.CoWrite("x", Until(50ms));
        CHECK(std::get<0>(output) == 0 && std::get<1>(output) == make_error_code(NetErrc::Closed));
        output = TcpConnectionHandle{limited}.CoWrite(std::string(257, 'x'), Until(50ms));
        CHECK(std::get<0>(output) == 0 && std::get<1>(output) == std::errc::no_buffer_space);
        CHECK(!limited->Close());
        output = TcpConnectionHandle{limited}.CoWrite("y", Until(50ms));
        CHECK(std::get<0>(output) == 0 && std::get<1>(output) == make_error_code(NetErrc::Closed));
    });
    Get(basic);

    /* Without an owner the accepted write times out before its first byte; its entire capacity is reusable. */
    auto idle = ConnectionTestAccess::Make(2, 4096, 8, 4, nullptr);
    auto no_progress = Task([&] {
        const auto [sent, error] = TcpConnectionHandle{idle}.CoWrite("12345678", Until(30ms));
        CHECK(!sent && error == std::errc::timed_out);
        CHECK(!idle->AsyncWrite("abcdefgh"));
    });
    Get(no_progress);

    constexpr std::size_t outbound_limit = 64 * 1024 + 1;
    auto alloc = ConnectionTestAccess::Make(3, 4096, outbound_limit, 1, nullptr);

    /**
     * Move an already-owned payload: admission must grow the 64 KiB queue before it can register a wait.
     */
    auto allocation = Task([&] {
        std::string payload(outbound_limit, 'z');
        const auto deadline = Until(500ms);
        g_fail_alloc = true;
        const auto [sent, error] = TcpConnectionHandle{alloc}.CoWrite(std::move(payload), deadline);
        g_fail_alloc = false;
        CHECK(!sent && error == std::errc::not_enough_memory);
        CHECK(!alloc->AsyncWrite(std::string(outbound_limit, 'a')));
        const auto front = ConnectionTestAccess::FrontWriteProgress(*alloc);
        CHECK(front && front->first == 1 && front->second == 0);
    });
    Get(allocation);

    /* Fill the actual connection's capacity-wait lane, not a stand-alone WaitSet. */
    auto hooks = std::make_shared<TestHooks>();
    auto full = ConnectionTestAccess::Make(4, 4096, 4, 4, hooks);
    CHECK(!full->AsyncWrite("warm"));
    std::atomic<std::size_t> registered{0};
    hooks->Arm(HookPoint::AfterWriteRegistered, [&] { ++registered; }, false);
    std::vector<std::future<void>> waiting;
    for (std::size_t i = 0; i < WaitSet::kMaxWaiters; ++i) {
        waiting.push_back(Task([full] {
            const auto [sent, error] = TcpConnectionHandle{full}.CoWrite("w", Until(5000ms));
            CHECK(!sent && error == make_error_code(NetErrc::Closed));
        }));
    }
    CHECK(WaitUntil([&] { return registered == WaitSet::kMaxWaiters; }, 3000ms));
    auto overflow = Task([&] {
        const auto [sent, error] = TcpConnectionHandle{full}.CoWrite("yy", Until(500ms));
        CHECK(!sent && error == std::errc::no_buffer_space);
    });
    Get(overflow);
    CHECK(!full->Close());
    for (auto& waiter : waiting)
        Get(waiter);
    std::uint64_t last_op = 0;
    CHECK(full->LastWriteError(&last_op) == std::errc::operation_canceled && last_op == 1);

    /**
     * The peer doesn't drain until timeout. A following marker proves the revoked suffix never reached the wire.
     */
    const std::string payload(1024 * 1024, 'p');
    std::size_t prefix = 0;
    auto partial = Task([&] {
        const auto [sent, error] = live.CoWrite(payload, Until(400ms));
        CHECK(error == std::errc::timed_out && sent > 0 && sent < payload.size());
        prefix = sent;
    });
    Get(partial);
    CHECK(!raw->AsyncWrite("!"));
    std::string wire;
    CHECK(WaitUntil(
        [&] {
            char chunk[8192];
            const auto n = ::recv(peer.Fd(), chunk, sizeof(chunk), MSG_DONTWAIT);
            if (n > 0)
                wire.append(chunk, static_cast<std::size_t>(n));
            return wire.size() >= 5 + prefix + 1;
        },
        3000ms));
    CHECK(wire == "hello" + payload.substr(0, prefix) + "!");

    /* After recv observes the peer's reset, the next real send fails with EPIPE and zero bytes. */
    linger reset{1, 0};
    CHECK(::setsockopt(peer.Fd(), SOL_SOCKET, SO_LINGER, &reset, sizeof(reset)) == 0);
    CHECK(!peer.Close());
    CHECK(WaitUntil([&] { return raw->ReadError() == std::errc::connection_reset; }, 3000ms));
    auto failed = Task([&] {
        const auto [sent, error] = live.CoWrite("boom", Until(2000ms));
        CHECK(!sent && error == std::errc::broken_pipe);
    });
    Get(failed);
    CHECK(!raw->Released());
    const auto first = std::make_error_code(std::errc::operation_canceled);
    CHECK(!raw->Close({}, first));
    CHECK(!raw->Close({}, std::make_error_code(std::errc::permission_denied)));
    CHECK(WaitUntil([&] { return raw->Released(); }, 3000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error && handler->closed_before_release && handler->close_reason == first);
    CHECK(raw->Closed() && raw->CloseReason() == first);
    CHECK(handler->writes.size() == 4);
    const auto& w = handler->writes;
    CHECK(w[0].operation != 0 && w[0].sent == 5 && !w[0].error);
    CHECK(w[1].sent == prefix && w[1].error == std::errc::timed_out);
    CHECK(w[2].sent == 1 && !w[2].error);
    CHECK(w[3].sent == 0 && w[3].error == std::errc::broken_pipe);
    std::set<std::uint64_t> operations;
    for (const auto& write : w)
        CHECK(write.operation && operations.insert(write.operation).second);
    CHECK(raw->LastWriteError(&last_op) == w[3].error && last_op == w[3].operation);

    std::cout << "write_output_reuse invalid/oversize/closed/wait_fail/done_error=ok\n";
}

/**
 * output_preservation
 */
static void OutputPreservation()
{
    StartRuntime(2);

    /**
     * 1) CoRead 超时不消费、不改非空 out。
     */
    {
        auto connection = ConnectionTestAccess::Make(1, 4096, 1024, 4, nullptr);
        Buffer out;
        CHECK(out.WriteBytes("keep"));
        auto task =
            Task([&] { CHECK(TcpConnectionHandle{connection}.CoRead(out, Until(30ms)) == std::errc::timed_out); });
        Get(task);
        CHECK(out.CopyTo() == "keep" && connection->ReadableBytes() == 0);
    }

    /**
     * 2) Read 的快照或输出 Buffer 分配失败：out 与 ring 双不变（强保证）。
     */
    {
        auto connection = ConnectionTestAccess::Make(2, 4096, 1024, 4, nullptr);
        const std::string payload(4096, 'p');
        ReceiveBytes(connection, payload);
        Buffer out;
        CHECK(out.WriteBytes("existing"));
        auto task = Task([&] {
            g_fail_alloc = true;
            const auto error = TcpConnectionHandle{connection}.CoRead(out, Until(500ms));
            g_fail_alloc = false;
            CHECK(error == std::errc::not_enough_memory);
            CHECK(out.CopyTo() == "existing" && connection->ReadableBytes() == payload.size());
            CHECK(!TcpConnectionHandle{connection}.CoRead(out, Until(500ms)));
        });
        Get(task);
        CHECK(connection->ReadableBytes() == 0);
        connection.reset();
        CHECK(out.CopyTo() == "existing" + payload);
    }

    /**
     * 3) CoAccept 失败不覆盖调用者已有 Connection（未启用 handoff → 立即拒绝）。
     */
    {
        auto stack_handler = std::make_shared<NullHandler>();
        Engine engine(stack_handler);
        EngineTestAccess::ClearConnectInjection(engine);
        EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));

        auto original = ConnectionTestAccess::Make(9, 1024, 1024, 4, nullptr);
        ReceiveBytes(original, "original");
        std::atomic<int> result{-1};
        auto task = Task([&] {
            auto res = engine.CoAccept(Until(100ms));
            std::string tail;
            if (res.error == std::make_error_code(std::errc::operation_not_permitted) && !res.connection.Valid()
                && original && original->TryRead(tail).status == ReadStatus::Ok && tail == "original") {
                result.store(0);
            }
        });
        Get(task);
        CHECK(result.load() == 0);
        runner.CloseAndJoin();
    }

    /**
     * 4) CoDial 失败（无监听对端）不覆盖调用者已有 Connection 且连接仍可用。
     */
    {
        Engine host{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(host);
        EngineRunner runner(host, ClientConfig());
        CHECK(WaitUntil([&] { return host.Phase() == EnginePhase::Running; }, 3000ms));
        Address dead;
        auto dead_listener = MakeListener(dead);

        /**
         * 已关闭的监听地址：连接必然失败
         */
        CHECK(!dead_listener.Close());

        auto original = ConnectionTestAccess::Make(10, 1024, 1024, 4, nullptr);
        ReceiveBytes(original, "kept");
        std::atomic<int> result{-1};
        auto task = Task([&] {
            auto res = host.CoDial(dead, Until(500ms));
            std::string tail;
            if (res.error && !res.connection.Valid() && original && original->TryRead(tail).status == ReadStatus::Ok
                && tail == "kept") {
                result.store(0);
            }
        });
        Get(task);
        CHECK(result.load() == 0);
        runner.CloseAndJoin();
        CHECK(EngineTestAccess::ConnectTableSize(host) == 0);
    }
    std::cout << "output_preservation read/accept/dial=ok\n";
}

/**
 * connect_delivery
 */
static void ConnectDelivery()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);

    struct Recorder : RawHandler {
        std::atomic<int> calls{0};
        std::atomic<int> success{0};
        std::atomic<int> failures{0};
        std::atomic<int> last_error_value{0};
        std::atomic<std::uint64_t> last_operation{0};
        std::atomic<bool> callback_before_return{false};
        std::atomic<bool> submit_returned{false};
        std::mutex mutex;
        std::set<std::uint64_t> operations;

        void OnConnect(std::shared_ptr<Connection> connection, std::error_code error, std::uint64_t operation) override
        {
            if (!submit_returned.load()) {
                callback_before_return.store(true);
            }
            {
                std::lock_guard<std::mutex> lock(mutex);
                operations.insert(operation);
            }
            last_operation.store(operation);
            if (error) {
                failures.fetch_add(1);
                last_error_value.store(error.value());
                calls.fetch_add(1);
                return;
            }
            if (connection) {
                success.fetch_add(1);
                (void)connection->Close();
            }
            calls.fetch_add(1);
        }
    };

    /**
     * 1) raw 成功：非零 id、回调恰一次、operation == out_id。
     */
    {
        auto handler = std::make_shared<Recorder>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        std::uint64_t id = 0;
        CHECK(!client.AsyncConnect(address, id));
        CHECK(id != 0);
        handler->submit_returned.store(true);
        CHECK(WaitUntil([&] { return handler->calls.load() == 1; }, 3000ms));

        /**
         * 以回调自带 operation 关联
         */
        CHECK(handler->last_operation.load() == id);
        CHECK(handler->success.load() == 1);
        CHECK(handler->operations.size() == 1);
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(client) == 0; }, 2000ms));
        runner.CloseAndJoin();
        CHECK(!runner.error);
        std::cout << "connect_delivery raw id=" << id
                  << " callback_before_return=" << (handler->callback_before_return.load() ? 1 : 0) << '\n';
    }

    /**
     * 1b) 早到交付交错（确定性）：提交已成功 TryPost 但尚未写 out_id 时，用内部
     * 屏障在提交线程内等 owner 完成 OnConnect 回调；返回后断言回调恰一次、
     * 回调 operation == 最终 out_id、且确实发生在返回之前（不再靠竞速观察）。
     */
    {
        auto handler = std::make_shared<Recorder>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        std::atomic<bool> callback_inside_barrier{false};
        std::atomic<bool> barrier_entered{false};
        EngineTestAccess::SetConnectSubmitBarrierOnce(client, [&] {
            barrier_entered.store(true);

            /**
             * 屏障在 TryPost 之后、写 out_id 之前：owner 可自由推进并回调。
             */
            const bool fired = WaitUntil([&] { return handler->calls.load() >= 1; }, 3000ms);
            callback_inside_barrier.store(fired);
        });
        const std::uint64_t sentinel = 0x5a5a;
        std::uint64_t id = sentinel;
        CHECK(!client.AsyncConnect(address, id));

        /**
         * 屏障真的被调用（否则本用例无判别力）
         */
        CHECK(barrier_entered.load());

        /**
         * 回调确实先于提交返回
         */
        CHECK(callback_inside_barrier.load());
        CHECK(handler->callback_before_return.load());

        /**
         * 返回时 out_id 已写入
         */
        CHECK(id != 0);
        CHECK(id != sentinel);
        CHECK(WaitUntil([&] { return handler->calls.load() == 1; }, 3000ms));

        /**
         * 恰一次（屏障内没有重复派发）
         */
        CHECK(handler->calls.load() == 1);

        /**
         * operation == 最终 out_id
         */
        CHECK(handler->last_operation.load() == id);
        CHECK(handler->success.load() == 1);
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->operations.size() == 1);
        CHECK(*handler->operations.begin() == id);
        std::cout << "connect_delivery early_delivery barrier_entered=1 callback_before_return=1"
                  << " calls=1 operation_matches_out_id=1" << std::endl;
    }
    {

        /**
         * 同一屏障的负对照：不武装时回调不在返回前（保证 1b 的"先于返回"不是
         * 由本用例环境天然成立而无法判别）。
         */
        auto handler = std::make_shared<Recorder>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));

        /**
         * 300ms 只为让"回调晚于返回"稳定成立（负对照比对的是先后关系，不是耗时上限）。
         */
        EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(300));
        std::uint64_t id = 0;
        CHECK(!client.AsyncConnect(address, id));
        CHECK(id != 0);
        handler->submit_returned.store(true);

        /**
         * 负对照：未武装时不会早到
         */
        CHECK(!handler->callback_before_return.load());
        CHECK(WaitUntil([&] { return handler->calls.load() == 1; }, 3000ms));
        CHECK(handler->last_operation.load() == id);
    }

    /**
     * 1c) raw 投递失败（零接纳）：与真实 post 失败同一段回滚——out_id 不变、
     * 零表项、零回调；下一次提交走真实路径并正常交付。
     */
    {
        auto handler = std::make_shared<Recorder>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        EngineTestAccess::SetConnectPostFailureOnce(client);
        const std::uint64_t sentinel = 0x2b2b;
        std::uint64_t id = sentinel;
        CHECK(client.AsyncConnect(address, id) == std::make_error_code(std::errc::operation_canceled));

        /**
         * 拒绝不改 out_id
         */
        CHECK(id == sentinel);
        CHECK(EngineTestAccess::ConnectTableSize(client) == 0);

        /**
         * 零回调
         */
        CHECK(handler->calls.load() == 0);
        CHECK(client.CountConnections() == 0);
        EngineTestAccess::ClearConnectInjection(client);
        std::uint64_t recovered = 0;
        CHECK(!client.AsyncConnect(address, recovered));

        /**
         * 名额/op 槽未被消耗
         */
        CHECK(recovered != 0);
        CHECK(WaitUntil([&] { return handler->calls.load() == 1; }, 3000ms));
        CHECK(handler->last_operation.load() == recovered);
        CHECK(handler->success.load() == 1);
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * 1d) raw 在 Idle（从未 Run）阶段提交：明确拒绝、out_id 不变、零回调；
     * 正对照：同一 Engine 正常 Run 后提交成功交付。
     */
    {
        auto handler = std::make_shared<Recorder>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        CHECK(client.Phase() == EnginePhase::Idle);
        const std::uint64_t sentinel = 0x3c3c;
        std::uint64_t id = sentinel;
        CHECK(client.AsyncConnect(address, id) == std::make_error_code(std::errc::operation_canceled));
        CHECK(id == sentinel);
        CHECK(EngineTestAccess::ConnectTableSize(client) == 0);
        CHECK(handler->calls.load() == 0);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        std::uint64_t recovered = 0;
        CHECK(!client.AsyncConnect(address, recovered));
        CHECK(recovered != 0);
        CHECK(WaitUntil([&] { return handler->calls.load() == 1; }, 3000ms));
        CHECK(handler->last_operation.load() == recovered);
        CHECK(handler->success.load() == 1);
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->operations.size() == 1);
    }

    /**
     * 1e) raw 真实建连失败（对端监听已关闭）：恰一次失败回调，operation 与
     * out_id 相等，无连接进入 Engine，表项回收。
     */
    {
        auto handler = std::make_shared<Recorder>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        Address dead;
        auto dead_listener = MakeListener(dead);
        CHECK(!dead_listener.Close());
        std::uint64_t id = 0;
        CHECK(!client.AsyncConnect(dead, id));
        CHECK(id != 0);
        handler->submit_returned.store(true);
        CHECK(WaitUntil([&] { return handler->calls.load() >= 1; }, 3000ms));

        /**
         * owner 先派发回调、再 ResolveConnect 擦表项：等表项回收即可确定回调动
         * 作已完成，无需"睡一段再看"这种不受控等待。
         */
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 3000ms));

        /**
         * 恰一次（无重复派发）
         */
        CHECK(handler->calls.load() == 1);
        CHECK(handler->failures.load() == 1);
        CHECK(handler->success.load() == 0);
        CHECK(handler->last_operation.load() == id);
        CHECK(handler->last_error_value.load() != 0);
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 3000ms));
        CHECK(WaitUntil([&] { return client.CountConnections() == 0; }, 3000ms));
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * 2) 无 handler：零提交拒绝，out_id 原值，无本次回调（无回调通道）。
     */
    {
        auto handler = std::make_shared<Recorder>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        const std::uint64_t sentinel = 0x1234;
        std::uint64_t id = sentinel;

        /**
         * 有 handler 时是合法 raw 提交；此处换到无 handler 的 Engine 验证拒绝。
         */
        Engine co_only{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(co_only);
        EngineRunner co_runner(co_only, ClientConfig());
        CHECK(WaitUntil([&] { return co_only.Phase() == EnginePhase::Running; }, 3000ms));
        CHECK(co_only.AsyncConnect(address, id) == std::make_error_code(std::errc::operation_not_supported));
        CHECK(id == sentinel);
        CHECK(EngineTestAccess::ConnectTableSize(co_only) == 0);
        CHECK(handler->calls.load() == 0);

        /**
         * 零提交是同步结论：直接断言，不用 sleep 当观察窗口。
         */
        CHECK(co_only.CountConnections() == 0);
        CHECK(EngineTestAccess::ConnectTableSize(co_only) == 0);
        runner.CloseAndJoin();
        co_runner.CloseAndJoin();
    }

    /**
     * 3) 已封口 Engine：拒绝、out_id 不变、无回调。
     */
    {
        auto handler = std::make_shared<Recorder>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        (void)client.Close();
        CHECK(WaitUntil(
            [&] { return client.Phase() == EnginePhase::Closing || client.Phase() == EnginePhase::Stopped; }, 3000ms));
        const std::uint64_t sentinel = 0x77;
        std::uint64_t id = sentinel;
        CHECK(client.AsyncConnect(address, id) == std::make_error_code(std::errc::operation_canceled));
        CHECK(id == sentinel);
        CHECK(handler->calls.load() == 0);
        runner.CloseAndJoin();
    }

    /**
     * 4) 容量满：零接纳、out_id 不变、不产生该次回调。
     */
    {
        auto handler = std::make_shared<Recorder>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        EngineTestAccess::SetConnectLimit(client, 1);
        EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(300));
        std::uint64_t first = 0;
        CHECK(!client.AsyncConnect(address, first));
        CHECK(first != 0);
        const std::uint64_t sentinel = 0x99;
        std::uint64_t second = sentinel;
        CHECK(client.AsyncConnect(address, second) == std::make_error_code(std::errc::no_buffer_space));
        CHECK(second == sentinel);
        CHECK(WaitUntil([&] { return handler->calls.load() == 1; }, 3000ms));
        CHECK(handler->last_operation.load() == first);
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 2000ms));
        runner.CloseAndJoin();
    }

    /**
     * 5) CoDial 矩阵：无 handler 的 client-only 与 server 都支持；有 handler 拒绝。
     */
    {

        /**
         * client-only（无 listen）Engine。
         */
        Engine co_client{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(co_client);
        EngineRunner client_runner(co_client, ClientConfig());
        CHECK(WaitUntil([&] { return co_client.Phase() == EnginePhase::Running; }, 3000ms));
        std::atomic<int> client_result{-1};
        auto task = Task([&] {
            auto res = co_client.CoDial(address, Until(3000ms));
            if (!res.error && res.connection.Valid()) {
                client_result.store(0);
                (void)res.connection.Close();
            }
        });
        Get(task);
        CHECK(client_result.load() == 0);
        client_runner.CloseAndJoin();

        /**
         * server 布局（有 listener）+ handoff，无 handler：CoDial 也支持。
         */
        Engine co_server{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(co_server);
        CHECK(!co_server.EnableAcceptHandoff(4));
        EngineRunner server_runner(co_server, ServerConfig(Loopback(0), 1));
        CHECK(WaitUntil([&] { return co_server.Phase() == EnginePhase::Running; }, 3000ms));
        std::atomic<int> server_result{-1};
        auto server_task = Task([&] {
            auto res = co_server.CoDial(address, Until(3000ms));
            if (!res.error && res.connection.Valid()) {
                server_result.store(0);
                (void)res.connection.Close();
            }
        });
        Get(server_task);
        CHECK(server_result.load() == 0);
        server_runner.CloseAndJoin();

        /**
         * 有 handler 的 Engine：CoDial 在任何提交前拒绝。
         */
        auto raw_handler = std::make_shared<Recorder>();
        Engine raw_client(raw_handler);
        EngineTestAccess::ClearConnectInjection(raw_client);
        EngineRunner raw_runner(raw_client, ClientConfig());
        CHECK(WaitUntil([&] { return raw_client.Phase() == EnginePhase::Running; }, 3000ms));
        std::atomic<int> rejected{-1};
        auto reject_task = Task([&] {
            auto res = raw_client.CoDial(address, Until(1000ms));
            if (res.error == std::make_error_code(std::errc::operation_not_supported) && !res.connection.Valid()) {
                rejected.store(0);
            }
        });
        Get(reject_task);
        CHECK(rejected.load() == 0);

        /**
         * 零提交
         */
        CHECK(EngineTestAccess::ConnectTableSize(raw_client) == 0);
        CHECK(raw_handler->calls.load() == 0);
        raw_runner.CloseAndJoin();
    }

    Address peer;
    std::error_code ignored;
    while (listener.Accept(peer, ignored).Fd() >= 0) {
    }
    std::cout << "connect_delivery raw/nohandler/sealed/cap/codial_matrix=ok\n";
}

/**
 * connect_failure_cleanup
 */
static void ConnectFailureCleanup()
{
    StartRuntime(2);
    Address address;
    auto listener = MakeListener(address);

    /**
     * 1) 等待对象建立失败 → not_enough_memory；同 Engine 仍可正常建连，且失败
     * 退出路径不遗留 fd。
     */
    {
        Engine client{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(200));
        auto wait_for_cleanup = [&] {
            CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 3000ms));
            CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(client) == 0; }, 3000ms));
        };

        /**
         * ClientConfig 只启动一个 reactor。先走完拨号和延迟交付，避免失败轮的
         * 取消时机决定 Asio 惰性 fd 是否已创建；物理回收后才采样。
         */
        auto warmup_task = Task([&] {
            auto res = client.CoDial(address, Until(3000ms));
            CHECK(!res.error && res.connection.Valid());
            auto options = bbt::infra::CloseOptions::Immediate();
            options.wait_release = true;
            options.deadline = Until(3000ms).deadline;
            CHECK(!res.connection.Close(options));
            CHECK(res.connection.IsReleased());
        });
        Get(warmup_task);
        wait_for_cleanup();
        {

            /* 取走预热连接占用的 backlog；对端 fd 也必须在采样前关闭。 */
            Address peer;
            std::error_code error;
            auto accepted = listener.Accept(peer, error);
            CHECK(!error && accepted.Fd() >= 0);
            CHECK(!accepted.Close());
        }
        const auto fds_baseline = CountFds();

        auto fail_cycle = [&] {
            EngineTestAccess::FailNextConnectWaiterCreateOnce(client);
            std::atomic<int> value{-2};
            auto task = Task([&] { value.store(client.CoDial(address, Until(1000ms)).error.value()); });
            Get(task);
            CHECK(value.load() == std::make_error_code(std::errc::not_enough_memory).value());

            /**
             * 未交付路径必须归还 claim/连接责任：表项回收、连接回收。
             */
            wait_for_cleanup();
            CHECK(WaitUntil([&] { return CountFds() <= fds_baseline; }, 3000ms));
        };

        fail_cycle();
        fail_cycle();
        std::atomic<int> recovered{-2};
        auto recovered_task = Task([&] {
            auto res = client.CoDial(address, Until(3000ms));
            if (!res.error && res.connection.Valid()) {
                recovered.store(0);
                (void)res.connection.Close();
            }
        });
        Get(recovered_task);
        CHECK(recovered.load() == 0);
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * 2) 等待登记满额（hub 256）→ no_buffer_space；owner 稍后交付必须被回收。
     */
    {
        Engine client{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(2000));
        std::uint64_t id = 0;
        CHECK(!CoAccess::SubmitConnect(client, address, id));
        std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>> keep;
        CHECK(EngineTestAccess::FillConnectHub(client, id, keep) == WaitSet::kMaxWaiters);
        std::atomic<int> full{-2};
        auto task = Task([&] {
            std::shared_ptr<Connection> out;
            full.store(CoAccess::WaitConnect(client, id, out, Until(2000ms)).value());
            if (out) {
                (void)out->Close();
            }
        });
        Get(task);
        CHECK(full.load() == std::make_error_code(std::errc::no_buffer_space).value());
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 4000ms));
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(client) == 0; }, 4000ms));
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * 3) 超时：迟到交付被回收，fd 不增长，第二轮正常。
     */
    {
        Engine client{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        EngineTestAccess::SetConnectDeliveryDelay(client, std::chrono::milliseconds(200));
        std::atomic<int> timed_out{-2};
        auto timeout_task = Task([&] { timed_out.store(client.CoDial(address, Until(30ms)).error.value()); });
        Get(timeout_task);
        CHECK(timed_out.load() == std::make_error_code(std::errc::timed_out).value());
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 3000ms));
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectionCount(client) == 0; }, 3000ms));
        const auto fds_after = CountFds();
        std::atomic<int> recovered{-2};
        auto recovered_task = Task([&] {
            auto res = client.CoDial(address, Until(3000ms));
            if (!res.error && res.connection.Valid()) {
                recovered.store(0);
                (void)res.connection.Close();
            }
        });
        Get(recovered_task);
        CHECK(recovered.load() == 0);
        CHECK(WaitUntil([&] { return CountFds() <= fds_after; }, 3000ms));
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * 4) 取消投递失败（单次）：责任持久化到控制循环，pending 早于 5s 撤销。
     */
    {
        Engine client{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        EngineTestAccess::SetConnectStartDelay(client, std::chrono::milliseconds(5000));
        EngineTestAccess::SetCancelPostFailureOnce(client);
        std::atomic<int> result{-2};
        auto task = Task([&] { result.store(client.CoDial(address, Until(30ms)).error.value()); });
        Get(task);
        CHECK(result.load() == std::make_error_code(std::errc::timed_out).value());
        CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 3000ms));
        CHECK(EngineTestAccess::PendingConnectCount(client) == 0);
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * 5) 已有 raw 已交付连接不受 Co 失败影响：失败后该连接仍可收发/可读。
     */
    {
        struct RawDelivery : RawHandler {
            std::atomic<int> connects{0};
            std::atomic<int> closes{0};
            std::mutex mutex;
            std::shared_ptr<Connection> stored;

            void OnConnect(std::shared_ptr<Connection> connection, std::error_code error, std::uint64_t) override
            {
                if (error || !connection) {
                    return;
                }
                std::lock_guard<std::mutex> lock(mutex);
                stored = std::move(connection);
                connects.fetch_add(1);
            }

            void OnClose(std::shared_ptr<Connection>, std::error_code) override { closes.fetch_add(1); }
        };

        auto handler = std::make_shared<RawDelivery>();
        Engine client(handler);
        EngineTestAccess::ClearConnectInjection(client);
        EngineRunner runner(client, ClientConfig());
        CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));
        std::uint64_t id = 0;
        CHECK(!client.AsyncConnect(address, id));
        CHECK(WaitUntil([&] { return handler->connects.load() == 1; }, 3000ms));
        std::shared_ptr<Connection> delivered;
        {
            std::lock_guard<std::mutex> lock(handler->mutex);
            delivered = handler->stored;
        }
        CHECK(delivered && !delivered->Closed());

        /**
         * Co 侧同 Engine 一律拒绝（raw 唯一交付），且不影响已交付连接。
         */
        std::atomic<int> rejected{-1};
        auto task = Task([&] {
            auto res = client.CoDial(address, Until(1000ms));
            if (res.error == std::make_error_code(std::errc::operation_not_supported)) {
                rejected.store(0);
            }
        });
        Get(task);
        CHECK(rejected.load() == 0);
        CHECK(!delivered->AsyncWrite("alive"));
        CHECK(delivered->WriteAcceptance() != AcceptanceState::Closed);
        CHECK(handler->closes.load() == 0);
        (void)delivered->Close();
        CHECK(WaitUntil([&] { return handler->closes.load() == 1; }, 3000ms));
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * 6) 等待返回非 Completed 的三个真实退出路径（InvalidContext / RuntimeUnavailable
     * / AlreadyWaiting）：在等待返回边界注入状态，op 仍 pending，走产品既有
     * abandon(true) 归还 claim + 取消投递 + owner 回收；断言实际 CoDial/领取
     * 返回 errc、out 不变、无 raw 误关、表项/名额/fd/连接回热基线，之后正常
     * CoDial 可用。每条都有正对照（注入前 pending、注入后同上 Engine 成功）。
     */
    {
        using bbt::coroutine::WaitStatus;

        struct Injected {
            WaitStatus status;
            std::error_code expected;
            const char* label;
        };

        const Injected cases[] = {
            {WaitStatus::InvalidContext, std::make_error_code(std::errc::operation_not_permitted), "invalid_context"},
            {WaitStatus::RuntimeUnavailable,
             std::make_error_code(std::errc::operation_not_supported),
             "runtime_unavailable"},
            {WaitStatus::AlreadyWaiting, std::make_error_code(std::errc::device_or_resource_busy), "already_waiting"},
        };
        for (const auto& item : cases) {

            /**
             * 本段的 listener 只是"有对端可连"：每轮先取走 backlog，避免多轮内核
             * 拒绝新连接而让本条因环境而非契约失败。
             */
            auto drain_listener = [&listener] {
                Address peer;
                std::error_code ignored;
                while (listener.Accept(peer, ignored).Fd() >= 0) {
                }
                (void)peer;
            };
            drain_listener();

            /**
             * 无 handler（Co-only）Engine：raw 唯一交付通道不存在，任何"误关/误回调"
             * 都只能表现为连接数/表项/fd 异常。
             */
            Engine client{std::shared_ptr<RawHandler>()};
            EngineTestAccess::ClearConnectInjection(client);
            EngineRunner runner(client, ClientConfig());
            CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));

            /**
             * 正对照：无注入时同一路径真实成功。
             */
            {
                std::atomic<int> baseline{-1};
                auto warm = Task([&] {
                    auto res = client.CoDial(address, Until(3000ms));
                    if (!res.error && res.connection.Valid()) {
                        baseline.store(0);
                        (void)res.connection.Close();
                    }
                });
                Get(warm);
                CHECK(baseline.load() == 0);
                CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 3000ms));
            }
            const auto fds_baseline = CountFds();

            /**
             * 让 op 在 owner 侧保持 pending（尚未建 socket），注入点才落在"未完成"分支。
             */
            EngineTestAccess::SetConnectStartDelay(client, std::chrono::milliseconds(5000));
            std::uint64_t id = 0;
            CHECK(!CoAccess::SubmitConnect(client, address, id));
            CHECK(id != 0);
            CHECK(WaitUntil([&] { return EngineTestAccess::PendingConnectCount(client) == 1; }, 3000ms));
            EngineTestAccess::SetConnectWaitStatusOnce(client, static_cast<int>(item.status));

            auto original = ConnectionTestAccess::Make(97, 1024, 1024, 4, nullptr);
            ReceiveBytes(original, "held");
            std::atomic<int> observed{-99};
            std::atomic<int> out_kept{-1};
            auto task = Task([&] {
                auto out = original;
                const auto error = CoAccess::WaitConnect(client, id, out, Until(3000ms));
                observed.store(error.value());
                std::string tail;
                if (out && out == original && out->TryRead(tail).status == ReadStatus::Ok && tail == "held") {
                    out_kept.store(0);
                }
            });
            Get(task);

            /**
             * 实际返回的 errc
             */
            CHECK(observed.load() == item.expected.value());

            /**
             * 未交付失败不覆盖 out
             */
            CHECK(out_kept.load() == 0);

            /**
             * 责任回收：claim 已归还、op 表项清空、无遗留 pending、无连接进入 Engine。
             */
            CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 4000ms));
            CHECK(EngineTestAccess::PendingConnectCount(client) == 0);
            CHECK(WaitUntil([&] { return client.CountConnections() == 0; }, 3000ms));

            /**
             * 无 fd 泄漏/误关
             */
            CHECK(WaitUntil([&] { return CountFds() <= fds_baseline; }, 3000ms));
            CHECK(client.Phase() == EnginePhase::Running);

            /**
             * 同一状态再经公开 CoDial 走一遍：这是"实际 CoDial 返回 errc"的证据，
             * 与上面"先 pending 再失败"的内部两段式互为补充，不互相替代。
             */
            EngineTestAccess::SetConnectWaitStatusOnce(client, static_cast<int>(item.status));

            /**
             * 上一段已消费过 original 的字节，这里换一条新的同款连接做 out 保留证据。
             */
            auto dial_original = ConnectionTestAccess::Make(197, 1024, 1024, 4, nullptr);
            ReceiveBytes(dial_original, "held-dial");
            std::atomic<int> dial_errc{-99};
            std::atomic<int> dial_out_kept{-1};
            auto dial_task = Task([&] {
                auto res = client.CoDial(address, Until(3000ms));
                dial_errc.store(res.error.value());
                std::string tail;
                if (!res.connection.Valid() && dial_original && dial_original->TryRead(tail).status == ReadStatus::Ok
                    && tail == "held-dial") {
                    dial_out_kept.store(0);
                }
            });
            Get(dial_task);

            /**
             * CoDial 实际 errc
             */
            CHECK(dial_errc.load() == item.expected.value());

            /**
             * CoDial 也保留原 out
             */
            CHECK(dial_out_kept.load() == 0);
            CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 4000ms));
            CHECK(EngineTestAccess::PendingConnectCount(client) == 0);

            /**
             * 未交付 fd 被回收，无误留
             */
            CHECK(client.CountConnections() == 0);
            CHECK(WaitUntil([&] { return CountFds() <= fds_baseline; }, 3000ms));

            /**
             * 同一 Engine 解除注入后正常 CoDial：名额/fd/连接都回到可用基线。
             * 起始延迟是持久设置（非 once），恢复前必须归零，否则下一次仍是 pending。
             */
            EngineTestAccess::ClearConnectInjection(client);
            EngineTestAccess::SetConnectStartDelay(client, std::chrono::milliseconds(0));
            std::atomic<int> recovered{-1};
            auto recovered_task = Task([&] {
                auto res = client.CoDial(address, Until(3000ms));
                if (!res.error && res.connection.Valid()) {
                    recovered.store(0);
                    (void)res.connection.Close();
                }
            });
            Get(recovered_task);
            CHECK(recovered.load() == 0);
            CHECK(WaitUntil([&] { return EngineTestAccess::ConnectTableSize(client) == 0; }, 3000ms));
            CHECK(WaitUntil([&] { return CountFds() <= fds_baseline + 1; }, 3000ms));
            runner.CloseAndJoin();
            CHECK(!runner.error);
            std::cout << "connect_failure_cleanup wait_status_injected=" << item.label << " errc=" << observed.load()
                      << " codial_errc=" << dial_errc.load() << " out_kept=1 recovered=1" << std::endl;
        }
    }

    /**
     * 7) WaitStatus 逐项映射：上游该 SHA 的 6 个成员各自映射到明确 errc，
     * 不允许任何成员落到 io_error（旧实现的默认项）。上一段已用内部接缝在
     * 运行期真实制造 InvalidContext/RuntimeUnavailable/AlreadyWaiting；本段
     * 只锁纯映射表（含 TimedOut/Cancelled/Completed），两者不可互相替代。
     */
    {
        using bbt::coroutine::WaitStatus;

        struct Mapping {
            WaitStatus status;
            std::error_code expected;
        };

        const Mapping mappings[] = {
            {WaitStatus::Completed, std::error_code{}},
            {WaitStatus::TimedOut, std::make_error_code(std::errc::timed_out)},
            {WaitStatus::Cancelled, std::make_error_code(std::errc::operation_canceled)},
            {WaitStatus::InvalidContext, std::make_error_code(std::errc::operation_not_permitted)},
            {WaitStatus::AlreadyWaiting, std::make_error_code(std::errc::device_or_resource_busy)},
            {WaitStatus::RuntimeUnavailable, std::make_error_code(std::errc::operation_not_supported)},
        };
        for (const auto& item : mappings) {
            const auto mapped = WaitStatusError(item.status);
            CHECK(mapped == item.expected);
            CHECK(mapped != std::make_error_code(std::errc::io_error));
        }
        std::cout << "connect_failure_cleanup wait_status_mapping entries=" << (sizeof(mappings) / sizeof(mappings[0]))
                  << "\n";
    }

    Address peer;
    std::error_code ignored;
    while (listener.Accept(peer, ignored).Fd() >= 0) {
    }
    std::cout << "connect_failure_cleanup create/hub/timeout/cancel/raw_intact=ok\n";
}

/**
 * accept_configuration
 */
static void AcceptConfiguration()
{
    StartRuntime(3);

    /**
     * 1) server 布局 + 无 handler + 未启用 handoff：Run 在绑定前拒绝。
     */
    {
        const auto fds_before = CountFds();
        Engine engine{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(engine);
        EngineConfig config = ServerConfig(Loopback(0), 1);
        const auto error = engine.Run(config);
        CHECK(error == std::make_error_code(std::errc::operation_not_permitted));
        CHECK(engine.Phase() == EnginePhase::Stopped);
        std::vector<Address> addresses;
        CHECK(engine.LocalAddresses(addresses) == std::make_error_code(std::errc::operation_not_permitted));

        /**
         * 零 socket 副作用
         */
        CHECK(CountFds() == fds_before);
    }

    /**
     * 2) CoAccept 阶段/配置精确 errc 矩阵。每条都断言：精确 errc、快速拒绝（不占满
     * deadline）、失败不覆盖调用者原有 out（原连接仍可读自己的字节）。
     * 3) 与 4/4b) 的具体阶段见各段注释。
     */
    auto expect_accept_rejection =
        [](Engine& engine, std::error_code expected, const char* label, std::uint64_t state_id) {
            auto original = ConnectionTestAccess::Make(state_id, 1024, 1024, 4, nullptr);
            ReceiveBytes(original, "accept-kept");
            const auto begin = std::chrono::steady_clock::now();
            std::atomic<int> errc{0};
            std::atomic<int> kept{-1};
            auto task = Task([&] {
                auto res = engine.CoAccept(Until(3000ms));
                errc.store(res.error.value());
                std::string tail;
                if (!res.connection.Valid() && original && original->TryRead(tail).status == ReadStatus::Ok
                    && tail == "accept-kept") {
                    kept.store(0);
                }
            });
            Get(task);
            const auto elapsed =
                std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - begin).count();
            CHECK(errc.load() == expected.value());

            /**
             * 原 out 保留且原连接未受影响
             */
            CHECK(kept.load() == 0);

            /**
             * 快速拒绝，不占满 deadline
             */
            CHECK(elapsed < 1000);
            std::cout << "accept_configuration reject=" << label << " errc=" << errc.load() << " fast=1 out_kept=1"
                      << std::endl;
        };

    /**
     * 2a) Idle（从未 Run）：尚未建立 accept 生产者 → not_permitted。
     */
    {
        Engine engine{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(engine);
        CHECK(!engine.EnableAcceptHandoff(2));
        CHECK(engine.Phase() == EnginePhase::Idle);
        expect_accept_rejection(engine, std::make_error_code(std::errc::operation_not_permitted), "idle", 101);
    }

    /**
     * 2b) Starting（Run 已发布 Starting、owner 尚未安装完）：not_permitted；
     * 用 install 延迟把 Starting 窗口固定住，之后转 Running 并正常收口。
     */
    {
        auto handler = std::make_shared<NullHandler>();
        Engine engine(handler);
        EngineTestAccess::ClearConnectInjection(engine);
        CHECK(!engine.EnableAcceptHandoff(2));

        /**
         * 800ms：把 Starting 窗口拉宽到足够覆盖一次协程调度，避免落到安装完成之后。
         */
        EngineTestAccess::SetInstallDelay(engine, std::chrono::milliseconds(800));
        EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Starting; }, 3000ms));
        expect_accept_rejection(engine, std::make_error_code(std::errc::operation_not_permitted), "starting", 102);
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        runner.CloseAndJoin();
    }

    /**
     * 2c) Running server + handler，未开启 handoff：not_permitted（配置缺失）。
     */
    {
        auto handler = std::make_shared<NullHandler>();
        Engine engine(handler);
        EngineTestAccess::ClearConnectInjection(engine);
        EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        expect_accept_rejection(
            engine, std::make_error_code(std::errc::operation_not_permitted), "running_without_handoff", 103);
        runner.CloseAndJoin();
    }

    /**
     * 2d) Running client-only（有 handoff 无 main owner）：not_supported。
     */
    {
        Engine engine{std::shared_ptr<RawHandler>()};
        EngineTestAccess::ClearConnectInjection(engine);
        CHECK(!engine.EnableAcceptHandoff(2));
        EngineRunner runner(engine, ClientConfig());
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        expect_accept_rejection(engine, std::make_error_code(std::errc::operation_not_supported), "client_only", 104);
        runner.CloseAndJoin();
    }

    /**
     * 4) 已封口（Closing，main owner 仍在）：operation_canceled。
     * 用 seal 延迟把 Closing 窗口固定住，避免与收口竞争。
     */
    {
        auto handler = std::make_shared<NullHandler>();
        Engine engine(handler);
        EngineTestAccess::ClearConnectInjection(engine);
        CHECK(!engine.EnableAcceptHandoff(2));
        EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        EngineTestAccess::SetSealDelay(engine, std::chrono::milliseconds(400));
        (void)engine.Close();
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Closing; }, 3000ms));
        expect_accept_rejection(engine, std::make_error_code(std::errc::operation_canceled), "closing", 105);
        runner.CloseAndJoin();
    }

    /**
     * 4b) 完全 Stopped（main owner 已解绑）：终态优先 → operation_canceled，
     * 不得因"没有 main owner"被误判成 client-only 的 not_supported。
     */
    {
        auto handler = std::make_shared<NullHandler>();
        Engine engine(handler);
        EngineTestAccess::ClearConnectInjection(engine);
        CHECK(!engine.EnableAcceptHandoff(2));
        EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        (void)engine.Close();
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Stopped; }, 3000ms));
        expect_accept_rejection(engine, std::make_error_code(std::errc::operation_canceled), "stopped", 106);
        runner.CloseAndJoin();
    }

    /**
     * 5) handler + handoff 共存：同一连接既进 OnAccept 也进 handoff，Id 相同。
     */
    {
        struct CountingHandler : RawHandler {
            std::atomic<int> accepted{0};
            std::mutex mutex;
            std::vector<std::shared_ptr<Connection>> entities;

            void OnAccept(std::shared_ptr<Connection> connection) override
            {
                std::lock_guard<std::mutex> lock(mutex);
                entities.push_back(std::move(connection));
                accepted.fetch_add(1);
            }
        };

        auto handler = std::make_shared<CountingHandler>();
        Engine engine(handler);
        EngineTestAccess::ClearConnectInjection(engine);
        CHECK(!engine.EnableAcceptHandoff(4));
        EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        std::vector<Address> addresses;
        CHECK(!engine.LocalAddresses(addresses));
        auto client = ConnectClient(addresses[0]);
        CHECK(WaitUntil([&] { return handler->accepted.load() == 1; }, 3000ms));
        std::shared_ptr<Connection> handoff;
        std::atomic<int> result{-1};
        auto task = Task([&] {
            auto res = engine.CoAccept(Until(3000ms));
            if (!res.error && res.connection.Valid()) {
                handoff = res.connection.Raw();
                result.store(0);
                (void)res.connection.Close();
            }
        });
        Get(task);
        CHECK(result.load() == 0);
        std::shared_ptr<Connection> raw;
        {
            std::lock_guard<std::mutex> lock(handler->mutex);
            CHECK(handler->entities.size() == 1);
            raw = handler->entities.front();
        }
        CHECK(raw && raw->Id() != 0);

        /**
         * 同一连接、两个交付者
         */
        CHECK(handoff == raw && handoff->Id() == raw->Id());
        (void)client.Close();
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * 6) 队列满后恢复：容量 1，先 reserve 再取，依次交付 3 条。
     */
    {
        auto handler = std::make_shared<NullHandler>();
        Engine engine(handler);
        EngineTestAccess::ClearConnectInjection(engine);
        CHECK(!engine.EnableAcceptHandoff(1));
        EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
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
        for (auto& item : clients) {
            (void)item.Close();
        }
    }

    /**
     * 7) 已有 out 有效但本轮无 handoff：内部等待必须按本轮结果判定（超时），
     * 不能因 out 已有效而误报成功。
     */
    {
        auto handler = std::make_shared<NullHandler>();
        Engine engine(handler);
        EngineTestAccess::ClearConnectInjection(engine);
        CHECK(!engine.EnableAcceptHandoff(4));
        EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        std::vector<Address> addresses;
        CHECK(!engine.LocalAddresses(addresses));
        auto client = ConnectClient(addresses[0]);
        std::atomic<int> result{-1};
        auto task = Task([&] {
            auto res = engine.CoAccept(Until(3000ms));
            if (res.error || !res.connection.Valid()) {
                return;
            }
            auto out = res.connection.Raw();
            const auto second = CoAccess::WaitAccepted(engine, out, Until(40ms));
            if (second == std::make_error_code(std::errc::timed_out) && out == res.connection.Raw()) {
                result.store(0);
            }
        });
        Get(task);
        CHECK(result.load() == 0);
        (void)client.Close();
        runner.CloseAndJoin();
    }

    std::cout << "accept_configuration run_gate/phase_matrix/coexist/full/resume=ok\n";
}

static void WaiterCreateFailure()
{
    StartRuntime(2);
    constexpr auto no_buffer = std::errc::no_buffer_space;

    {
        WaitSet set;
        std::vector<bbt::coroutine::sync::CoWaiter::SPtr> keep;
        static_assert(WaitSet::kMaxWaiters == 256);
        for (std::size_t i = 0; i < WaitSet::kMaxWaiters; ++i) {
            auto waiter = CreateWaiter();
            CHECK(set.Add(WaitLane::Data, waiter));
            keep.push_back(std::move(waiter));
        }
        bool registered = false;
        WaitChangeResult failed;
        WaitChangeResult full;
        auto task = Task([&] {
            const std::function<bool()> ready = [] {
                return true;
            };
            const std::function<void()> on_added = [&] {
                registered = true;
            };
            g_fail_alloc = true;
            try {
                failed = WaitChange(set, WaitLane::Data, Until(500ms), ready, {}, on_added);
            } catch (...) {
                g_fail_alloc = false;
                throw;
            }
            g_fail_alloc = false;
            full = WaitChange(set, WaitLane::Data, Until(500ms), ready, {}, on_added);
        });
        Get(task);
        CHECK(failed.problem == WaitProblem::CreateFailed);
        CHECK(full.problem == WaitProblem::RegisterFull);
        CHECK(!registered);
        CHECK(set.Add(WaitLane::Write, keep.front()));
    }

    {
        auto hooks = std::make_shared<TestHooks>();
        auto raw = ConnectionTestAccess::Make(1, 4096, 1024, 4, hooks);
        TcpConnectionHandle connection{raw};

        /**
         * Publish after WouldBlock, before waiter creation: the failed read must leave the new bytes intact.
         */
        hooks->Arm(HookPoint::BeforeDataWaiter, [&] { ReceiveBytes(raw, "payload"); }, true);
        hooks->FailOnce(FaultPoint::CreateWaiter);
        auto task = Task([&] {
            auto [data, error] = connection.CoRead(Until(500ms));
            CHECK(error == no_buffer && data.Empty());
            CHECK(raw->ReadableBytes() == 7);
            auto [retry_data, retry_error] = connection.CoRead(Until(500ms));
            std::string text;
            retry_data.AppendTo(text);
            CHECK(!retry_error && text == "payload");
        });
        Get(task);
    }

    for (const bool full : {true, false}) {
        auto hooks = std::make_shared<TestHooks>();
        auto raw = ConnectionTestAccess::Make(2, 4096, 4, 4, hooks);
        TcpConnectionHandle connection{raw};
        if (full)
            CHECK(!raw->AsyncWrite("warm"));
        hooks->FailOnce(FaultPoint::CreateWaiter);
        auto task = Task([&] {
            const auto [sent, error] = connection.CoWrite("next", Until(500ms));
            CHECK(error == no_buffer && sent == 0);
        });
        Get(task);
        CHECK(ConnectionTestAccess::Inspect(raw).can_accept_one == !full);
        CHECK(raw->AsyncWrite("four") == (full ? std::make_error_code(no_buffer) : std::error_code{}));
    }

    {
        Engine engine{std::make_shared<NullHandler>()};
        EngineTestAccess::ArmFault(engine, FaultPoint::CreateWaiter);
        CHECK(!engine.EnableAcceptHandoff(1));
        EngineRunner runner(engine, ServerConfig(Loopback(0), 1));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        auto task = Task([&] {
            const auto failure = engine.CoAccept(Until(500ms));
            CHECK(failure.error == no_buffer && !failure.connection.Valid());
        });
        Get(task);
        CHECK(engine.CountConnections() == 0);

        std::vector<Address> addresses;
        CHECK(!engine.LocalAddresses(addresses) && addresses.size() == 1);
        auto client = ConnectClient(addresses.front());
        auto retry = Task([&] {
            auto accepted = engine.CoAccept(Until(3000ms));
            CHECK(!accepted.error && accepted.connection.Valid());
            const auto empty = engine.CoAccept(Until(40ms));
            CHECK(empty.error == std::errc::timed_out && !empty.connection.Valid());
            (void)accepted.connection.Close();
        });
        Get(retry);
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }
}

#include <tests/net/ProcessRuntimeTestMain.hpp>

static void DumpBacktrace(int signal_number)
{
    void* frames[64];
    const int count = backtrace(frames, 64);
    std::cerr << "caught signal " << signal_number << '\n';
    backtrace_symbols_fd(frames, count, 2);
    std::_Exit(139);
}

static int RunCases(int argc, char** argv)
{
    try {
        CHECK(argc == 2);
        const std::string test = argv[1];
        if (test == "co_context_gate") {
            CoContextGate();
        } else if (test == "options_contract") {
            OptionsContract();
        } else if (test == "write_output_reuse") {
            WriteOutputReuse();
        } else if (test == "output_preservation") {
            OutputPreservation();
        } else if (test == "connect_delivery") {
            ConnectDelivery();
        } else if (test == "connect_failure_cleanup") {
            ConnectFailureCleanup();
        } else if (test == "accept_configuration") {
            AcceptConfiguration();
        } else if (test == "waiter_create_failure") {
            WaiterCreateFailure();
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
