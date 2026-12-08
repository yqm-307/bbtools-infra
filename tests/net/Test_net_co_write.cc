/**
 * 协程 Write (n, err) 与超时/取消撤销未发部分（ADR 0024 / S1a）。
 *
 * 单 Connection 候选后不再有可直构的写账本与可注入 sink：全部用例在真实
 * loopback TCP 上重建同一契约证据。发送侧由本目标专属的 --wrap=sendmsg 按
 * fd 精确控制下发预算（预算耗尽注入 EAGAIN，语义与真实内核背压一致），
 * 接收侧以 NativeSocket 对端实收字节逐字节比对。撤销交错不再依赖时序：
 * 预算耗尽后写不可能完成，取消/超时一定先于任何续发，撤销结果经写协程的
 * 返回值证明后才放行线网，不靠 sleep 碰运气。
 *
 * 覆盖测试清单 1–9 项：
 *  1. 三档与对端实收字节一致：n=data.size() 且对端收全部；已接纳后超时 n=已发前缀
 *     且对端仅收该前缀；容量等待超时未接纳 n=0 且对端无该写字节；
 *  2. 取消撤销与泵发交错：已归属 16 字节后取消，n 为已发前缀终值，续发不含未发后缀；
 *  3. 排在 fire 写之后的写被整段撤出，先写字节完整且顺序不变；
 *  4. 中段写撤销后，前后写字节无空洞、顺序不变；
 *  5. 关闭中写：关闭前 (0, Closed)，关闭后新写被拒绝；部分发送后关闭以 (已发前缀, 关闭原因) 结算；
 *  6. 零长写立即返回 (0, {}) 且不阻塞后续写；
 *  7. 被撤销的协程写恰一次 OnWrite，sent=n 且 error 为撤销原因；raw AsyncWrite 行为不变；
 *  8. 撤销不进入 Settling、不写 LastWriteError，连接保持 Open 且可继续写；
 *  9. 撤销后额度可复用，背压不虚假触发。
 *
 * BetweenWriteRounds / AfterWriteRegistered 钩子按仓既定接缝使用：前者证明泵在
 * 预算受限下确实进入后续轮（钩子真实触发），后者用于捕获写协程句柄做确定性取消。
 */
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/Types.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>

#include <tests/net/CancelTarget.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/Coroutine.hpp>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <execinfo.h>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace bbt::infra::net;
using namespace std::chrono_literals;

namespace co_ns = bbt::coroutine;

#include "SendBudgetGate.hpp"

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

static Address Loopback(int port)
{
    std::error_code error;
    Address address = Address::Ip("127.0.0.1", port, error);
    CHECK(!error);
    return address;
}

static void StartRuntime(std::size_t workers)
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = workers;
    g_bbt_coroutine_config->m_cfg_stack_size = 65536;
    g_scheduler->Start();
}

template <class F> static auto StartCo(F run)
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
    CHECK(submitted);
    return future;
}

template <class T> static T Take(std::future<T>& future)
{
    CHECK(future.wait_for(7s) == std::future_status::ready);
    return future.get();
}

struct EngineRunner {
    Engine& engine;
    std::error_code error;
    std::thread thread;

    EngineRunner(Engine& target, EngineConfig config)
        : engine(target)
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

static EngineConfig ServerConfig(const Address& listen)
{
    EngineConfig config;
    config.listen_addresses = {listen};
    config.runtime_progress = RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    return config;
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
    (void)client.SetNoDelay(true);
    return client;
}

/**
 * 计数处理面：记录每次 OnWrite 的终态，证明每个已接纳写恰一次结算。
 */
struct CountingHandler : RawHandler {
    std::mutex mutex;
    std::shared_ptr<Connection> stored;
    std::vector<WriteResult> writes;
    std::atomic<int> accepted{0};
    std::atomic<int> closed{0};

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        accepted.fetch_add(1);
        stored = std::move(connection);
    }

    void OnWrite(std::shared_ptr<Connection>, WriteResult result) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        writes.push_back(result);
    }

    void OnClose(std::shared_ptr<Connection>, std::error_code) override { closed.fetch_add(1); }
};

/**
 * 服务端连接交付件：连接句柄、其 fd 与对端 native socket。
 */
struct ServerSide {
    std::shared_ptr<CountingHandler> handler;
    std::shared_ptr<Connection> conn;
    NativeSocket peer;
    int fd{-1};
};

/**
 * 起 server engine 并等到一条真实 loopback 连接交付： conn/fd/peer 全部就绪。
 */
static ServerSide AcceptOne(Engine& engine, const std::shared_ptr<CountingHandler>& handler)
{
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    CHECK(addresses.size() == 1);
    NativeSocket peer = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return handler->accepted.load() >= 1; }, 5000ms));
    std::shared_ptr<Connection> conn;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        conn = handler->stored;
    }
    CHECK(conn);
    const int fd = EngineTestAccess::FirstConnectionFd(engine);
    CHECK(fd >= 0);
    return {handler, conn, std::move(peer), fd};
}

/**
 * 排干对端当前可收字节到 acc；返回本次新增字节数。
 */
static std::size_t DrainPeer(NativeSocket& peer, std::string& acc)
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

/**
 * 等到对端累计实收达到 target 字节（排干式轮询），超时返回 false。
 */
static bool WaitPeerBytes(NativeSocket& peer, std::string& acc, std::size_t target, std::chrono::milliseconds timeout)
{
    return WaitUntil(
        [&] {
            DrainPeer(peer, acc);
            return acc.size() >= target;
        },
        timeout);
}

/** ---------------- cases ---------------- */

/** 1-1：全部交给内核 n=data.size()，对端收到全部且逐字节一致。 */
static void CoWriteFull()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
    auto side = AcceptOne(server, handler);

    const std::string payload(256, 'A');
    auto write = StartCo([&] {
        TcpConnectionHandle co_conn{side.conn};
        return co_conn.CoWrite(payload, Until(3000ms));
    });
    const auto report = Take(write);
    CHECK(std::get<0>(report) == payload.size());
    CHECK(!std::get<1>(report));

    /** 对端实收字节与 n 逐字节对比 */
    std::string acc;
    CHECK(WaitPeerBytes(side.peer, acc, payload.size(), 5000ms));
    CHECK(acc == payload);

    runner.CloseAndJoin();
    CHECK(!runner.error);
    (void)side.peer.Close();
    std::cout << "co_write_full n=data.size() peer_bytes=n prefix=ok\n";
}

/** 1-2：已接纳后超时撤销，n=已发前缀，对端（内核）仅收到该前缀，撤销后不再发出未发后缀。 */
static void CoWritePartial()
{
    StartRuntime(2);
    std::atomic<int> rounds{0};
    auto handler = std::make_shared<CountingHandler>();
    Engine server(handler);
    EngineTestAccess::ArmHook(server, HookPoint::BetweenWriteRounds, [&] { rounds.fetch_add(1); }, false);
    EngineRunner runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
    auto side = AcceptOne(server, handler);

    /**
     * 首轮仅 16 字节进内核，其余 EAGAIN
     */
    WireGate gate(side.fd, 16);
    const std::string data(4000, 'C');
    auto write = StartCo([&] {
        TcpConnectionHandle co_conn{side.conn};
        return co_conn.CoWrite(data, Until(300ms));
    });

    /* 已归属 16 字节后才可能进后续轮；超时撤销写协程返回即终态。 */
    const auto report = Take(write);
    CHECK(std::get<0>(report) == 16);
    CHECK(std::get<1>(report) == std::make_error_code(std::errc::timed_out));

    /**
     * 预算受限下泵确实进入了第二轮（钩子真实触发），撤销交错不是空转。
     */
    CHECK(rounds.load() >= 1);

    /**
     * 撤销后连接保持 Open、无持久写错误；续发 fire 写，对端流必须无前缀后空洞：
     * 先前缀 16 个 'C' 紧接续发的 'q'，未发 3984 字节一个也不出现。
     */
    CHECK(side.conn->WriteAcceptance() == AcceptanceState::Open);
    CHECK(!side.conn->LastWriteError());
    CHECK(!side.conn->AsyncWrite(std::string(8, 'q')));
    gate.Open();

    std::string acc;
    CHECK(WaitPeerBytes(side.peer, acc, 24, 5000ms));
    CHECK(acc == std::string(16, 'C') + std::string(8, 'q'));

    /**
     * 撤销的写在 raw 面恰一次结算：sent=16 且 error 为撤销原因。
     */
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->writes.size() >= 2;
        },
        5000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        bool revoked_seen = false, flood_seen = false;
        for (const auto& result : handler->writes) {
            if (result.sent == 16 && result.error == std::make_error_code(std::errc::timed_out)) {
                revoked_seen = true;
            }
            if (result.sent == 8 && !result.error) {
                flood_seen = true;
            }
        }
        CHECK(revoked_seen);
        CHECK(flood_seen);
    }

    runner.CloseAndJoin();
    CHECK(!runner.error);
    (void)side.peer.Close();
    std::cout << "co_write_partial n=16 timed_out peer=16 prefix=ok no_suffix=ok open=ok onwrite_once=ok\n";
}

/**
 * 1-3：容量等待超时未接纳，n=0，对端无该写任何字节。
 */
static void CoWriteCapacityZero()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineConfig config = ServerConfig(Loopback(0));
    config.options.max_outbound_bytes = 4096;
    EngineRunner runner(server, config);
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
    auto side = AcceptOne(server, handler);

    /**
     * 线网关闭：已接纳写全部积压在队
     */
    WireGate gate(side.fd, 0);
    for (int i = 0; i < 4; ++i) {
        CHECK(!side.conn->AsyncWrite(std::string(1024, 'f')));
    }

    /**
     * 协程写等待容量直到超时：从未接纳，n=0。
     */
    auto probe = StartCo([&] {
        TcpConnectionHandle co_conn{side.conn};
        return co_conn.CoWrite(std::string(1, 'z'), Until(200ms));
    });
    const auto report = Take(probe);
    CHECK(std::get<0>(report) == 0);
    CHECK(std::get<1>(report) == std::make_error_code(std::errc::timed_out));

    /**
     * 放行线网：对端只收到 4 条 fire 写字节，'z' 无任何字节下发。
     */
    gate.Open();
    std::string acc;
    CHECK(WaitPeerBytes(side.peer, acc, 4096, 5000ms));
    CHECK(acc == std::string(4096, 'f'));
    CHECK(acc.find('z') == std::string::npos);

    /**
     * 队列排空后同一连接可继续写，证明等待超时不消耗额度、连接保持 Open。
     */
    auto reuse = StartCo([&] {
        TcpConnectionHandle co_conn{side.conn};
        return co_conn.CoWrite(std::string(4, 'z'), Until(3000ms));
    });
    const auto reuse_report = Take(reuse);
    CHECK(std::get<0>(reuse_report) == 4);
    CHECK(!std::get<1>(reuse_report));
    CHECK(WaitPeerBytes(side.peer, acc, 4100, 5000ms));
    CHECK(acc == std::string(4096, 'f') + std::string(4, 'z'));

    runner.CloseAndJoin();
    CHECK(!runner.error);
    (void)side.peer.Close();
    std::cout << "co_write_capacity_zero n=0 timed_out no_probe_bytes=ok reuse=ok\n";
}

/**
 * 2：取消撤销与泵发交错。泵先归属 16 字节（线网预算），再取消；
 * n 为已发前缀终值，续发不含未发后缀。
 */
static void CoWriteRevokeInterleaved()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
    auto side = AcceptOne(server, handler);

    bbt_net_test::CancelTarget target;
    auto registered = bbt_net_test::ObserveRegistration(server, HookPoint::AfterWriteRegistered);
    WireGate gate(side.fd, 16);
    const std::string data(64, 'x');
    auto write = StartCo(target.Protect([conn = side.conn, data] {
        TcpConnectionHandle co_conn{conn};
        return co_conn.CoWrite(data, Until(3000ms));
    }));

    /**
     * 写已接纳并挂起完成等待（登记点捕获）；首轮归属 16 字节后线网耗尽。
     */
    CHECK(registered.wait_for(5s) == std::future_status::ready);
    CHECK(WaitUntil([&] { return g_wire_bytes.load() == 16; }, 5000ms));
    target.RequestCancel();

    /* 取消方拿锁时泵的归属已定格：n 为已发前缀 16 的终值，未发 48 字节撤出。 */
    const auto report = Take(write);
    CHECK(std::get<0>(report) == 16);
    CHECK(std::get<1>(report) == std::make_error_code(std::errc::operation_canceled));

    /**
     * 撤销不是传输错误：Open 不进 Settling、无 LastWriteError、可继续写。
     */
    CHECK(side.conn->WriteAcceptance() == AcceptanceState::Open);
    CHECK(!side.conn->LastWriteError());
    CHECK(!side.conn->AsyncWrite(std::string(32, 'y')));

    /**
     * 放行线网：续发紧随已发前缀，撤销的未发后缀一个字节也不下发。
     */
    gate.Open();
    std::string acc;
    CHECK(WaitPeerBytes(side.peer, acc, 48, 5000ms));
    CHECK(acc == std::string(16, 'x') + std::string(32, 'y'));

    /**
     * 线网关闭窗口内的静默证据：若撤销失败，未发后缀会先于 'y' 到达，
     * 上面的逐字节比对必然失败。
     */
    runner.CloseAndJoin();
    CHECK(!runner.error);
    (void)side.peer.Close();
    std::cout << "co_write_revoke_interleaved n=16 peer=16 cancel=final no_suffix open=writable=ok\n";
}

/**
 * 3：排在 fire 写之后的写被整段撤出，先写字节完整且顺序不变。
 */
static void CoWriteAsyncPrefixRevoke()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
    auto side = AcceptOne(server, handler);

    /**
     * 线网关闭：任何字节都不下发
     */
    WireGate gate(side.fd, 0);
    bbt_net_test::CancelTarget target;
    auto registered = bbt_net_test::ObserveRegistration(server, HookPoint::AfterWriteRegistered);

    /**
     * 先 fire W1，再协程写 W2；捕获证明 W2 已接纳后才取消。
     */
    CHECK(!side.conn->AsyncWrite(std::string(16, 'w')));
    auto write = StartCo(target.Protect([conn = side.conn] {
        TcpConnectionHandle co_conn{conn};
        return co_conn.CoWrite(std::string(64, 'x'), Until(3000ms));
    }));
    CHECK(registered.wait_for(5s) == std::future_status::ready);
    target.RequestCancel();
    const auto report = Take(write);
    CHECK(std::get<0>(report) == 0);
    CHECK(std::get<1>(report) == std::make_error_code(std::errc::operation_canceled));

    /**
     * 放行线网：W1 完整到达，W2 一字节也不下发。
     */
    gate.Open();
    std::string acc;
    CHECK(WaitPeerBytes(side.peer, acc, 16, 5000ms));
    CHECK(acc == std::string(16, 'w'));

    /**
     * raw 面逐操作恰一次终态：W1 全量成功，W2 以 (0, canceled) 结算。
     */
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->writes.size() >= 2;
        },
        5000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->writes.size() == 2);
        bool w1_done = false, w2_revoked = false;
        for (const auto& result : handler->writes) {
            if (result.sent == 16 && !result.error) {
                w1_done = true;
            }
            if (result.sent == 0 && result.error == std::make_error_code(std::errc::operation_canceled)) {
                w2_revoked = true;
            }
        }
        CHECK(w1_done && w2_revoked);
    }

    runner.CloseAndJoin();
    CHECK(!runner.error);
    (void)side.peer.Close();
    std::cout << "co_write_async_prefix_revoke w1_complete=w2_fully_revoked=ok peer_exact=ok\n";
}

/** 4：中段写撤销后，前后写字节无空洞、顺序不变。 */
static void CoWriteOrderAfterMidRevoke()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
    auto side = AcceptOne(server, handler);

    /**
     * 首轮仅发 W1 前缀 16 字节
     */
    WireGate gate(side.fd, 16);
    bbt_net_test::CancelTarget target;
    auto registered = bbt_net_test::ObserveRegistration(server, HookPoint::AfterWriteRegistered);

    /**
     * W1 fire、W2 协程写、W3 fire 依序接纳：捕获证明 W2 入队后才发 W3。
     */
    CHECK(!side.conn->AsyncWrite(std::string(64, 'x')));
    auto write = StartCo(target.Protect([conn = side.conn] {
        TcpConnectionHandle co_conn{conn};
        return co_conn.CoWrite(std::string(64, 'y'), Until(3000ms));
    }));
    CHECK(registered.wait_for(5s) == std::future_status::ready);
    CHECK(!side.conn->AsyncWrite(std::string(64, 'z')));

    /**
     * W1 已发前缀 16 字节后线网耗尽；撤销中段 W2（未发任何字节）。
     */
    CHECK(WaitUntil([&] { return g_wire_bytes.load() == 16; }, 5000ms));
    target.RequestCancel();
    const auto report = Take(write);
    CHECK(std::get<0>(report) == 0);
    CHECK(std::get<1>(report) == std::make_error_code(std::errc::operation_canceled));

    /**
     * 放行线网：W1 余下 48 字节紧随其前缀，再是 W3，无空洞无乱序。
     */
    gate.Open();
    std::string acc;
    CHECK(WaitPeerBytes(side.peer, acc, 128, 5000ms));
    CHECK(acc == std::string(64, 'x') + std::string(64, 'z'));

    /**
     * raw 面逐操作终态：W1/W3 全量成功，W2 整段撤销，各恰一次。
     */
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->writes.size() >= 3;
        },
        5000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->writes.size() == 3);
        std::size_t full_ok = 0, revoked_count = 0;
        for (const auto& result : handler->writes) {
            if (result.sent == 64 && !result.error) {
                ++full_ok;
            }
            if (result.sent == 0 && result.error == std::make_error_code(std::errc::operation_canceled)) {
                ++revoked_count;
            }
        }
        CHECK(full_ok == 2 && revoked_count == 1);
    }

    runner.CloseAndJoin();
    CHECK(!runner.error);
    (void)side.peer.Close();
    std::cout << "co_write_order_after_mid_revoke stream=w1+w3 contiguous w2_hole_gone=ok\n";
}

/** 5：关闭中写。 */
static void CoWriteAfterClose()
{
    StartRuntime(2);

    /**
     * 关闭先行：写返回 (0, Closed)；重复关闭幂等，首次原因保留。
     */
    {
        auto handler = std::make_shared<CountingHandler>();
        Engine server(handler);
        EngineTestAccess::ClearConnectInjection(server);
        EngineRunner runner(server, ServerConfig(Loopback(0)));
        CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
        auto side = AcceptOne(server, handler);

        const auto canceled = std::make_error_code(std::errc::operation_canceled);
        CHECK(!side.conn->Close({}, canceled));
        auto write = StartCo([&] {
            TcpConnectionHandle co_conn{side.conn};
            return co_conn.CoWrite(std::string(8, 'm'), Until(3000ms));
        });
        const auto report = Take(write);
        CHECK(std::get<0>(report) == 0);
        CHECK(std::get<1>(report) == make_error_code(NetErrc::Closed));

        /**
         * 关闭后 fire 写同样被拒绝，不入队。
         */
        CHECK(side.conn->AsyncWrite(std::string(1, 'o')) == make_error_code(NetErrc::Closed));

        /**
         * 重复关闭幂等，首次原因保留；关闭终态真实到达。
         */
        CHECK(!side.conn->Close({}, std::make_error_code(std::errc::operation_not_permitted)));
        CHECK(side.conn->CloseReason() == canceled);
        CHECK(WaitUntil([&] { return side.conn->Closed(); }, 5000ms));

        runner.CloseAndJoin();
        CHECK(!runner.error);
        (void)side.peer.Close();
    }

    /**
     * 部分发送后关闭：已发前缀以关闭原因结算；对端仅收已发前缀。
     */
    {
        auto handler = std::make_shared<CountingHandler>();
        Engine server(handler);
        EngineTestAccess::ClearConnectInjection(server);
        EngineRunner runner(server, ServerConfig(Loopback(0)));
        CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
        auto side = AcceptOne(server, handler);

        WireGate gate(side.fd, 16);
        const std::string data(64, 'n');
        auto write = StartCo([&] {
            TcpConnectionHandle co_conn{side.conn};
            return co_conn.CoWrite(data, Until(3000ms));
        });

        /**
         * 已发前缀 16 字节后线网耗尽，写仍在途；此时关闭。
         */
        CHECK(WaitUntil([&] { return g_wire_bytes.load() == 16; }, 5000ms));
        const std::error_code close_reason(ECONNRESET, std::system_category());
        CHECK(!side.conn->Close({}, close_reason));

        const auto report = Take(write);
        CHECK(std::get<0>(report) == 16);
        CHECK(std::get<1>(report) == close_reason);

        /**
         * 关闭后新写直接拒绝。
         */
        auto late = StartCo([&] {
            TcpConnectionHandle co_conn{side.conn};
            return co_conn.CoWrite(std::string(1, 'o'), Until(3000ms));
        });
        const auto late_report = Take(late);
        CHECK(std::get<0>(late_report) == 0);
        CHECK(std::get<1>(late_report) == make_error_code(NetErrc::Closed));

        /* 对端仅收到已发前缀 16 字节，未发部分不下发。 */
        std::string acc;
        CHECK(WaitPeerBytes(side.peer, acc, 16, 5000ms));
        DrainPeer(side.peer, acc);
        CHECK(acc == std::string(16, 'n'));

        /**
         * 重复关闭幂等，首次原因保留。
         */
        CHECK(!side.conn->Close({}, std::make_error_code(std::errc::operation_canceled)));
        CHECK(side.conn->CloseReason() == close_reason);
        CHECK(WaitUntil([&] { return side.conn->Closed(); }, 5000ms));

        runner.CloseAndJoin();
        CHECK(!runner.error);
        (void)side.peer.Close();
    }
    std::cout << "co_write_after_close closed_before_write=(0,Closed) partial_then_close=(16,reason)=ok\n";
}

/** 6：零长写立即返回 (0, {})，不阻塞后续写。 */
static void CoWriteZeroLen()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
    auto side = AcceptOne(server, handler);

    /**
     * 线网关闭：零长写也不挂起、不依赖任何发送
     */
    WireGate gate(side.fd, 0);
    auto zero = StartCo([&] {
        TcpConnectionHandle co_conn{side.conn};
        return co_conn.CoWrite("", Until(500ms));
    });
    const auto report = Take(zero);
    CHECK(std::get<0>(report) == 0);
    CHECK(!std::get<1>(report));

    /**
     * 不阻塞后续写：放行线网后写入正常完成并到达对端。
     */
    gate.Open();
    auto write = StartCo([&] {
        TcpConnectionHandle co_conn{side.conn};
        return co_conn.CoWrite(std::string(3, 'z'), Until(3000ms));
    });
    const auto report2 = Take(write);
    CHECK(std::get<0>(report2) == 3);
    CHECK(!std::get<1>(report2));
    std::string acc;
    CHECK(WaitPeerBytes(side.peer, acc, 3, 5000ms));
    CHECK(acc == std::string(3, 'z'));

    runner.CloseAndJoin();
    CHECK(!runner.error);
    (void)side.peer.Close();
    std::cout << "co_write_zero_len zero=(0,{}) non_blocking=ok\n";
}

/**
 * 7：协程写与 fire 写的 OnWrite 各恰一次投递，sent 与 n 一致；
 * 被撤销的协程写同样恰一次 OnWrite，error 为撤销原因。
 */
static void CoWriteOnWriteOnce()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
    auto side = AcceptOne(server, handler);

    /**
     * 1. 正常完成的 co 写：OnWrite 恰好交付一次，sent == n，空错误。
     */
    WireGate open_gate(side.fd, 1 << 22);
    const std::string payload(64 * 1024, 'D');
    auto write = StartCo([&] {
        TcpConnectionHandle co_conn{side.conn};
        return co_conn.CoWrite(payload, Until(3000ms));
    });
    const auto report = Take(write);
    CHECK(std::get<0>(report) == payload.size());
    CHECK(!std::get<1>(report));
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->writes.size() == 1;
        },
        5000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->writes.size() == 1);
        CHECK(handler->writes[0].sent == payload.size());
        CHECK(!handler->writes[0].error);
    }

    /**
     * 2. raw AsyncWrite 行为不变：一次 fire 写恰好一次 OnWrite，空错误。
     */
    CHECK(!side.conn->AsyncWrite(std::string(1, 'q')));
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->writes.size() == 2;
        },
        5000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->writes.size() == 2);
        CHECK(handler->writes[1].sent == 1);
        CHECK(!handler->writes[1].error);
    }

    /*
     * 3. 被撤销的协程写：线网截到 16 字节后取消，OnWrite 恰一次，
     * sent=16 与写返回的 n 一致，error 为撤销原因。
     */
    bbt_net_test::CancelTarget target;
    auto registered = bbt_net_test::ObserveRegistration(server, HookPoint::AfterWriteRegistered);
    g_wire_budget.store(16);
    auto revoked = StartCo(target.Protect([conn = side.conn] {
        TcpConnectionHandle co_conn{conn};
        return co_conn.CoWrite(std::string(64, 'r'), Until(3000ms));
    }));
    CHECK(registered.wait_for(5s) == std::future_status::ready);
    CHECK(WaitUntil([&] { return g_wire_bytes.load() == 65537 + 16; }, 5000ms));
    target.RequestCancel();
    const auto revoked_report = Take(revoked);
    CHECK(std::get<0>(revoked_report) == 16);
    CHECK(std::get<1>(revoked_report) == std::make_error_code(std::errc::operation_canceled));

    g_wire_budget.store(1 << 22);
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->writes.size() == 3;
        },
        5000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->writes.size() == 3);
        CHECK(handler->writes[2].sent == 16);
        CHECK(handler->writes[2].error == std::make_error_code(std::errc::operation_canceled));
    }

    /**
     * 引擎收口后回调不再增加：恰一次是终值而不是窗口巧合。
     */
    runner.CloseAndJoin();
    CHECK(!runner.error);
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->writes.size() == 3);
    }
    (void)side.peer.Close();
    std::cout << "co_write_onwrite_once co_ok raw_once revoked_once=(sent=16,error=canceled)=ok\n";
}

#include <bbt/infra/net/detail/OutboundQueue.hpp>

/**
 * 队首停发时可复用撤销额度；队列满时登记等待，腾出空间后接纳并按序发送。
 */
static void CoWriteQueueCapacity()
{
    StartRuntime(2);
    auto handler = std::make_shared<CountingHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineConfig config = ServerConfig(Loopback(0));
    config.options.max_outbound_bytes = 4096;
    EngineRunner runner(server, config);
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 5000ms));
    auto side = AcceptOne(server, handler);

    /**
     * 线网关闭：已接纳写全部积压，队首 A 被挡
     */
    WireGate gate(side.fd, 0);
    bbt_net_test::CancelTarget target;
    auto registered = bbt_net_test::ObserveRegistration(server, HookPoint::AfterWriteRegistered);

    /**
     * W1 队首、W3 fire、W2 协程写，共 3072 字节在队；剩余容量 1024。
     * 捕获证明 W2 已接纳后 W3 才入队：账本顺序 W1/W2/W3。
     */
    CHECK(!side.conn->AsyncWrite(std::string(1024, 'q')));
    auto write = StartCo(target.Protect([conn = side.conn] {
        TcpConnectionHandle co_conn{conn};
        return co_conn.CoWrite(std::string(1024, 'y'), Until(3000ms));
    }));
    CHECK(registered.wait_for(5s) == std::future_status::ready);
    CHECK(!side.conn->AsyncWrite(std::string(1024, 'w')));

    /**
     * 真实背压：2048 字节在剩余 1024 时同步拒绝，且等待形式的同一探测
     * 在有限期限内超时、从未接纳 n=0。
     */
    CHECK(side.conn->AsyncWrite(std::string(2048, 'p')) == std::make_error_code(std::errc::no_buffer_space));
    auto probe_capture = bbt_net_test::ObserveRegistration(server, HookPoint::AfterWriteRegistered);
    auto probe = StartCo([&] {
        TcpConnectionHandle co_conn{side.conn};
        return co_conn.CoWrite(std::string(2048, 'p'), Until(300ms));
    });
    CHECK(probe_capture.wait_for(5s) == std::future_status::ready);
    const auto probe_report = Take(probe);
    CHECK(std::get<0>(probe_report) == 0);
    CHECK(std::get<1>(probe_report) == std::make_error_code(std::errc::timed_out));

    /**
     * 队首 A 仍被挡（线网关闭）时撤销非队首 W2（全部未发）。
     */
    target.RequestCancel();
    const auto report = Take(write);
    CHECK(std::get<0>(report) == 0);
    CHECK(std::get<1>(report) == std::make_error_code(std::errc::operation_canceled));

    /* 每轮阻住队首，等待已接纳的 512 字节写撤销；OnWrite 区分撤销与未接纳超时。 */
    constexpr int kTightRounds = 12;
    for (int round = 0; round < kTightRounds; ++round) {
        auto tight = StartCo([&] {
            TcpConnectionHandle co_conn{side.conn};
            return co_conn.CoWrite(std::string(512, 't'), Until(30ms));
        });
        const auto tight_report = Take(tight);
        CHECK(std::get<0>(tight_report) == 0);
        CHECK(std::get<1>(tight_report) == std::make_error_code(std::errc::timed_out));
        CHECK(WaitUntil(
            [&] {
                std::lock_guard<std::mutex> lock(handler->mutex);
                return handler->writes.size() == static_cast<std::size_t>(round + 2) && handler->writes.back().sent == 0
                       && handler->writes.back().error == std::errc::timed_out;
            },
            3000ms));
    }

    /**
     * 撤销不进入 Settling：连接保持 Open、无持久写错误。
     */
    CHECK(side.conn->WriteAcceptance() == AcceptanceState::Open);
    CHECK(!side.conn->LastWriteError());

    const std::string head(1024, 'q'), survivor(1024, 'w'), refill(2048, 'r'), waiting(512, 's');
    CHECK(g_wire_bytes.load() == 0);

    /**
     * 队首未动，撤销后的完整 2048 字节立即可用。
     */
    CHECK(!side.conn->AsyncWrite(refill));
    CHECK(side.conn->AsyncWrite(waiting) == std::errc::no_buffer_space);
    auto capacity_wait = bbt_net_test::ObserveRegistration(server, HookPoint::AfterWriteRegistered);
    auto waiter =
        StartCo([conn = side.conn, waiting] { return TcpConnectionHandle{conn}.CoWrite(waiting, Until(5000ms)); });
    CHECK(capacity_wait.wait_for(5s) == std::future_status::ready);
    CHECK(waiter.wait_for(0ms) == std::future_status::timeout);
    CHECK(g_wire_bytes.load() == 0);

    /* 只腾一个字节，同步接纳标记。FIFO 上标记先于早已登记的 512 字节写，区分容量等待与发送等待。 */
    const std::string marker = "!";
    const std::string expected = head + survivor + refill + marker + waiting;
    gate.Open(marker.size());
    std::string acc;
    CHECK(WaitPeerBytes(side.peer, acc, marker.size(), 5000ms));
    CHECK(acc == head.substr(0, marker.size()));
    CHECK(!side.conn->AsyncWrite(marker));
    CHECK(waiter.wait_for(0ms) == std::future_status::timeout);
    gate.Open();
    const auto [sent, error] = Take(waiter);
    CHECK(sent == waiting.size() && !error);
    CHECK(WaitPeerBytes(side.peer, acc, expected.size(), 5000ms));
    CHECK(acc == expected);

    /* 五笔成功写逐笔核对发送长度；另有一笔中段撤销、十二笔超时撤销。 */
    const std::size_t successful_sizes[] = {head.size(), survivor.size(), refill.size(), marker.size(), waiting.size()};
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->writes.size() >= std::size(successful_sizes) + 1 + kTightRounds;
        },
        5000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        CHECK(handler->writes.size() == std::size(successful_sizes) + 1 + kTightRounds);
        std::size_t full_ok = 0, revoke_cancel = 0, revoke_timeout = 0;
        for (const auto& result : handler->writes) {
            if (!result.error) {
                CHECK(full_ok < std::size(successful_sizes) && result.sent == successful_sizes[full_ok]);
                ++full_ok;
            }
            if (result.sent == 0 && result.error == std::make_error_code(std::errc::operation_canceled)) {
                ++revoke_cancel;
            }
            if (result.sent == 0 && result.error == std::make_error_code(std::errc::timed_out)) {
                ++revoke_timeout;
            }
        }
        CHECK(full_ok == std::size(successful_sizes));
        CHECK(revoke_cancel == 1);
        CHECK(revoke_timeout == kTightRounds);
    }

    runner.CloseAndJoin();
    CHECK(!runner.error);
    (void)side.peer.Close();

    /**
     * 直接检查待发载荷视图及可接纳字节，不从回调数推断底层内存分配。
     */
    OutboundQueue queue(head.size(), head.size() + waiting.size(), 1);
    CHECK(!queue.Append(head));
    for (int round = 0; round < kTightRounds; ++round) {
        CHECK(queue.CanAppend(waiting.size()) && !queue.CanAppend(waiting.size() + 1));
        CHECK(!queue.Append(waiting));
        std::string_view views[2];
        CHECK(queue.TotalBytes() == head.size() + waiting.size() && !queue.CanAppend(1));
        CHECK(queue.GatherViews(views, 2) == 2 && views[0] == head && views[1] == waiting);
        queue.Erase(head.size(), waiting.size());
        CHECK(queue.TotalBytes() == head.size());
        CHECK(queue.GatherViews(views, 2) == 1 && views[0] == head);
    }
    std::cout << "co_write_queue_capacity full_reuse=2048 timeout_callbacks=12 capacity_wake_order=ok\n";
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

static int RunCases(int argc, char** argv)
{
    try {
        CHECK(argc == 2);
        const std::string test = argv[1];
        if (test == "full") {
            CoWriteFull();
        } else if (test == "partial") {
            CoWritePartial();
        } else if (test == "capacity_zero") {
            CoWriteCapacityZero();
        } else if (test == "revoke_interleaved") {
            CoWriteRevokeInterleaved();
        } else if (test == "async_prefix_revoke") {
            CoWriteAsyncPrefixRevoke();
        } else if (test == "order_after_mid_revoke") {
            CoWriteOrderAfterMidRevoke();
        } else if (test == "after_close") {
            CoWriteAfterClose();
        } else if (test == "zero_len") {
            CoWriteZeroLen();
        } else if (test == "onwrite_once") {
            CoWriteOnWriteOnce();
        } else if (test == "queue_capacity") {
            CoWriteQueueCapacity();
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
