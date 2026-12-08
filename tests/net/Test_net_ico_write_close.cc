
/**
 * IConnection 成员写/关闭观察聚焦验证（契约行为，不是“跑过”）。
 *
 * 单 Connection 实体收敛后的真实使用形态：fixture（ConnectionTestAccess::Make，
 * 无 owner，写永不推进）只做「接纳即拒绝/终态投影」类用例；需要推进的写全部走
 * 真实 loopback TCP——server raw handler 交付 OnWrite 终态（每 op 恰一次）、
 * 以选中 fd 的发送预算和等待登记钩子建立在途窗口，对端独立读取验证载荷。
 *
 * 覆盖：
 * member_write_done 成员 Write 完成后返回真实前缀与空错
 * async_write_fire AsyncWrite 只返回接纳错误，FIFO 与终态通知保持
 * write_unsubmitted_timeout 容量等待超时未提交
 * write_accepted_timeout 已接纳超时撤销未发部分，raw 终态恰一次携带错误
 * write_accepted_cancel 已接纳等待被协程取消，撤销未发部分
 * op_wait_partial_error 部分发送后错误结算 error+真实前缀
 * write_zero_len 零长写立即完成且恰一次终态
 * close_default_reason 默认空 reason 关闭：未发完写以非空错误结算，reason 不冒充成功
 * facade_released_op_queryable 等待引用退出后 op 终态仍恰一次交付
 * waitclosed_driver_failed driver Failed 唤醒 WaitClosed，不伪调 OnClose
 * waitclosed_late_no_miss 已关闭后 WaitClosed 立即成功（晚到不丢）
 * status_projection valid/read_eof/write/closed/released 采样
 */
#include "CancelTarget.hpp"
#include "SendBudgetGate.hpp"

#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <execinfo.h>
#include <filesystem>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/Define.hpp>

using namespace bbt::infra::net;
using namespace std::chrono_literals;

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
        "net.ico");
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

    EngineRunner(Engine& target, EngineConfig config)
        : engine(target)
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

/**
 * raw 接收者：保存首条交付连接的共享引用，并按 op 记录 OnWrite 终态
 * （每 op 恰一次）与 OnClose。写完成没有第二通道，全部断言以本记录为准。
 */
struct StoreHandler : RawHandler {
    struct WriteOutcome {
        std::uint64_t operation{0};
        std::size_t sent{0};
        std::error_code error;
    };

    std::atomic<int> accepted{0};
    std::atomic<int> closed{0};
    std::mutex mutex;
    std::shared_ptr<Connection> stored;
    std::vector<WriteOutcome> writes;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (!stored) {
            stored = std::move(connection);
        }
        accepted.fetch_add(1);
    }

    void OnWrite(std::shared_ptr<Connection>, WriteResult result) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        writes.push_back({result.operation, result.sent, result.error});
    }

    bool closed_before_release{false};
    std::error_code callback_reason;
    std::size_t writes_at_close{0};

    /* Installed before Engine::Run; the callback holds physical release here. */
    std::shared_future<void> resume_close;

    void OnClose(std::shared_ptr<Connection> connection, std::error_code reason) override
    {
        closed_before_release = connection->Closed() && !connection->Released();
        callback_reason = reason;
        writes_at_close = WriteCount();
        closed.fetch_add(1);
        if (resume_close.valid())
            resume_close.wait();
    }

    std::shared_ptr<Connection> Held()
    {
        std::lock_guard<std::mutex> lock(mutex);
        return stored;
    }

    std::vector<WriteOutcome> Writes()
    {
        std::lock_guard<std::mutex> lock(mutex);
        return writes;
    }

    std::size_t WriteCount()
    {
        std::lock_guard<std::mutex> lock(mutex);
        return writes.size();
    }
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
 * 无 owner 的 fixture：写永不推进（接纳即在途，终态不派发），用于只验证
 * 接纳判定/终态投影的用例。读取输入经真实 fd 的同一 recv 事务入库。
 */
static TcpConnectionHandle FixtureOf(const std::shared_ptr<Connection>& connection)
{
    return TcpConnectionHandle(connection);
}

struct RealLink {
    std::shared_ptr<StoreHandler> handler = std::make_shared<StoreHandler>();
    Engine server{handler};
    NativeSocket peer;
    std::shared_ptr<Connection> raw;
    TcpConnectionHandle conn;

    /**
     * Idle 时预装登记钩子。
     */
    RealLink() { EngineTestAccess::ClearConnectInjection(server); }

    int ServerFd()
    {
        const int fd = EngineTestAccess::FirstConnectionFd(server);
        CHECK(fd >= 0);
        return fd;
    }
};

static void ConnectRealLink(RealLink& link)
{
    CHECK(WaitUntil([&] { return link.server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!link.server.LocalAddresses(addresses));
    link.peer = ConnectClient(addresses[0]);
    CHECK(WaitUntil([&] { return link.handler->accepted.load() >= 1; }, 3000ms));
    link.raw = link.handler->Held();
    CHECK(link.raw);
    link.conn = TcpConnectionHandle(link.raw);
}

/**
 * 读取 peer 侧已到达字节；内核吸收量由真实 socket 决定，读到的内容必须
 * 与提交顺序一致（FIFO 的端到端证据）。
 */
static std::string DrainPeer(int fd, std::size_t limit = 1 << 20)
{
    std::string out;
    char chunk[4096];
    while (out.size() < limit) {
        const ssize_t got = ::recv(fd, chunk, sizeof(chunk), MSG_DONTWAIT);
        if (got <= 0) {
            break;
        }
        out.append(chunk, static_cast<std::size_t>(got));
    }
    return out;
}

static void ExpectWire(RealLink& link, const std::string& expected)
{
    std::string received;
    CHECK(WaitUntil(
        [&] {
            received += DrainPeer(link.peer.Fd());
            return received.size() >= expected.size();
        },
        3000ms));
    CHECK(received == expected);
    CHECK(g_wire_bytes.load() == expected.size());
}

using bbt_net_test::ObserveRegistration;

static void MemberWriteDone()
{
    StartRuntime(2);
    RealLink link;
    EngineRunner runner(link.server, ServerConfig(Loopback(0)));
    ConnectRealLink(link);
    WireGate gate(link.ServerFd(), 0);
    auto registered = ObserveRegistration(link.server, HookPoint::AfterWriteRegistered);
    const std::string payload(32 * 1024, 'w');
    auto task = Task([&] {
        const auto [sent, error] = link.conn.CoWrite(payload, Until(4000ms));
        CHECK(sent == payload.size() && !error);
    });
    CHECK(registered.wait_for(3s) == std::future_status::ready);
    CHECK(task.wait_for(0ms) == std::future_status::timeout);
    gate.Open();
    Get(task);
    ExpectWire(link, payload);
    CHECK(WaitUntil([&] { return link.handler->WriteCount() == 1; }, 3000ms));
    const auto writes = link.handler->Writes();
    CHECK(writes.size() == 1 && writes[0].sent == payload.size() && !writes[0].error);
    CHECK(!link.conn.Close({}, make_error_code(NetErrc::Closed)));
    CHECK(WaitUntil([&] { return link.handler->closed.load() == 1; }, 3000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
}

static void AsyncWriteFire()
{
    static_assert(std::is_same_v<decltype(std::declval<TcpConnectionHandle&>().AsyncWrite("")), std::error_code>);
    static_assert(std::is_same_v<decltype(std::declval<Connection&>().AsyncWrite("")), std::error_code>);
    StartRuntime(2);

    /**
     * 容量拒绝在 fixture 上确定性验证：outbound 恰容纳两笔，第三笔零接纳，
     * 连接不被拒绝错误影响。
     */
    {
        auto fixture = ConnectionTestAccess::Make(2, 4096, 128, 4, nullptr);
        auto conn = FixtureOf(fixture);
        CHECK(!conn.AsyncWrite(std::string(64, 'a')));
        CHECK(!conn.AsyncWrite(std::string(64, 'b')));
        CHECK(conn.AsyncWrite("c") == std::make_error_code(std::errc::no_buffer_space));
        CHECK(conn.Status().write == AcceptanceState::Open);
    }

    /*
     * fire 不等待完成：AsyncWrite 返回时终态未交付，但提交即入账——
     * 真实 loopback 上 peer 按提交序收到两笔字节，raw 终态恰一次且同序。
     */
    RealLink link;
    EngineRunner runner(link.server, ServerConfig(Loopback(0), 1));
    ConnectRealLink(link);
    WireGate gate(link.ServerFd(), 0);
    CHECK(!link.conn.AsyncWrite(std::string(64, 'a')));
    CHECK(!link.conn.AsyncWrite(std::string(64, 'b')));
    CHECK(link.handler->WriteCount() == 0);
    gate.Open();
    const std::string expect = std::string(64, 'a') + std::string(64, 'b');
    CHECK(WaitUntil([&] { return link.handler->WriteCount() == 2; }, 3000ms));
    ExpectWire(link, expect);
    const auto writes = link.handler->Writes();
    CHECK(writes.size() == 2);
    CHECK(writes[0].operation != writes[1].operation);
    CHECK(writes[0].sent == 64 && writes[1].sent == 64);
    CHECK(!writes[0].error && !writes[1].error);
    (void)link.conn.Close({}, make_error_code(NetErrc::Closed));
    CHECK(WaitUntil([&] { return link.conn.IsClosed(); }, 3000ms));
    CHECK(link.conn.AsyncWrite("x") == make_error_code(NetErrc::Closed));
    CHECK(TcpConnectionHandle{}.AsyncWrite("x") == make_error_code(NetErrc::Closed));
    (void)link.peer.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "async_write_fire immediate_accept=ok fifo=ok reject=error\n";
}

static void WriteUnsubmittedTimeout()
{
    StartRuntime(1);

    /*
     * fixture（无 owner，写永不推进）：两笔占满 outbound 后容量等待永不
     * 释放，Write 在容量等待上超时、零提交。区别真实 sendmsg 背压：
     * 这里内核根本不参与，容量释放不可能的判定不依赖时序。
     */
    auto hooks = std::make_shared<TestHooks>();
    std::atomic<bool> registered{false};
    hooks->Arm(HookPoint::AfterWriteRegistered, [&] { registered = true; }, true);
    auto fixture = ConnectionTestAccess::Make(3, 4096, 128, 4, hooks);
    auto conn = FixtureOf(fixture);
    CHECK(!conn.AsyncWrite(std::string(64, 'a')));
    CHECK(!conn.AsyncWrite(std::string(64, 'b')));
    std::atomic<int> result{-1};
    auto task = Task([&] {
        auto report = conn.CoWrite(std::string(1, 'c'), Until(30ms));
        if (std::get<1>(report) == std::make_error_code(std::errc::timed_out) && std::get<0>(report) == 0) {
            result.store(0);
        } else {
            result.store(1);
        }
    });
    Get(task);
    CHECK(registered.load());
    CHECK(result.load() == 0);

    /**
     * 超时后容量占用未变：再写仍只能等待超时（零提交持续成立），
     * 连接本身未被超时破坏。
     */
    CHECK(conn.Status().write == AcceptanceState::Open);
    CHECK(conn.AsyncWrite(std::string(1, 'd')) == std::make_error_code(std::errc::no_buffer_space));
    CHECK(!conn.AsyncWrite(""));
    std::cout << "write_unsubmitted_timeout rejected=no_op\n";
}

/**
 * 被撤销的写先产生终态，队首仍未发送。两笔的 operation 标识按接纳而非回调顺序检查。
 */
static void ExpectRevokedBehindHead(RealLink& link, WireGate& gate, const std::string& head, std::error_code error)
{
    CHECK(WaitUntil([&] { return link.handler->WriteCount() == 1; }, 3000ms));
    const auto revoked = link.handler->Writes().front();
    CHECK(revoked.operation != 0 && revoked.sent == 0 && revoked.error == error);
    CHECK(g_wire_bytes.load() == 0);
    gate.Open();
    CHECK(WaitUntil([&] { return link.handler->WriteCount() == 2; }, 3000ms));
    ExpectWire(link, head);
    const auto writes = link.handler->Writes();
    CHECK(writes.size() == 2 && writes.back().operation != revoked.operation);
    CHECK(writes.back().sent == head.size() && !writes.back().error);
}

static void CheckAcceptedRevocation(bool cancel)
{
    StartRuntime(2);
    RealLink link;
    EngineRunner runner(link.server, ServerConfig(Loopback(0)));
    ConnectRealLink(link);
    WireGate gate(link.ServerFd(), 0);
    const std::string head(32 * 1024, 'w');
    CHECK(!link.conn.AsyncWrite(head));
    auto registered = ObserveRegistration(link.server, HookPoint::AfterWriteRegistered);
    const auto expected = std::make_error_code(cancel ? std::errc::operation_canceled : std::errc::timed_out);
    bbt_net_test::CancelTarget target;
    auto run = [conn = link.conn, cancel, expected]() mutable {
        const auto [sent, error] = conn.CoWrite(std::string(8, 'd'), Until(cancel ? 4000ms : 100ms));
        CHECK(sent == 0 && error == expected);
    };
    auto task = cancel ? Task(target.Protect(run)) : Task(run);
    CHECK(registered.wait_for(3s) == std::future_status::ready);
    if (cancel) {
        CHECK(task.wait_for(0ms) == std::future_status::timeout);
        target.RequestCancel();
    }
    Get(task);
    ExpectRevokedBehindHead(link, gate, head, expected);
    CHECK(!link.conn.Close({}, make_error_code(NetErrc::Closed)));
    runner.CloseAndJoin();
    CHECK(!runner.error);
}

static void OpWaitPartialError()
{
    StartRuntime(2);
    RealLink link;
    EngineRunner runner(link.server, ServerConfig(Loopback(0)));
    ConnectRealLink(link);
    WireGate gate(link.ServerFd(), 0);
    auto registered = ObserveRegistration(link.server, HookPoint::AfterWriteRegistered);
    const std::string payload(64, 'p');
    std::tuple<std::size_t, std::error_code> report;
    auto task = Task([&] { report = link.conn.CoWrite(payload, Until(4000ms)); });
    CHECK(registered.wait_for(3s) == std::future_status::ready);
    gate.Open(8);
    ExpectWire(link, payload.substr(0, 8));
    CHECK(task.wait_for(0ms) == std::future_status::timeout);

    /* 先由读侧观察到 RST，下一次真实 sendmsg 才确定是 EPIPE，而不是尚未取走的 ECONNRESET。 */
    linger abort_close{1, 0};
    CHECK(::setsockopt(link.peer.Fd(), SOL_SOCKET, SO_LINGER, &abort_close, sizeof(abort_close)) == 0);
    CHECK(!link.peer.Close());
    CHECK(WaitUntil([&] { return link.raw->ReadError() == std::errc::connection_reset; }, 3000ms));
    gate.Open();
    Get(task);
    const auto [sent, error] = report;
    CHECK(sent == 8 && error == std::errc::broken_pipe);
    CHECK(WaitUntil([&] { return link.handler->WriteCount() == 1; }, 3000ms));
    const auto writes = link.handler->Writes();
    CHECK(writes.size() == 1 && writes[0].operation != 0 && writes[0].sent == sent && writes[0].error == error);
    CHECK(!link.conn.AsyncWrite("z"));
    CHECK(!link.conn.Close({}, make_error_code(NetErrc::Closed)));
    runner.CloseAndJoin();
    CHECK(!runner.error);
}

static void WriteZeroLen()
{
    StartRuntime(2);

    /**
     * 零长写提交即完成：fixture 上 immediate 语义（无 owner 介入就已入账）。
     */
    {
        auto fixture = ConnectionTestAccess::Make(7, 4096, 4096, 8, nullptr);
        auto conn = FixtureOf(fixture);
        CHECK(!conn.AsyncWrite(""));
        std::atomic<int> immediate{-1};
        auto task = Task([&] {
            auto report = conn.CoWrite("", Until(500ms));
            if (!std::get<1>(report) && std::get<0>(report) == 0) {
                immediate.store(0);
            } else {
                immediate.store(1);
            }
        });
        Get(task);
        CHECK(immediate.load() == 0);
    }

    /* 真实连接上终态仍走 owner 统一出口：raw OnWrite 恰一次、sent=0、空错误。 */
    RealLink link;
    EngineRunner runner(link.server, ServerConfig(Loopback(0), 1));
    ConnectRealLink(link);
    CHECK(!link.conn.AsyncWrite(""));
    CHECK(WaitUntil([&] { return link.handler->WriteCount() == 1; }, 3000ms));
    const auto writes = link.handler->Writes();
    CHECK(writes.size() == 1);
    CHECK(writes[0].sent == 0 && !writes[0].error);
    (void)link.conn.Close({}, make_error_code(NetErrc::Closed));
    (void)link.peer.Close();
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "write_zero_len done_immediate=ok onwrite_once=ok\n";
}

static void CloseDefaultReason()
{
    StartRuntime(2);
    const auto reset = std::error_code(ECONNRESET, std::system_category());
    for (const auto first : {std::error_code{}, reset}) {
        RealLink link;
        std::promise<void> resume;
        link.handler->resume_close = resume.get_future().share();
        EngineRunner runner(link.server, ServerConfig(Loopback(0)));

        /* Destroy the release promise before the runner joins, also on assertion failure. */
        auto release = std::move(resume);
        ConnectRealLink(link);
        WireGate gate(link.ServerFd(), 0);
        CHECK(!link.conn.AsyncWrite(std::string(64, 'u')));
        auto registered = ObserveRegistration(link.server, HookPoint::AfterCloseRegistered);
        auto waiter = Task(
            [conn = link.conn]() mutable { CHECK(!conn.Close(ConnectionCloseOptions::ObserveClosed(Until(4000ms)))); });
        CHECK(registered.wait_for(3s) == std::future_status::ready);
        CHECK(!link.conn.IsClosed() && !link.conn.IsReleased());
        auto request = Task([conn = link.conn, first]() mutable {
            CHECK(!conn.Close(ConnectionCloseOptions::WaitClosed(Until(3000ms)), first));
        });
        Get(request);
        Get(waiter);
        CHECK(WaitUntil([&] { return link.handler->closed.load() == 1; }, 3000ms));
        CHECK(link.conn.IsClosed() && !link.conn.IsReleased());
        auto physical = Task([conn = link.conn]() mutable {
            bbt::infra::CloseOptions options;
            options.wait_release = true;
            options.deadline = Until(30ms).deadline;
            CHECK(conn.Close(options) == std::errc::timed_out);
        });
        Get(physical);
        CHECK(!link.conn.IsReleased());
        CHECK(!link.conn.Close({}, std::make_error_code(std::errc::permission_denied)));
        CHECK(link.conn.Status().closed && link.conn.Status().close_reason == first);
        release.set_value();
        CHECK(WaitUntil([&] { return link.conn.IsReleased(); }, 3000ms));
        runner.CloseAndJoin();
        CHECK(!runner.error);
        const auto writes = link.handler->Writes();
        CHECK(writes.size() == 1 && writes[0].sent == 0);
        CHECK(writes[0].error == (first ? first : std::make_error_code(std::errc::operation_canceled)));
        CHECK(link.handler->closed.load() == 1 && link.handler->closed_before_release);
        CHECK(link.handler->writes_at_close == 1 && link.handler->callback_reason == first);
    }
}

static void FacadeReleasedOpQueryable()
{
    StartRuntime(2);
    RealLink link;
    EngineRunner runner(link.server, ServerConfig(Loopback(0)));
    ConnectRealLink(link);
    WireGate gate(link.ServerFd(), 0);
    const std::string head(32 * 1024, 'w');
    CHECK(!link.conn.AsyncWrite(head));

    /**
     * 测试线程只保留 raw，用于在写 facade 析构后查询终态。
     */
    link.conn = {};
    auto registered = ObserveRegistration(link.server, HookPoint::AfterWriteRegistered);
    auto submitted = Task([raw = link.raw] {
        TcpConnectionHandle facade(raw);
        const auto [sent, error] = facade.CoWrite(std::string(16, 'f'), Until(100ms));
        CHECK(sent == 0 && error == std::errc::timed_out);
    });
    CHECK(registered.wait_for(3s) == std::future_status::ready);
    Get(submitted);
    CHECK(!link.conn.Valid());
    ExpectRevokedBehindHead(link, gate, head, std::make_error_code(std::errc::timed_out));
    CHECK(!link.raw->Close({}, make_error_code(NetErrc::Closed)));
    runner.CloseAndJoin();
    CHECK(!runner.error);
}

static void WaitClosedDriverFailed()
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
    CHECK(WaitUntil([&] { return handler->accepted.load() >= 1; }, 3000ms));
    auto raw = handler->Held();
    CHECK(raw);
    TcpConnectionHandle conn(raw);
    std::atomic<int> armed{0};
    EngineTestAccess::ArmHook(engine, HookPoint::AfterCloseRegistered, [&] { armed.fetch_add(1); });
    std::atomic<int> result{-1};
    auto task = Task([&] {
        const auto error = conn.Close(ConnectionCloseOptions::ObserveClosed(Until(4000ms)));
        result.store(error ? 1 : 0);
    });

    /**
     * 真实屏障：WaitClosed 已在 close hub 登记后才注入 driver Failed；
     * Failed 走控制域 CancelControl→PublishClose，唤醒等待但不伪调 OnClose。
     */
    CHECK(WaitUntil([&] { return armed.load() >= 1; }, 3000ms));
    EngineTestAccess::ArmHook(engine, HookPoint::AfterCloseRegistered, {});
    CHECK(!EngineTestAccess::InjectDriverFailure(engine));
    Get(task);
    CHECK(result.load() == 0);
    CHECK(conn.Status().closed);

    /**
     * Failed 路径不伪调 owner 回调
     */
    CHECK(handler->closed.load() == 0);
    CHECK(runner.WaitForReturn(5000ms));
    CHECK(engine.LastError());
    CHECK(!client.Close());
    runner.CloseAndJoin();
    std::cout << "waitclosed_driver_failed woke=closed no_pseudo_onclose=ok\n";
}

static void WaitClosedLateNoMiss()
{
    StartRuntime(1);
    auto fixture = ConnectionTestAccess::Make(11, 4096, 4096, 8, nullptr);
    auto conn = FixtureOf(fixture);
    (void)conn.Close({}, std::error_code(ECONNRESET, std::system_category()));
    CHECK(conn.Status().closed);

    /**
     * 已发布后晚到的 WaitClosed 直接成功（谓词复查，不依赖 Notify 留存）。
     */
    std::atomic<int> result{-1};
    auto task = Task([&] {
        const auto error = conn.Close(ConnectionCloseOptions::ObserveClosed(Until(500ms)));
        result.store(error ? 1 : 0);
    });
    Get(task);
    CHECK(result.load() == 0);
    CHECK(conn.Status().close_reason == std::error_code(ECONNRESET, std::system_category()));
    std::cout << "waitclosed_late_no_miss immediate=ok\n";
}

static void StatusProjection()
{

    /**
     * 无效视图：全部终态投影默认为关闭/已释放。
     */
    {
        TcpConnectionHandle invalid;
        const auto status = invalid.Status();
        CHECK(!status.valid && status.closed && status.released && status.read_eof);
        CHECK(status.write == AcceptanceState::Closed);
        CHECK(!invalid.Valid() && invalid.IsClosed() && invalid.IsReleased());
    }

    /**
     * fixture 连接无 owner、无 socket 责任：released=true 从创建起为真，
     * 与 closed=false 可合法共存（ReclaimRecord(true) 同一真源）。
     */
    {
        auto fixture = ConnectionTestAccess::Make(12, 4096, 4096, 8, nullptr);
        auto conn = FixtureOf(fixture);
        auto status = conn.Status();
        CHECK(status.valid && !status.closed && !status.read_eof);
        CHECK(status.write == AcceptanceState::Open);
        CHECK(status.readable_bytes == 0 && !status.read_error);
        CHECK(status.released);
        CHECK(conn.Valid() && !conn.IsClosed() && conn.IsReleased());
        CHECK(conn.Raw() == fixture);
        (void)conn.Close({}, {});
        status = conn.Status();
        CHECK(status.closed && status.released);
        CHECK(status.write == AcceptanceState::Closed);
    }
    std::cout << "status_projection invalid=terminal open=sampled closed+released=ok\n";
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
        if (test == "member_write_done") {
            MemberWriteDone();
        } else if (test == "async_write_fire") {
            AsyncWriteFire();
        } else if (test == "write_unsubmitted_timeout") {
            WriteUnsubmittedTimeout();
        } else if (test == "write_accepted_timeout") {
            CheckAcceptedRevocation(false);
        } else if (test == "write_accepted_cancel") {
            CheckAcceptedRevocation(true);
        } else if (test == "op_wait_partial_error") {
            OpWaitPartialError();
        } else if (test == "write_zero_len") {
            WriteZeroLen();
        } else if (test == "close_default_reason") {
            CloseDefaultReason();
        } else if (test == "facade_released_op_queryable") {
            FacadeReleasedOpQueryable();
        } else if (test == "waitclosed_driver_failed") {
            WaitClosedDriverFailed();
        } else if (test == "waitclosed_late_no_miss") {
            WaitClosedLateNoMiss();
        } else if (test == "status_projection") {
            StatusProjection();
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
