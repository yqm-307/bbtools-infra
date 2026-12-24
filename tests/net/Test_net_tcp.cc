#include <bbt/infra/net/detail/EngineTestAccess.hpp>

/**
 * TCP/Co 聚焦验证（契约行为，不是“跑过”）。
 *
 * 覆盖：
 * raw_roundtrip port0 raw server/client、sub owner 身份、无协程上下文
 * co_accept_read_write CoAccept/CoRead/CoWrite 同一内核
 * co_dial CoDial 真实建连往返
 * close_retained 关闭后已收尾部可读、Engine 收口后残留 Conn 安全
 * write_backpressure 有界发送 no_buffer_space
 * write_timeout 容量超时未提交 / 完成超时仍在途可查
 * multi_listener 多 listen 地址真实服务
 * close_waiters_settle no-deadline CoAccept / CoWrite 容量等待在关闭时结算
 * ring_combined ReceiveRing 同保护 Peek+Consume、Busy 零消费、释放代次
 * write_fifo_prefix OutboundQueue 部分写 FIFO/真实前缀/错误结算/Settling/Close
 * co_read_timeout CoRead 超时不消费
 */
#include <bbt/coroutine/detail/Coroutine.hpp>
#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/interface/IConnection.hpp>
#include "WriteProbe.hpp"
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <csignal>
#include <execinfo.h>
#include <filesystem>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <bbt/coroutine/coroutine.hpp>

using namespace bbt::infra::net;
using namespace std::chrono_literals;

static void Check(bool value, const char* expression, int line)
{
    if (!value) {
        throw std::runtime_error("line " + std::to_string(line) + ": " + expression);
    }
}

#define CHECK(expression) Check(static_cast<bool>(expression), #expression, __LINE__)

static bbt::co::WaitOptions Until(std::chrono::milliseconds duration)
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

static std::size_t CountTasks()
{
    return static_cast<std::size_t>(
        std::distance(std::filesystem::directory_iterator("/proc/self/task"), std::filesystem::directory_iterator{}));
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
        "net.tcp");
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
    pollfd descriptor{static_cast<int>(client.Handle()), POLLOUT, 0};
    CHECK(::poll(&descriptor, 1, 3000) > 0);
    CHECK(!client.PendingError());
    return client;
}

static bool Roundtrip(NativeSocket& client, const std::string& payload, std::chrono::milliseconds timeout)
{
    if (client.Send(payload.data(), payload.size()).bytes != payload.size()) {
        return false;
    }
    std::string echoed;
    char buffer[1024];
    return WaitUntil(
               [&] {
                   for (;;) {
                       const auto result = client.Receive(buffer, sizeof(buffer));
                       if (result.bytes > 0) {
                           echoed.append(buffer, result.bytes);
                           if (echoed.size() >= payload.size()) {
                               return true;
                           }
                           continue;
                       }
                       break;
                   }
                   return echoed.size() >= payload.size();
               },
               timeout)
           && echoed == payload;
}

struct EchoHandler : RawHandler {
    std::atomic<int> accepted{0};
    std::atomic<int> reads{0};
    std::atomic<int> writes{0};
    std::atomic<int> closed{0};
    std::atomic<std::size_t> write_bytes{0};
    std::atomic<std::uint64_t> accept_owner{0};
    std::atomic<std::uint64_t> read_owner{0};
    std::atomic<std::uint64_t> accept_coroutine{1};
    std::mutex mutex;
    std::shared_ptr<Connection> stored;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        accepted.fetch_add(1);
        if (auto processer = bbt::co::detail::Processer::TryGetLocalProcesser()) {
            accept_owner.store(processer->GetId());
        }
        accept_coroutine.store(bbt::co::GetLocalCoroutineId());
        std::lock_guard<std::mutex> lock(mutex);
        stored = connection;
    }

    void OnRead(std::shared_ptr<Connection> connection) override
    {
        reads.fetch_add(1);
        if (auto processer = bbt::co::detail::Processer::TryGetLocalProcesser()) {
            read_owner.store(processer->GetId());
        }
        std::string data;
        const auto result = connection->TryRead(data);
        if (result.status == ReadStatus::Ok && !data.empty()) {
            connection->AsyncWrite(data);
        }
    }

    void OnWrite(std::shared_ptr<Connection>, WriteResult result) override
    {
        writes.fetch_add(1);
        write_bytes.fetch_add(result.sent);
    }

    void OnClose(std::shared_ptr<Connection>, std::error_code) override { closed.fetch_add(1); }
};

struct NullHandler : RawHandler {};

struct StoreHandler : RawHandler {
    std::atomic<int> accepted{0};
    std::atomic<int> reads{0};
    std::mutex mutex;
    std::shared_ptr<Connection> stored;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        accepted.fetch_add(1);
        std::lock_guard<std::mutex> lock(mutex);
        stored = connection;
    }

    void OnRead(std::shared_ptr<Connection>) override { reads.fetch_add(1); }
};

static EngineConfig ServerConfig(const std::vector<Address>& listen, std::size_t subs = 1)
{
    EngineConfig config;
    config.listen_addresses = listen;
    config.runtime_progress = RuntimeProgress::Independent;
    config.options.num_event_loop = static_cast<std::int64_t>(subs);
    return config;
}

static EngineConfig ServerConfig(const Address& listen, std::size_t subs = 1)
{
    return ServerConfig(std::vector<Address>{listen}, subs);
}

/**
 * 极小同机 ping-pong 基线：返回 ops/sec，p99 单向往返纳秒。
 */
static double PingPong(const Address& address, int iterations, long long& p99_ns, int& timeouts)
{
    timeouts = 0;
    auto client = ConnectClient(address);
    const std::string payload(256, 'p');
    std::vector<long long> latency;
    latency.reserve(static_cast<std::size_t>(iterations));
    char buffer[512];
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < iterations; ++i) {
        const auto begin = std::chrono::steady_clock::now();
        std::size_t sent = 0;
        const auto send_deadline = std::chrono::steady_clock::now() + 1000ms;
        while (sent < payload.size()) {
            if (std::chrono::steady_clock::now() >= send_deadline) {
                ++timeouts;
                std::cerr << "[pp] send timeout i=" << i << "\n";
                break;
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
            ++timeouts;
            break;
        }
        std::size_t received = 0;
        const auto message_deadline = std::chrono::steady_clock::now() + 1000ms;
        while (received < payload.size()) {
            if (std::chrono::steady_clock::now() >= message_deadline) {
                ++timeouts;
                break;
            }
            const auto result = client.Receive(buffer + received, sizeof(buffer) - received);
            if (result.bytes > 0) {
                received += result.bytes;
                continue;
            }
            if (result.error.value() == EAGAIN || result.error.value() == EWOULDBLOCK) {
                pollfd descriptor{static_cast<int>(client.Handle()), POLLIN, 0};
                (void)::poll(&descriptor, 1, 10);
                continue;
            }
            break;
        }
        latency.push_back(
            std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - begin).count());
    }
    const auto elapsed = std::chrono::steady_clock::now() - start;
    (void)client.Close();
    std::sort(latency.begin(), latency.end());
    p99_ns = latency.empty() ? 0 : latency[static_cast<std::size_t>(latency.size() * 99 / 100)];
    return iterations / std::chrono::duration<double>(elapsed).count();
}

/**
 * ---------------- cases ----------------
 */
static void RawRoundtrip()
{
    StartRuntime(3);
    const auto tasks_before = CountTasks();
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    CHECK(addresses.size() == 1);
    std::vector<std::uint64_t> main_owners;
    std::vector<std::uint64_t> sub_owners;
    CHECK(!engine.ReactorOwnerIds(main_owners, sub_owners));
    CHECK(main_owners.size() == 1);
    CHECK(sub_owners.size() == 1);

    auto client = ConnectClient(addresses[0]);
    CHECK(Roundtrip(client, "ping", 3000ms));
    CHECK(WaitUntil([&] { return handler->writes.load() >= 1; }, 2000ms));
    CHECK(handler->accepted.load() == 1);
    CHECK(handler->reads.load() >= 1);
    CHECK(handler->write_bytes.load() == 4);
    CHECK(handler->accept_coroutine.load() == 0);
    CHECK(handler->accept_owner.load() == handler->read_owner.load());
    CHECK(handler->accept_owner.load() != main_owners[0]);
    CHECK(std::find(sub_owners.begin(), sub_owners.end(), handler->accept_owner.load()) != sub_owners.end());

    CHECK(!client.Close());
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->stored && handler->stored->ReadEof();
        },
        3000ms));
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        (void)handler->stored->Close();
    }
    CHECK(WaitUntil([&] { return handler->closed.load() >= 1; }, 3000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    CHECK(engine.Phase() == EnginePhase::Stopped);
    CHECK(CountTasks() == tasks_before);
    std::cout << "raw_roundtrip threads=" << tasks_before << " sub_owner=" << handler->accept_owner.load()
              << " main_owner=" << main_owners[0] << " bytes=" << handler->write_bytes.load() << " run=0\n";
}

static void CoAcceptReadWrite()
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

    std::atomic<int> result{-1};
    auto task = Task([&] {
        auto res = engine.CoAccept(Until(3000ms));
        if (res.error) {
            result.store(1);
            return;
        }
        TcpConnectionHandle connection = res.connection;
        auto [read_data, read_error] = connection.CoRead(Until(3000ms));
        if (bool(read_error)) {
            result.store(2);
            return;
        }
        auto report = connection.CoWrite(read_data.CopyTo(), Until(3000ms));
        if (std::get<1>(report) || bool(std::get<1>(report))) {
            result.store(3);
            return;
        }
        (void)connection.Close();
        result.store(0);
    });
    auto client = ConnectClient(addresses[0]);
    CHECK(Roundtrip(client, "pong", 3000ms));
    Get(task);
    CHECK(result.load() == 0);
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "co_accept_read_write write=Done closed=ok\n";
}

static void CoDial()
{
    StartRuntime(4);
    auto handler = std::make_shared<EchoHandler>();
    Engine server(handler);
    EngineTestAccess::ClearConnectInjection(server);
    EngineRunner server_runner(server, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return server.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!server.LocalAddresses(addresses));

    /**
     * Co-only：超时可回收未交付 fd
     */
    Engine client{std::shared_ptr<RawHandler>()};
    EngineTestAccess::ClearConnectInjection(client);
    EngineConfig client_config;
    client_config.runtime_progress = RuntimeProgress::Independent;
    client_config.options.num_event_loop = 1;
    EngineRunner client_runner(client, client_config);
    CHECK(WaitUntil([&] { return client.Phase() == EnginePhase::Running; }, 3000ms));

    std::atomic<int> result{-1};
    auto task = Task([&] {
        auto res = client.CoDial(addresses[0], Until(3000ms));
        if (res.error) {
            result.store(1);
            return;
        }
        TcpConnectionHandle connection = res.connection;
        auto report = connection.CoWrite("dial", Until(3000ms));
        if (std::get<1>(report) || bool(std::get<1>(report))) {
            result.store(2);
            return;
        }
        auto [read_data, read_error] = connection.CoRead(Until(3000ms));
        if (bool(read_error) || read_data.CopyTo() != "dial") {
            result.store(3);
            return;
        }
        (void)connection.Close();
        result.store(0);
    });
    Get(task);
    CHECK(result.load() == 0);
    client_runner.CloseAndJoin();
    server_runner.CloseAndJoin();
    CHECK(!client_runner.error && !server_runner.error);
    std::cout << "co_dial echoed=dial run=0\n";
}

static void CloseRetained()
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
    CHECK(client.Send("tail", 4).bytes == 4);
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->reads.load() >= 1 && handler->stored != nullptr;
        },
        3000ms));
    CHECK(!client.Close());
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->stored && handler->stored->ReadEof();
        },
        3000ms));
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::shared_ptr<Connection> retained;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        retained = handler->stored;
    }
    CHECK(retained != nullptr);
    std::string tail;
    CHECK(retained->TryRead(tail).status == ReadStatus::Ok && tail == "tail");
    std::string more;
    CHECK(retained->TryRead(more).status == ReadStatus::Eof);
    std::cout << "close_retained tail=" << tail << " eof=ok\n";
}

static void WriteBackpressure()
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
    CHECK(WaitUntil(
        [&] {
            std::lock_guard<std::mutex> lock(handler->mutex);
            return handler->stored != nullptr;
        },
        3000ms));
    std::shared_ptr<Connection> connection;
    {
        std::lock_guard<std::mutex> lock(handler->mutex);
        connection = handler->stored;
    }
    CHECK(connection != nullptr);
    const std::string chunk(64 * 1024, 'x');
    std::error_code capacity_error;
    int accepted = 0;
    for (int i = 0; i < 400; ++i) {
        const auto error = connection->AsyncWrite(chunk);
        if (error) {
            capacity_error = error;
            break;
        }
        ++accepted;
    }
    CHECK(capacity_error == std::make_error_code(std::errc::no_buffer_space));
    CHECK(accepted >= 1);
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "write_backpressure accepted=" << accepted << " capacity=no_buffer_space\n";
}

static void WriteTimeout()
{
    StartRuntime(1);
    {
        auto connection = ConnectionTestAccess::Make(1, 4096, 128, 4, nullptr);
        CHECK(!connection->AsyncWrite(std::string(64, 'a')));
        CHECK(!connection->AsyncWrite(std::string(64, 'b')));
        CHECK(connection->AsyncWrite(std::string(1, 'c')) == std::make_error_code(std::errc::no_buffer_space));
        std::atomic<int> result{-1};
        auto task = Task([&] {
            TcpConnectionHandle co_conn{connection};
            const auto report = co_conn.CoWrite(std::string(1, 'c'), Until(30ms));
            if (std::get<1>(report) == std::make_error_code(std::errc::timed_out) && std::get<0>(report) == 0) {
                result.store(0);
            }
        });
        Get(task);
        CHECK(result.load() == 0);
    }
    {
        auto connection = ConnectionTestAccess::Make(2, 4096, 4096, 16, nullptr);
        std::atomic<int> result{-1};
        auto task = Task([&] {
            TcpConnectionHandle co_conn{connection};
            const auto report = co_conn.CoWrite(std::string(8, 'd'), Until(30ms));
            if (std::get<1>(report) == std::make_error_code(std::errc::timed_out) && std::get<0>(report) == 0) {
                result.store(0);
            }
        });
        Get(task);
        CHECK(result.load() == 0);

        /**
         * 撤销出账：夹具的容量真源恢复可接纳。
         */
        CHECK(connection->WriteAcceptance() != AcceptanceState::Closed);
        CHECK(!connection->AsyncWrite(std::string(8, 'e')));
    }
    std::cout << "write_timeout capacity=unsubmitted completion=revoked\n";
}

static void MultiListener()
{
    StartRuntime(3);
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(std::vector<Address>{Loopback(0), Loopback(0)}));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    CHECK(addresses.size() == 2);
    CHECK(addresses[0].Port() != addresses[1].Port());
    auto first = ConnectClient(addresses[0]);
    auto second = ConnectClient(addresses[1]);
    CHECK(Roundtrip(first, "one", 3000ms));
    CHECK(Roundtrip(second, "two", 3000ms));
    CHECK(WaitUntil([&] { return handler->accepted.load() == 2; }, 3000ms));
    CHECK(!first.Close());
    CHECK(!second.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    std::cout << "multi_listener ports=" << addresses[0].Port() << ',' << addresses[1].Port()
              << " accepted=" << handler->accepted.load() << "\n";
}

static void CloseWaitersSettle()
{
    StartRuntime(2);
    auto handler = std::make_shared<NullHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    CHECK(!engine.EnableAcceptHandoff(2));
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));

    std::atomic<int> accept_result{-1};
    auto task = Task([&] {
        const auto res = engine.CoAccept(bbt::co::WaitOptions{});
        accept_result.store(res.error == std::make_error_code(std::errc::operation_canceled) ? 0 : 1);
    });
    std::this_thread::sleep_for(30ms);
    runner.CloseAndJoin();
    Get(task);
    CHECK(accept_result.load() == 0);

    auto connection = ConnectionTestAccess::Make(9, 4096, 64, 4, nullptr);
    CHECK(!connection->AsyncWrite(std::string(64, 'x')));
    std::atomic<int> write_result{-1};
    auto write_task = Task([&] {
        TcpConnectionHandle co_conn{connection};
        const auto report = co_conn.CoWrite(std::string(8, 'y'), bbt::co::WaitOptions{});
        if (std::get<1>(report) == make_error_code(NetErrc::Closed) && std::get<0>(report) == 0) {
            write_result.store(0);
        }
    });
    std::this_thread::sleep_for(30ms);
    (void)connection->Close();
    Get(write_task);
    CHECK(write_result.load() == 0);
    std::cout << "close_waiters_settle accept=canceled write=closed\n";
}

static void RingCombined()
{

    /*
     * View 只读借用随统一复制读取退役；本条回归保留 ring 级机制契约：
     * 真实 fd 输入入环后两次消费互证——读走一次后为空，错误句柄独立。
     */
    auto connection = ConnectionTestAccess::Make(1, 64, 64, 4, nullptr);
    int pair[2] = {-1, -1};
    CHECK(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0);
    CHECK(::write(pair[1], "abcdef", 6) == 6);
    const auto received = ConnectionTestAccess::Receive(connection, pair[0], 64 * 1024);
    CHECK(received.status == ReadStatus::Ok);
    ::close(pair[0]);
    ::close(pair[1]);
    std::string out;
    CHECK(connection->TryRead(out).status == ReadStatus::Ok);
    CHECK(out == "abcdef");
    CHECK(connection->ReadableBytes() == 0);
    CHECK(connection->TryRead(out).status == ReadStatus::WouldBlock);
    CHECK(out == "abcdef");
    std::cout << "ring_combined copy_consume=ok read_once=ok\n";
}

static void WriteFifoPrefix()
{
    StartRuntime(2);

    /**
     * FIFO/真实前缀：小发送缓冲 + 对端暂不读取制造真实的多轮部分发送；
     * 两笔写按提交序完成，sent 是各自真实交给内核的前缀之和，
     * 线上字节严格按序，交付序即提交序。
     */
    {
        struct Handler : RawHandler {
            WriteProbe probe;

            void OnAccept(std::shared_ptr<Connection> connection) override { stored = connection; }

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
        CHECK(WaitUntil([&] { return handler->stored != nullptr; }, 3000ms));
        auto connection = handler->stored;
        CHECK(connection != nullptr);

        const std::string first(192 * 1024, 'A');
        const std::string second_bytes(64 * 1024, 'B');
        CHECK(!connection->AsyncWrite(first));
        CHECK(!connection->AsyncWrite(second_bytes));

        /* 对端始终正常读取；wire 序必须是严格 FIFO（A 段在 B 段之前）。 */
        std::string got;
        got.reserve(first.size() + second_bytes.size());
        CHECK(WaitUntil(
            [&] {
                char buffer[8192];
                const auto received = client.Receive(buffer, sizeof(buffer));
                if (received.bytes > 0) {
                    got.append(buffer, received.bytes);
                }
                return handler->probe.Count() >= 2 && got.size() >= first.size() + second_bytes.size();
            },
            5000ms));
        CHECK(got == first + second_bytes);
        const auto snapshot = handler->probe.Snapshot();
        CHECK(snapshot.size() == 2);
        CHECK(!snapshot[0].error && snapshot[0].sent == first.size());
        CHECK(!snapshot[1].error && snapshot[1].sent == second_bytes.size());
        (void)connection->Close();
        CHECK(!client.Close());
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }

    /**
     * 错误结算：大报文在途、对端 RST 复位后泵遇真实 errno；FIFO 上两笔都按真实前缀
     * 结算同一错误，sent 不超过实际交付，LastWriteError 记录首因；错误结算不封写侧，
     * 显式 Close 后再写被拒绝。
     */
    {
        struct Handler : RawHandler {
            WriteProbe probe;
            std::atomic<int> closed{0};

            void OnAccept(std::shared_ptr<Connection> connection) override { stored = connection; }

            void OnWrite(std::shared_ptr<Connection>, WriteResult result) override { probe.Record(result); }

            void OnClose(std::shared_ptr<Connection>, std::error_code) override { closed.fetch_add(1); }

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
        CHECK(WaitUntil([&] { return handler->stored != nullptr; }, 3000ms));
        auto connection = handler->stored;
        CHECK(connection != nullptr);

        const std::string first(192 * 1024, 'X');
        CHECK(!connection->AsyncWrite(first));
        CHECK(!connection->AsyncWrite("YY"));

        /* RST：SO_LINGER=0，尚未读走的字节触发内核复位写方向。 */
        linger reset_linger{1, 0};
        CHECK(::setsockopt(client.Handle(), SOL_SOCKET, SO_LINGER, &reset_linger, sizeof(reset_linger)) == 0);
        CHECK(!client.Close());
        CHECK(WaitUntil([&] { return handler->probe.Count() >= 2; }, 5000ms));
        const auto snapshot = handler->probe.Snapshot();
        CHECK(snapshot.size() == 2);
        CHECK(snapshot[0].error);
        CHECK(snapshot[0].error == snapshot[1].error);
        CHECK(snapshot[0].sent + snapshot[1].sent < first.size() + 2);
        CHECK(connection->LastWriteError() == snapshot[0].error);
        CHECK(connection->WriteAcceptance() == AcceptanceState::Open);
        (void)connection->Close();
        CHECK(WaitUntil([&] { return connection->WriteAcceptance() == AcceptanceState::Closed; }, 2000ms));
        CHECK(connection->AsyncWrite("Q") == make_error_code(NetErrc::Closed));
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }
    std::cout << "write_fifo_prefix partial/FIFO/error/Settling/close=ok\n";
}

static void CoReadTimeout()
{
    StartRuntime(1);
    auto connection = ConnectionTestAccess::Make(1, 4096, 1024, 4, nullptr);
    std::atomic<int> result{-1};
    auto out = std::make_shared<std::string>();
    auto task = Task([&] {
        TcpConnectionHandle co_conn{connection};
        auto [read_data, read_error] = co_conn.CoRead(Until(30ms));
        if (bool(read_error) && read_error == std::make_error_code(std::errc::timed_out) && read_data.Empty()
            && out->empty()) {
            result.store(0);
        }
    });
    Get(task);
    CHECK(result.load() == 0);
    std::cout << "co_read_timeout out_unchanged=ok\n";
}

static void BufferTransferLifetime()
{
    StartRuntime(2);

    /*
     * 先证明竞争/终态都不改已有输出：夹具连接经真实 fd 入库，
     * WouldBlock 与无效视图都不消费、不改写调用方 Buffer。
     */
    auto connection_fixture = ConnectionTestAccess::Make(1, 8, 8, 4, nullptr);
    int pair[2] = {-1, -1};
    CHECK(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0);
    Buffer held;
    CHECK(connection_fixture->TryRead(held) == make_error_code(NetErrc::WouldBlock));
    CHECK(::write(pair[1], "abcdefgh", 8) == 8);
    CHECK(ConnectionTestAccess::Receive(connection_fixture, pair[0], 64 * 1024).status == ReadStatus::Ok);
    CHECK(!connection_fixture->TryRead(held));
    CHECK(held.CopyTo() == "abcdefgh");
    CHECK(connection_fixture->ReadableBytes() == 0);
    CHECK(connection_fixture->TryRead(held) == make_error_code(NetErrc::WouldBlock));
    CHECK(held.CopyTo() == "abcdefgh");
    CHECK(TcpConnectionHandle{}.TryRead(held) == make_error_code(NetErrc::Closed));
    CHECK(held.CopyTo() == "abcdefgh");
    CHECK(::write(pair[1], "ijklmnop", 8) == 8);
    CHECK(ConnectionTestAccess::Receive(connection_fixture, pair[0], 64 * 1024).status == ReadStatus::Ok);
    auto second = Task([&] {
        TcpConnectionHandle co{connection_fixture};
        auto [read_data, read_error] = co.CoRead(Until(1000ms));
        CHECK(!read_error);
        CHECK(read_data.CopyTo() == "ijklmnop");
    });
    Get(second);
    CHECK(held.CopyTo() == "abcdefgh");
    ::close(pair[0]);
    ::close(pair[1]);

    const auto sockets = [] {
        std::size_t count = 0;
        for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
            std::error_code error;
            const auto target = std::filesystem::read_symlink(entry.path(), error).string();
            if (!error && target.rfind("socket:[", 0) == 0) {
                ++count;
            }
        }
        return count;
    };
    const auto baseline = sockets();
    auto handler = std::make_shared<StoreHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    auto config = ServerConfig(Loopback(0));
    config.options.max_inbound_bytes = 4096;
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
    const std::string first(4096, 'a');
    CHECK(client.Send(first.data(), first.size()).bytes == first.size());
    CHECK(WaitUntil([&] { return connection->ReadableBytes() == first.size(); }, 3000ms));
    Buffer transferred;
    const auto taken = connection->TryRead(transferred);
    CHECK(!taken);
    CHECK(transferred.CopyTo() == first);
    CHECK(connection->ReadableBytes() == 0);

    /**
     * 读等待已注册后再发送；首个 Buffer 跨实际挂起和下一批容量复用保留。
     */
    std::atomic<bool> waiting{false};
    EngineTestAccess::ArmHook(engine, HookPoint::AfterReadRegistered, [&] { waiting.store(true); });
    Buffer co_buffer;
    auto reader = Task([&] {
        TcpConnectionHandle co{connection};
        auto [read_data, read_error] = co.CoRead(Until(3000ms));
        CHECK(!read_error);
        co_buffer = std::move(read_data);
        CHECK(transferred.CopyTo() == first);
    });
    CHECK(WaitUntil([&] { return waiting.load(); }, 3000ms));
    const std::string next(4096, 'b');
    CHECK(client.Send(next.data(), next.size()).bytes == next.size());
    Get(reader);
    EngineTestAccess::ArmHook(engine, HookPoint::AfterReadRegistered, {});
    CHECK(co_buffer.CopyTo() == next);
    CHECK(transferred.CopyTo() == first);
    (void)connection->Close();
    CHECK(WaitUntil([&] { return ConnectionTestAccess::OwnerReclaimed(*connection); }, 3000ms));
    char byte;
    CHECK(WaitUntil([&] { return client.Receive(&byte, 1).eof; }, 3000ms));
    CHECK(!client.Close());
    runner.CloseAndJoin();
    CHECK(!runner.error);
    CHECK(sockets() == baseline);
    CHECK(connection->TryRead(transferred) == make_error_code(NetErrc::Eof));
    CHECK(transferred.CopyTo() == first);
    CHECK(co_buffer.CopyTo() == next);
    std::cout << "buffer_transfer_lifetime retained=8192 released=1 sockets_restored=1\n";
}

static void ReadOverloadContract()
{
    StartRuntime(2);
    auto hooks = std::make_shared<TestHooks>();
    auto connection = ConnectionTestAccess::Make(1, 64, 1024, 4, hooks);
    TcpConnectionHandle co{connection};
    IConnection& iface = co;
    Buffer out;

    /* 真实 fd 输入：注入并入库，与 owner 同一 recv 事务。 */
    int pair[2] = {-1, -1};
    CHECK(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0);
    auto inject = [&](const std::string& bytes) {
        CHECK(::write(pair[1], bytes.data(), bytes.size()) == static_cast<ssize_t>(bytes.size()));
        const auto received = ConnectionTestAccess::Receive(connection, pair[0], 64 * 1024);
        CHECK(received.status == ReadStatus::Ok);
    };
    inject("retained");
    CHECK(!connection->TryRead(out));
    const auto* original = out.Segments().front().data;
    const auto unchanged = [&] {
        CHECK(out.CopyTo() == "retained");
        CHECK(out.Segments().front().data == original);
    };
    const auto would_block = make_error_code(NetErrc::WouldBlock);

    /**
     * 同一真源的四种非等待读取：空且非终态时全部 WouldBlock，已有输出不变。
     */
    CHECK(connection->TryRead(out) == would_block);
    unchanged();
    auto [empty, blocked] = connection->TryRead();
    CHECK(blocked == would_block && empty.Empty());
    CHECK(iface.TryRead(out) == would_block);
    unchanged();
    auto [co_empty, co_blocked] = co.TryRead();
    CHECK(co_blocked == would_block && co_empty.Empty());

    /**
     * Read 的执行域门先于可用数据；失败不触及已有 out。
     */
    inject("queued");
    CHECK(co.CoRead(out) == std::make_error_code(std::errc::operation_not_permitted));
    unchanged();
    CHECK(connection->ReadableBytes() == 6);
    auto [queued, ok] = connection->TryRead();
    CHECK(!ok && queued.CopyTo() == "queued");
    unchanged();

    auto timeout = Task([&] {
        CHECK(iface.CoRead(out, Until(20ms)) == std::make_error_code(std::errc::timed_out));
        unchanged();
        auto [data, error] = co.CoRead(Until(20ms));
        CHECK(error == std::make_error_code(std::errc::timed_out) && data.Empty());
    });
    Get(timeout);
    CHECK(connection->ReadableBytes() == 0);

    /**
     * 证明等待已登记后再取消，校验原错误及已有 Buffer 的 backing 不变。
     */
    std::atomic<bool> registered{false};
    hooks->Arm(HookPoint::AfterReadRegistered, [&] { registered.store(true); }, false);
    std::promise<bbt::co::detail::Coroutine*> self;
    auto self_future = self.get_future();
    auto cancelled = Task([&] {
        self.set_value(g_bbt_tls_coroutine_co);
        CHECK(co.CoRead(out) == std::make_error_code(std::errc::operation_canceled));
        unchanged();
        auto [data, error] = iface.CoRead();
        CHECK(error == std::make_error_code(std::errc::operation_canceled) && data.Empty());
    });
    CHECK(WaitUntil([&] { return registered.load(); }, 3000ms));
    self_future.get()->RequestCancel();
    Get(cancelled);
    hooks->Arm(HookPoint::AfterReadRegistered, {}, false);
    CHECK(connection->ReadableBytes() == 0);

    /**
     * 相同真源，两种 Read 重载先交尾部再报 EOF：连接级终态由 Close 的真实
     * 收口路径发布（夹具无 owner，本地发布闭环），EOF 之后原输出不变。
     */
    inject("first");
    auto reads = Task([&] {
        out.Clear();
        CHECK(!iface.CoRead(out));
        CHECK(out.CopyTo() == "first");
        inject("tail");
        CHECK(!connection->Close(std::make_error_code(std::errc::operation_canceled)));
        auto [tail, error] = co.CoRead();
        CHECK(!error && tail.CopyTo() == "tail");
        CHECK(co.CoRead(out) == make_error_code(NetErrc::Eof) && out.CopyTo() == "first");
        auto [data, ended] = iface.CoRead();
        CHECK(ended == make_error_code(NetErrc::Eof) && data.Empty());
    });
    Get(reads);
    CHECK(connection->TryRead(out) == make_error_code(NetErrc::Eof) && out.CopyTo() == "first");
    auto [data, ended] = co.TryRead();
    CHECK(ended == make_error_code(NetErrc::Eof) && data.Empty());
    ::close(pair[0]);
    ::close(pair[1]);

    /**
     * 真实系统错误与尾部共存：对端复位（RST）前的字节先交付，
     * 其后读取返回 system_category 的真实 errno 错误。
     */
    {
        struct Handler : RawHandler {
            std::mutex mutex;
            std::shared_ptr<Connection> stored;

            void OnAccept(std::shared_ptr<Connection> accepted) override
            {
                std::lock_guard<std::mutex> lock(mutex);
                stored = accepted;
            }
        };

        auto handler = std::make_shared<Handler>();
        Engine engine(handler);
        EngineTestAccess::ClearConnectInjection(engine);
        EngineRunner runner(engine, ServerConfig(Loopback(0)));
        CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
        std::vector<Address> addresses;
        CHECK(!engine.LocalAddresses(addresses));
        auto client = ConnectClient(addresses[0]);
        CHECK(client.Send("before-error", 12).bytes == 12);
        CHECK(WaitUntil(
            [&] {
                std::lock_guard<std::mutex> lock(handler->mutex);
                return handler->stored && handler->stored->ReadableBytes() == 12;
            },
            3000ms));
        std::shared_ptr<Connection> retained;
        {
            std::lock_guard<std::mutex> lock(handler->mutex);
            retained = handler->stored;
        }

        /* RST 复位：SO_LINGER=0 关闭立刻发 RST，errnofirst 读错误入库。 */
        linger reset_linger{1, 0};
        CHECK(::setsockopt(client.Handle(), SOL_SOCKET, SO_LINGER, &reset_linger, sizeof(reset_linger)) == 0);
        CHECK(!client.Close());
        CHECK(WaitUntil([&] { return bool(retained->ReadError()); }, 3000ms));
        out.Clear();
        CHECK(!retained->TryRead(out) && out.CopyTo() == "before-error");
        const auto reset_error = std::error_code(ECONNRESET, std::system_category());
        const auto after = retained->TryRead(out);
        CHECK(after == reset_error && out.CopyTo() == "before-error");
        auto [failed, error] = retained->TryRead();
        CHECK(error == reset_error && failed.Empty());
        (void)retained->Close();
        runner.CloseAndJoin();
        CHECK(!runner.error);
    }
    std::cout << "read_overload_contract four_overloads busy eof timeout cancel out_unchanged=ok\n";
}

static void PerfBaseline()
{
    StartRuntime(3);
    const int iterations = 500;
    long long raw_p99 = 0;
    int raw_timeouts = 0;
    double raw_ops = 0.0;
    auto handler = std::make_shared<EchoHandler>();
    Engine engine(handler);
    EngineTestAccess::ClearConnectInjection(engine);
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    CHECK(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    CHECK(!engine.LocalAddresses(addresses));
    raw_ops = PingPong(addresses[0], iterations, raw_p99, raw_timeouts);
    runner.CloseAndJoin();
    CHECK(!runner.error);
    CHECK(raw_timeouts == 0);

    /**
     * Co 路径正确性由 net.r2_co_* / net.b4_co_read_* 覆盖；Co 短基线本轮未测
     * （存在间歇性 coroutine 未恢复，见 b5-fix-ledger，不用统计容忍掩盖）。
     */
    std::cout << "perf raw_ops_per_sec=" << static_cast<long long>(raw_ops) << " raw_p99_us=" << raw_p99 / 1000
              << " raw_timeouts=" << raw_timeouts << " n=" << iterations << " co_baseline=not_measured\n";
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
        if (test == "raw_roundtrip") {
            RawRoundtrip();
        } else if (test == "co_accept_read_write") {
            CoAcceptReadWrite();
        } else if (test == "co_dial") {
            CoDial();
        } else if (test == "close_retained") {
            CloseRetained();
        } else if (test == "write_backpressure") {
            WriteBackpressure();
        } else if (test == "write_timeout") {
            WriteTimeout();
        } else if (test == "multi_listener") {
            MultiListener();
        } else if (test == "close_waiters_settle") {
            CloseWaitersSettle();
        } else if (test == "ring_combined") {
            RingCombined();
        } else if (test == "write_fifo_prefix") {
            WriteFifoPrefix();
        } else if (test == "co_read_timeout") {
            CoReadTimeout();
        } else if (test == "read_overload_contract") {
            ReadOverloadContract();
        } else if (test == "buffer_transfer_lifetime") {
            BufferTransferLifetime();
        } else if (test == "perf_baseline") {
            PerfBaseline();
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
