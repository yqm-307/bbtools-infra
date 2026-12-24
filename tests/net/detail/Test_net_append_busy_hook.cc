
/**
 * 接收路径确定性交错用例：owner 遇数据锁竞争不得从 fd 取走字节；无竞争时
 * 多段数据按注入序交付；读泵在 ring 满时暂停、消费后恢复。
 *
 * 单 Connection 候选中接收是「owner 持锁 recv 直接入 ring」的单一事务，
 * 不再有 pending/deferred 暂存层。同一真实风险以新机制建模：
 *   - 竞争期间读锁被占：ReceiveLockBusy 触发 = owner 已尝试但零取得，
 *     ring 字节数保持为零（fd 内字节未被取走）；释放保护后 owner 经
 *     补投/泵醒重读，字节最终完整、按序交付。
 *   - FIFO：A、B、C 分次注入，消费严格按注入序。
 *   - 满暂停/恢复：ring 达上限后不再 recv（size 恒为上限），消费到
 *     低水位以下后读泵恢复，后续字节继续入库。
 *
 * 线程约定：不使用 std::this_thread::sleep_for——它在非协程上下文会进入
 * coroutine hook 的 UseSleep/Nanosleep 路径并触发断言。等待一律用
 * steady_clock + yield 的有界轮询。net 测试的退出边界见
 * tests/net/ProcessRuntimeTestMain.hpp。
 */
#define BOOST_TEST_NO_MAIN
#define BOOST_TEST_ALTERNATIVE_INIT_API
#include <boost/test/included/unit_test.hpp>

#include <cstdio>
#include <cstdlib>
#include <iostream>

#include <tests/net/ReadContention.hpp>

#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>

#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>
#include <bbt/coroutine/coroutine.hpp>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <poll.h>
#include <sys/socket.h>

namespace {

using namespace bbt::infra::net;
using namespace std::chrono_literals;

constexpr std::size_t kSeg = 16384;

bool WaitUntil(const std::function<bool()>& predicate, std::chrono::milliseconds timeout)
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

void StartRuntime(std::size_t workers)
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = workers;
    g_bbt_coroutine_config->m_cfg_stack_size = 65536;
    g_scheduler->Start();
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

/**
 * 紧凑总量界：ring 上限恰为两段。A+B 注满后第三段必然被暂停挡在 fd
 * 内侧，消费到低水位以下后读泵必须恢复——验证暂停/恢复边界不靠宽松余量。
 */
EngineConfig TightServerConfig(const Address& listen)
{
    EngineConfig config = ServerConfig(listen);
    config.options.max_inbound_bytes = 2 * kSeg;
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

struct StoreHandler : RawHandler {
    std::atomic<int> accepted{0};
    std::mutex mutex;
    std::shared_ptr<Connection> stored;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        stored = std::move(connection);
        accepted.fetch_add(1, std::memory_order_release);
    }
};

/**
 * 段内容：整段填同一标记，段首/段尾带可识别标签，错位立即可见。
 */
std::string MakeSeg(char tag)
{
    std::string segment(kSeg, tag);
    const std::string head = std::string("SEG=") + tag + ";BEGIN;";
    const std::string tail = std::string(";END=") + tag + ";";
    std::memcpy(&segment[1], head.data(), head.size());
    std::memcpy(&segment[kSeg - tail.size()], tail.data(), tail.size());
    return segment;
}

std::string ReadAll(Connection& connection, std::size_t expected, std::chrono::milliseconds budget)
{
    std::string out;
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (out.size() < expected && std::chrono::steady_clock::now() < deadline) {
        std::string chunk;
        if (connection.TryRead(chunk).status == ReadStatus::Ok) {
            out += chunk;
            continue;
        }
        std::this_thread::yield();
    }
    return out;
}

std::string BlockOrder(const std::string& out)
{
    std::string order;
    for (std::size_t offset = 0; offset + kSeg <= out.size(); offset += kSeg) {
        if (!order.empty()) {
            order.push_back(',');
        }
        order.push_back(out[offset]);
    }
    return order;
}

/**
 * 交付一条真实 loopback 连接并取出服务端句柄。
 */
std::shared_ptr<Connection> DeliverOne(StoreHandler& handler, const Address& address, NativeSocket& client)
{
    bool ok = false;
    client = ConnectClient(address, ok);
    BOOST_REQUIRE(ok);
    BOOST_REQUIRE(WaitUntil([&] { return handler.accepted.load() >= 1; }, 10000ms));
    std::shared_ptr<Connection> conn;
    {
        std::lock_guard<std::mutex> lock(handler.mutex);
        conn = handler.stored;
    }
    BOOST_REQUIRE(conn);
    return conn;
}

void CheckOneBytePauseRecovery()
{
    struct ReadProbe : StoreHandler {
        std::atomic<int> notifications{0};

        void OnRead(std::shared_ptr<Connection>) override { ++notifications; }
    };

    auto handler = std::make_shared<ReadProbe>();
    Engine engine(handler);
    auto config = ServerConfig(Loopback(0));
    config.options.max_inbound_bytes = 1;
    EngineRunner runner(engine, config);
    BOOST_REQUIRE(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));
    std::vector<Address> addresses;
    BOOST_REQUIRE(!engine.LocalAddresses(addresses));
    BOOST_REQUIRE(!addresses.empty());
    NativeSocket client;
    const auto conn = DeliverOne(*handler, addresses[0], client);

    BOOST_REQUIRE(SendAll(client, "AB", 5000ms));
    BOOST_REQUIRE(!client.Shutdown(ShutdownDirection::Write));

    /**
     * OnRead 在本轮 recv 结束后才发布；等回调而非仅等字节入库，避免在 owner 判满前抢读。
     */
    BOOST_REQUIRE(WaitUntil([&] { return handler->notifications.load() >= 1; }, 5000ms));
    BOOST_REQUIRE_EQUAL(conn->ReadableBytes(), 1U);
    BOOST_REQUIRE(!conn->ReadEof());
    std::string first;
    BOOST_REQUIRE(conn->TryRead(first).status == ReadStatus::Ok);
    BOOST_REQUIRE_EQUAL(first, "A");

    BOOST_REQUIRE_MESSAGE(
        WaitUntil([&] { return handler->notifications.load() >= 2; }, 5000ms),
        "one-byte ring drained: second byte was not delivered");
    BOOST_REQUIRE_EQUAL(conn->ReadableBytes(), 1U);
    std::string second;
    BOOST_REQUIRE(conn->TryRead(second).status == ReadStatus::Ok);
    BOOST_REQUIRE_EQUAL(second, "B");
    BOOST_REQUIRE(WaitUntil([&] { return conn->ReadEof(); }, 5000ms));
    std::string tail;
    BOOST_REQUIRE(conn->TryRead(tail).status == ReadStatus::Eof);
    BOOST_CHECK(tail.empty());

    runner.CloseAndJoin();
    BOOST_CHECK(!runner.error);
}

// clang-format off
}
// clang-format on

BOOST_AUTO_TEST_SUITE(net_append_busy_hook)

/**
 * 核心用例：数据锁被持有期间 owner 不得从 fd 取走字节——竞争窗口内
 * ReceiveLockBusy 计数增加、ring 字节数恒为零；释放保护后字节经重读完整
 * 入库并按注入序交付，证明零取得、无丢失、无重排。
 */
BOOST_AUTO_TEST_CASE(pending_not_flushed_before_next_recv)
{
    StartRuntime(2);
    const std::string a = MakeSeg('A');
    const std::string b = MakeSeg('B');
    const std::string c = MakeSeg('C');

    auto handler = std::make_shared<StoreHandler>();
    Engine engine(handler);

    /**
     * Idle 预装 test_hooks
     */
    EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    BOOST_REQUIRE(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));
    std::vector<Address> addresses;
    BOOST_REQUIRE(!engine.LocalAddresses(addresses));
    BOOST_REQUIRE(!addresses.empty());

    NativeSocket client;
    const auto conn = DeliverOne(*handler, addresses[0], client);

    /* 竞争证据：owner 的 recv 事务遇锁忙计数。 */
    std::atomic<int> busy_count{0};
    EngineTestAccess::ArmHook(engine, HookPoint::ReceiveLockBusy, [&] { busy_count.fetch_add(1); }, false);

    /**
     * 真实读保护跨步骤持有：锁的获取、释放与通知仍由 ReceiveRing 完整执行。
     */
    ReadContention hold(conn);
    BOOST_REQUIRE(bool(hold));

    /**
     * 竞争窗口内注入 B、C 并让 owner 充分有理由读 fd（数据已到内核）。
     */
    BOOST_REQUIRE(SendAll(client, b + c, 10000ms));

    /**
     * 目标阶段证明：owner 已尝试读取但被锁挡下——busy 命中且 ring 保持空。
     */
    BOOST_REQUIRE(WaitUntil([&] { return busy_count.load() >= 1; }, 10000ms));
    BOOST_CHECK_EQUAL(conn->ReadableBytes(), 0);
    for (int i = 0; i < 200; ++i) {

        /**
         * 竞争持续期间反复采样：任何字节都不得被取入 ring。
         */
        BOOST_CHECK_EQUAL(conn->ReadableBytes(), 0);
        std::this_thread::yield();
    }
    const int busy_during_hold = busy_count.load();

    /**
     * 释放保护：owner 经补投/泵醒重读，B、C 完整、按序交付（FIFO 不越过）。
     */
    hold.Reset();
    EngineTestAccess::ArmHook(engine, HookPoint::ReceiveLockBusy, {}, false);
    const std::string out = ReadAll(*conn, b.size() + c.size(), 10000ms);
    BOOST_REQUIRE_EQUAL(out.size(), b.size() + c.size());
    BOOST_TEST_MESSAGE("BLOCK_ORDER=" << BlockOrder(out) << " BUSY_DURING_HOLD=" << busy_during_hold);
    BOOST_CHECK(out == b + c);
    BOOST_CHECK(busy_during_hold >= 1);

    (void)client.Close();
    runner.CloseAndJoin();
    BOOST_CHECK(!runner.error);
}

/**
 * 对照：无锁竞争时分次注入的三段严格按序交付。把变量隔离到「锁竞争」
 * 本身，而不是「分次注入」。
 */
BOOST_AUTO_TEST_CASE(pending_without_next_recv_is_ordered)
{
    StartRuntime(2);
    const std::string a = MakeSeg('A');
    const std::string b = MakeSeg('B');

    auto handler = std::make_shared<StoreHandler>();
    Engine engine(handler);
    EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
    EngineRunner runner(engine, ServerConfig(Loopback(0)));
    BOOST_REQUIRE(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));
    std::vector<Address> addresses;
    BOOST_REQUIRE(!engine.LocalAddresses(addresses));
    BOOST_REQUIRE(!addresses.empty());

    NativeSocket client;
    const auto conn = DeliverOne(*handler, addresses[0], client);

    BOOST_REQUIRE(SendAll(client, a, 10000ms));
    BOOST_REQUIRE(WaitUntil([&] { return conn->ReadableBytes() == a.size(); }, 10000ms));
    BOOST_REQUIRE(SendAll(client, b, 10000ms));
    BOOST_REQUIRE(WaitUntil([&] { return conn->ReadableBytes() == a.size() + b.size(); }, 10000ms));

    const std::string out = ReadAll(*conn, a.size() + b.size(), 10000ms);
    BOOST_REQUIRE_EQUAL(out.size(), a.size() + b.size());
    BOOST_TEST_MESSAGE("BLOCK_ORDER=" << BlockOrder(out));
    BOOST_CHECK(out == a + b);

    (void)client.Close();
    runner.CloseAndJoin();
    BOOST_CHECK(!runner.error);
}

/**
 * 满暂停/恢复边界：ring 上限恰为一段，第二段注入后 ring size 恒为上限
 * （暂停期间不再 recv）；消费到低水位以下后读泵恢复，第二段完整续入，
 * 全程 FIFO。若恢复路径失效，B 永远读不到。
 */
BOOST_AUTO_TEST_CASE(pending_pause_recovers_at_low_water)
{
    StartRuntime(2);
    const std::string a = MakeSeg('A');
    const std::string b = MakeSeg('B');

    auto handler = std::make_shared<StoreHandler>();
    Engine engine(handler);
    EngineTestAccess::SetDirtyBarrierOnce(engine, [] {});
    EngineRunner runner(engine, TightServerConfig(Loopback(0)));
    BOOST_REQUIRE(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 10000ms));
    std::vector<Address> addresses;
    BOOST_REQUIRE(!engine.LocalAddresses(addresses));
    BOOST_REQUIRE(!addresses.empty());

    NativeSocket client;
    const auto conn = DeliverOne(*handler, addresses[0], client);

    /**
     * A+B 恰好填满 ring（上限 = 两段）：总量界生效前的最后可读窗口。
     */
    BOOST_REQUIRE(SendAll(client, a, 10000ms));
    BOOST_REQUIRE(WaitUntil([&] { return conn->ReadableBytes() == kSeg; }, 10000ms));
    BOOST_REQUIRE(SendAll(client, b, 10000ms));
    BOOST_REQUIRE(WaitUntil([&] { return conn->ReadableBytes() == 2 * kSeg; }, 10000ms));

    /*
     * 暂停证据：ring 达上限后 C 注入，连续采样 size 恒为上限，读泵不再从
     * fd 取字节——C 在内核缓冲中等待，未丢失也未越入 ring。
     */
    const std::string c_seg = MakeSeg('C');
    BOOST_REQUIRE(SendAll(client, c_seg, 10000ms));
    for (int i = 0; i < 500; ++i) {
        BOOST_CHECK_EQUAL(conn->ReadableBytes(), 2 * kSeg);
        std::this_thread::yield();
    }

    /* 消费到低水位以下：读泵恢复，C 完整续入且全程 FIFO（A、B 先于 C）。 */
    std::string first;
    BOOST_REQUIRE(conn->TryRead(first).status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(first.size(), 2 * kSeg);
    const std::string second = ReadAll(*conn, c_seg.size(), 10000ms);
    BOOST_REQUIRE_EQUAL(second.size(), c_seg.size());
    BOOST_TEST_MESSAGE(
        "PAUSE_RECOVERY first_blocks=" << BlockOrder(first) << " second=" << (second.empty() ? '?' : second.front()));
    BOOST_CHECK(first == a + b);
    BOOST_CHECK(second == c_seg);

    (void)client.Close();
    runner.CloseAndJoin();
    BOOST_CHECK(!runner.error);

    CheckOneBytePauseRecovery();
}

BOOST_AUTO_TEST_SUITE_END()

/**
 * 替代 Boost.Test 自动 main：保留 net 测试的 _Exit 退出边界。
 */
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
