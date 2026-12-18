#include <tests/net/ReadContention.hpp>

/**
 * 复制读取契约：跨事务 FIFO、尾部先于终态、竞争零消费、容量释放与输出独立寿命。
 *
 * ring 级机制直构 ReceiveRing（detail 部件），输入经真实非阻塞 fd 的同一 recv
 * 事务入库；连接级门禁/等待经 ConnectionTestAccess 夹具。
 */
#define BOOST_TEST_NO_MAIN
#define BOOST_TEST_ALTERNATIVE_INIT_API
#include <boost/test/included/unit_test.hpp>

#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/interface/IConnection.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>

#include <bbt/coroutine/coroutine.hpp>

#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

/**
 * @name 分配失败注入（本可执行文件私有；thread_local 不污染 runtime 线程）
 * @{
 */
thread_local bool g_fail_alloc = false;

/**
 * @}
 */
// clang-format off
}
// clang-format on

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

namespace {

using namespace bbt::infra::net;
using namespace std::chrono_literals;

std::shared_ptr<Connection> MakeConnection(std::shared_ptr<TestHooks> hooks = nullptr, std::size_t inbound = 4096)
{
    return ConnectionTestAccess::Make(1, inbound, 1024, 4, std::move(hooks));
}

/**
 * 真实非阻塞 socketpair：注入端写入的字节供 ring/连接经同一 recv 事务入库；
 * half-close 后经同一事务观察 EOF。
 */
struct InputPair {
    int ring_fd{-1};
    int inject_fd{-1};

    InputPair()
    {
        int pair[2] = {-1, -1};
        BOOST_REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0);
        ring_fd = pair[0];
        inject_fd = pair[1];
    }

    ~InputPair()
    {
        if (ring_fd >= 0)
            ::close(ring_fd);
        if (inject_fd >= 0)
            ::close(inject_fd);
    }

    void Inject(std::string_view bytes)
    {
        std::size_t sent = 0;
        while (sent < bytes.size()) {
            const ssize_t wrote = ::write(inject_fd, bytes.data() + sent, bytes.size() - sent);
            BOOST_REQUIRE(wrote > 0);
            sent += static_cast<std::size_t>(wrote);
        }
    }

    void HalfClose() { BOOST_REQUIRE(::shutdown(inject_fd, SHUT_WR) == 0); }
};

void ReceiveInto(ReceiveRing& ring, int fd)
{
    const auto result = ring.Receive(fd, 64 * 1024);
    BOOST_REQUIRE(result.status == ReadStatus::Ok);
}

void ReceiveInto(const std::shared_ptr<Connection>& connection, int fd)
{
    const auto result = ConnectionTestAccess::Receive(connection, fd, 64 * 1024);
    BOOST_REQUIRE(result.status == ReadStatus::Ok);
}

std::string JoinBuffer(const Buffer& buffer)
{
    std::string out;
    for (const auto& seg : buffer.Segments()) {
        out.append(seg.data, seg.size);
    }
    return out;
}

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

std::future<void> Task(std::function<void()> callback)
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
        "net.copy_consume");
    return future;
}

bbt::coroutine::WaitOptions Until(std::chrono::milliseconds duration)
{
    return {std::chrono::steady_clock::now() + duration};
}

// clang-format off
}
// clang-format on

BOOST_AUTO_TEST_SUITE(net_copy_consume)

BOOST_AUTO_TEST_CASE(multiple_segments_fifo)
{

    /*
     * 多笔 recv 事务先后入库：跨事务 FIFO 交付，复制输出接在调用方既有
     * 字节之后；消费后 ring 复用且不影响已交付输出。
     */
    WaitSet waiters;
    ReceiveRing ring(64 * 1024, waiters);
    InputPair input;
    std::string expected;
    for (int i = 0; i < 5; ++i) {
        const std::string chunk(512 * (i + 1), static_cast<char>('A' + i));
        input.Inject(chunk);
        ReceiveInto(ring, input.ring_fd);
        expected += chunk;
    }
    Buffer out;
    BOOST_REQUIRE(out.WriteBytes("prefix"));
    const auto result = ring.TryCopyConsume(out);
    BOOST_REQUIRE(result.status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(result.bytes, expected.size());
    BOOST_CHECK_EQUAL(JoinBuffer(out), "prefix" + expected);
    BOOST_CHECK_EQUAL(ring.Size(), 0);
    input.Inject("after");
    ReceiveInto(ring, input.ring_fd);
    BOOST_CHECK_EQUAL(JoinBuffer(out), "prefix" + expected);
    Buffer next;
    BOOST_REQUIRE(ring.TryCopyConsume(next).status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(JoinBuffer(next), "after");
}

BOOST_AUTO_TEST_CASE(pending_fifo)
{

    /*
     * 早入库的字节不得被后到的 recv 事务越过：两段先后提交，复制读取
     * 严格按入库序一次交付。
     */
    WaitSet waiters;
    ReceiveRing ring(1024, waiters);
    InputPair input;
    input.Inject("ring-body");
    ReceiveInto(ring, input.ring_fd);
    input.Inject("pend");
    ReceiveInto(ring, input.ring_fd);
    BOOST_CHECK_EQUAL(ring.Size(), 13);
    Buffer out;
    BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(JoinBuffer(out), "ring-bodypend");
    BOOST_CHECK_EQUAL(ring.Size(), 0);
}

BOOST_AUTO_TEST_CASE(detached_tail_after_pending)
{

    /*
     * EOF 与尾字节同窗口到达 fd：尾部完整入库，复制读取先交付全部尾字节，
     * 耗尽后才见 EOF 终态；EOF 的发布经由 ring 的同一终态标记。
     */
    WaitSet waiters;
    ReceiveRing ring(1024, waiters);
    InputPair input;
    input.Inject("RPD");
    ReceiveInto(ring, input.ring_fd);
    input.HalfClose();
    const auto eof = ring.Receive(input.ring_fd, 64 * 1024);
    BOOST_CHECK(eof.status == ReadStatus::Eof);
    ring.MarkEof();
    Buffer out;
    BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(JoinBuffer(out), "RPD");
    BOOST_CHECK_EQUAL(ring.Size(), 0);
    BOOST_CHECK(ring.TryCopyConsume(out).status == ReadStatus::Eof);
    BOOST_CHECK_EQUAL(JoinBuffer(out), "RPD");
}

BOOST_AUTO_TEST_CASE(busy_contention_zero_consume)
{

    /*
     * 持锁方占用数据保护期间，复制读取竞争 Busy 且零消费、输出不变、ring 不动；
     * 保护释放后 generation 恰好推进一次，owner 唤醒路径只走一回。
     */
    auto hooks = std::make_shared<TestHooks>();
    auto connection = MakeConnection(hooks, 1024);
    InputPair input;
    input.Inject("xyz");
    ReceiveInto(connection, input.ring_fd);
    std::size_t wakes = 0;
    hooks->Arm(HookPoint::BeforeOwnerWake, [&] { ++wakes; }, false);
    const auto generation = ConnectionTestAccess::Inspect(connection).access_generation;
    Buffer out;
    BOOST_REQUIRE(out.WriteBytes("keep"));
    ReadContention hold(connection);
    BOOST_REQUIRE(bool(hold));
    const auto result = connection->TryRead(out);
    BOOST_CHECK(result == make_error_code(NetErrc::Busy));
    BOOST_CHECK_EQUAL(JoinBuffer(out), "keep");
    BOOST_CHECK_EQUAL(connection->ReadableBytes(), 3);
    hold.Reset();
    BOOST_CHECK_EQUAL(ConnectionTestAccess::Inspect(connection).access_generation, generation + 1);
    BOOST_CHECK_EQUAL(wakes, 1);
    hold.Reset();
    BOOST_CHECK_EQUAL(ConnectionTestAccess::Inspect(connection).access_generation, generation + 1);
    BOOST_CHECK_EQUAL(wakes, 1);
    BOOST_REQUIRE(!connection->TryRead(out));
    BOOST_CHECK_EQUAL(JoinBuffer(out), "keepxyz");
}

BOOST_AUTO_TEST_CASE(quota_releases_immediately)
{

    /*
     * ring 满时 recv 事务零接纳且不触碰 fd；复制消费交付后额度即时释放，
     * 新字节可入库——释放不依赖调用方何时丢弃输出。
     */
    WaitSet waiters;
    ReceiveRing ring(64, waiters);
    InputPair input;
    input.Inject(std::string(64, 'q'));
    ReceiveInto(ring, input.ring_fd);
    BOOST_CHECK_EQUAL(ring.Size(), 64);
    input.Inject("more");
    const auto full = ring.Receive(input.ring_fd, 64 * 1024);
    BOOST_CHECK(full.status == ReadStatus::WouldBlock);
    BOOST_CHECK(full.error == std::make_error_code(std::errc::no_buffer_space));
    Buffer out;
    BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(ring.Size(), 0);
    ReceiveInto(ring, input.ring_fd);
    BOOST_CHECK_EQUAL(ring.Size(), 4);
    BOOST_CHECK_EQUAL(JoinBuffer(out), std::string(64, 'q'));
    Buffer rest;
    BOOST_REQUIRE(ring.TryCopyConsume(rest).status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(JoinBuffer(rest), "more");
}

BOOST_AUTO_TEST_CASE(alloc_failure_keeps_ring_and_quota)
{

    /*
     * 复制输出扩容失败：ring 字节与额度原样保留、输出不变，错误返回后
     * 同一批字节可完整重读。
     */
    WaitSet waiters;
    ReceiveRing ring(8192, waiters);
    InputPair input;
    input.Inject(std::string(4096, 'f'));
    ReceiveInto(ring, input.ring_fd);
    const auto generation = ring.AccessGeneration();
    Buffer out;
    BOOST_REQUIRE(out.WriteBytes("keep"));
    g_fail_alloc = true;
    const auto result = ring.TryCopyConsume(out);
    g_fail_alloc = false;
    BOOST_CHECK(result.status == ReadStatus::Error);
    BOOST_CHECK(result.error == std::make_error_code(std::errc::not_enough_memory));
    BOOST_CHECK_EQUAL(result.bytes, 0);
    BOOST_CHECK_EQUAL(JoinBuffer(out), "keep");
    BOOST_CHECK_EQUAL(ring.Size(), 4096);
    BOOST_CHECK(ring.AccessGeneration() >= generation);
    BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(JoinBuffer(out), "keep" + std::string(4096, 'f'));
}

BOOST_AUTO_TEST_CASE(tail_delivered_before_eof)
{

    /* 逻辑关闭（MarkClosed）后：已入库尾部仍完整交付，耗尽后才到达 EOF 终态。 */
    WaitSet waiters;
    ReceiveRing ring(1024, waiters);
    InputPair input;
    input.Inject("tail");
    ReceiveInto(ring, input.ring_fd);
    ring.MarkClosed();
    Buffer out;
    BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(JoinBuffer(out), "tail");
    BOOST_CHECK(ring.TryCopyConsume(out).status == ReadStatus::Eof);
    BOOST_CHECK_EQUAL(JoinBuffer(out), "tail");
}

BOOST_AUTO_TEST_CASE(output_survives_ring_reuse_and_destruction)
{

    /* 复制读取交付的输出版权归调用方：ring 复用与销毁都不影响已交付字节。 */
    InputPair input;
    Buffer out;
    {
        WaitSet waiters;
        ReceiveRing ring(1024, waiters);
        input.Inject("base");
        ReceiveInto(ring, input.ring_fd);
        BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
        input.Inject("NEWMORE");
        ReceiveInto(ring, input.ring_fd);
        BOOST_CHECK_EQUAL(JoinBuffer(out), "base");
    }
    BOOST_CHECK_EQUAL(JoinBuffer(out), "base");
}

BOOST_AUTO_TEST_CASE(read_gate_rejects_non_coroutine)
{

    /* 非受管域的协程读在门禁处被拒绝，已入库字节零消费。 */
    auto connection = MakeConnection(nullptr, 1024);
    InputPair input;
    input.Inject("data");
    ReceiveInto(connection, input.ring_fd);
    TcpConnectionHandle ico(connection);
    auto [outcome_data, outcome_error] = ico.CoRead(Until(100ms));
    BOOST_CHECK(bool(outcome_error));
    BOOST_CHECK(outcome_error == std::make_error_code(std::errc::operation_not_permitted));

    /**
     * 未消费
     */
    BOOST_CHECK_EQUAL(connection->ReadableBytes(), 4);
}

BOOST_AUTO_TEST_CASE(read_waits_and_delivers_across_wakeup)
{

    /*
     * 空 ring 上的等待先登记（屏障证明进入挂起），数据经真实 recv 事务提交后
     * 恰好唤醒并一次交付。
     */
    auto hooks = std::make_shared<TestHooks>();
    auto connection = MakeConnection(hooks, 1024);
    InputPair input;
    TcpConnectionHandle ico(connection);
    StartRuntime(2);
    std::atomic<bool> registered{false};
    hooks->Arm(HookPoint::AfterReadRegistered, [&] { registered.store(true); }, false);

    struct HookGuard {
        std::shared_ptr<TestHooks> hooks;

        ~HookGuard() { hooks->Arm(HookPoint::AfterReadRegistered, {}, false); }
    } hook_guard{hooks};

    std::atomic<int> result{-1};
    auto task = Task([&] {
        auto [outcome_data, outcome_error] = ico.CoRead(Until(3000ms));
        if (!outcome_error && JoinBuffer(outcome_data) == "wakeup") {
            result.store(0);
        } else if (!outcome_error) {
            result.store(2);
        } else {
            result.store(1);
        }
    });
    BOOST_REQUIRE(WaitUntil([&] { return registered.load(); }, 2000ms));
    input.Inject("wakeup");
    ReceiveInto(connection, input.ring_fd);
    BOOST_REQUIRE(task.wait_for(5s) == std::future_status::ready);
    task.get();
    BOOST_CHECK_EQUAL(result.load(), 0);
}

BOOST_AUTO_TEST_CASE(read_timeout_does_not_consume)
{
    auto connection = MakeConnection(nullptr, 1024);
    InputPair input;
    TcpConnectionHandle ico(connection);
    StartRuntime(1);
    std::atomic<int> result{-1};
    auto task = Task([&] {
        auto [outcome_data, outcome_error] = ico.CoRead(Until(30ms));
        if (bool(outcome_error) && outcome_error == std::make_error_code(std::errc::timed_out)
            && outcome_data.Empty()) {
            result.store(0);
        }
    });
    BOOST_REQUIRE(task.wait_for(5s) == std::future_status::ready);
    task.get();
    BOOST_CHECK_EQUAL(result.load(), 0);
}

BOOST_AUTO_TEST_CASE(read_buffer_and_eof_drain)
{

    /*
     * Read 复制交付尾部，下一次才到达终态。连接级终态由 Close 的真实收口路径
     * 发布（夹具无 owner，本地发布闭环），字节序断言与 ring 级用例互证。
     */
    auto connection = MakeConnection(nullptr, 1024);
    InputPair input;
    input.Inject("rest");
    ReceiveInto(connection, input.ring_fd);
    BOOST_REQUIRE(!connection->Close(std::make_error_code(std::errc::operation_canceled)));
    TcpConnectionHandle ico(connection);
    StartRuntime(1);
    std::atomic<int> result{-1};
    auto task = Task([&] {
        auto [first_data, first_error] = ico.CoRead(Until(1000ms));
        if (bool(first_error)) {
            result.store(1);
            return;
        }
        if (JoinBuffer(first_data) != "rest") {
            result.store(2);
            return;
        }
        auto [second_data, second_error] = ico.CoRead(Until(1000ms));
        if (second_error == bbt::infra::net::make_error_code(bbt::infra::net::NetErrc::Eof) && second_data.Empty()) {
            result.store(0);
        } else {
            result.store(4);
        }
    });
    BOOST_REQUIRE(task.wait_for(5s) == std::future_status::ready);
    task.get();
    BOOST_CHECK_EQUAL(result.load(), 0);

    /**
     * 无效句柄。
     */
    TcpConnectionHandle bad;
    BOOST_CHECK(bool(std::get<1>(bad.CoRead(Until(1ms)))));
}

BOOST_AUTO_TEST_CASE(readers_consume_only_once)
{
    auto connection = MakeConnection(nullptr, 1024);
    InputPair input;
    input.Inject("only-once");
    ReceiveInto(connection, input.ring_fd);
    Buffer first;
    BOOST_REQUIRE(!connection->TryRead(first));
    BOOST_CHECK_EQUAL(JoinBuffer(first), "only-once");
    Buffer second;
    BOOST_REQUIRE(second.WriteBytes("keep"));
    BOOST_CHECK(connection->TryRead(second) == make_error_code(NetErrc::WouldBlock));
    BOOST_CHECK_EQUAL(JoinBuffer(second), "keep");
    std::string sink;
    BOOST_CHECK(connection->TryRead(sink).status == ReadStatus::WouldBlock);
    BOOST_CHECK(sink.empty());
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
