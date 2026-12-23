/**
 * 分配失败契约：复制读取不丢字节，追加失败不提交，预留容量可复用。
 */
#define BOOST_TEST_NO_MAIN
#define BOOST_TEST_ALTERNATIVE_INIT_API
#include <boost/test/included/unit_test.hpp>

#include <bbt/infra/net/Buffer.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/interface/IConnection.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>

#include <bbt/coroutine/coroutine.hpp>

#include <sys/socket.h>
#include <unistd.h>

#include <poll.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "../SocketIdentity.hpp"

namespace {

/**
 * ---- 分配失败/计数注入（本可执行文件私有；thread_local 不污染 runtime 线程）----
 * fail_at=0 关闭；>0 时第 fail_at 次 operator new 抛 bad_alloc；calls 记录序号。
 */
thread_local int g_fail_at = 0;
thread_local int g_calls = 0;
thread_local std::size_t g_alloc_sizes[16]{};

void Arm(int index)
{
    g_calls = 0;
    for (auto& size : g_alloc_sizes) {
        size = 0;
    }
    g_fail_at = index;
}

void Disarm()
{
    g_fail_at = 0;
}

std::string AllocTrace()
{
    std::string out = "calls=" + std::to_string(g_calls) + " sizes=";
    for (int i = 0; i < g_calls && i < 16; ++i) {
        out += std::to_string(g_alloc_sizes[i]);
        out += ',';
    }
    return out;
}

// clang-format off
}
// clang-format on

void* operator new(std::size_t size)
{
    if (g_fail_at != 0) {
        const int index = ++g_calls;
        if (index <= 16) {
            g_alloc_sizes[index - 1] = size;
        }
        if (index == g_fail_at) {
            throw std::bad_alloc();
        }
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
        "net.buffer_oom");
    return future;
}

bbt::co::WaitOptions Until(std::chrono::milliseconds duration)
{
    return {std::chrono::steady_clock::now() + duration};
}

/**
 * 真实非阻塞 socketpair：注入端写入的字节供 ring/连接经同一 recv 事务入库。
 * 与 tests/net/detail/Test_net_copy_consume.cc 同一夹具形态，双进程各自独立。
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

std::shared_ptr<Connection> MakeConnection(std::size_t inbound = 4096)
{
    return ConnectionTestAccess::Make(1, inbound, 1024, 4, nullptr);
}

// clang-format off
}
// clang-format on

BOOST_AUTO_TEST_SUITE(net_buffer_oom)

/**
 * 逐序号注入覆盖快照与输出分配；失败保留已有输出、全部接收字节和重试能力。
 */
BOOST_AUTO_TEST_CASE(read_copy_oom_no_loss)
{
    StartRuntime(1);
    bool saw_error = false;
    bool saw_data = false;
    const std::string prefix(512, 'P');
    const std::string payload(2048, 'X');
    for (int index = 1; index <= 8; ++index) {
        auto state = MakeConnection(4096);
        InputPair input;
        input.Inject(payload);
        ReceiveInto(state, input.ring_fd);
        input.HalfClose();
        const auto eof = ConnectionTestAccess::Receive(state, input.ring_fd, 64 * 1024);
        BOOST_REQUIRE(eof.status == ReadStatus::Eof);
        BOOST_REQUIRE(!state->Close(std::make_error_code(std::errc::operation_canceled)));
        TcpConnectionHandle conn(state);
        std::error_code first_error;
        std::error_code retry_error;
        std::string first_data;
        std::string retry_data;
        std::size_t used_after = 0;
        bool threw = false;
        auto task = Task([&, index] {
            Buffer out;
            out.WriteBytes(prefix);
            Arm(index);
            try {
                first_error = conn.CoRead(out, Until(2000ms));
            } catch (const std::bad_alloc&) {
                threw = true;
            }
            Disarm();
            first_data = out.CopyTo();
            used_after = state->ReadableBytes();
            auto retry = conn.CoRead(Until(2000ms));
            retry_error = std::get<1>(retry);
            retry_data = std::get<0>(retry).CopyTo();
        });
        BOOST_REQUIRE(task.wait_for(10s) == std::future_status::ready);
        task.get();
        BOOST_TEST_MESSAGE(
            "read_fail_at=" << index << " threw=" << threw << " error=" << first_error.value()
                            << " used_after=" << used_after);
        BOOST_CHECK(!threw);
        if (!first_error) {
            saw_data = true;
            BOOST_CHECK_EQUAL(first_data, prefix + payload);
            BOOST_CHECK_EQUAL(used_after, 0);
            BOOST_CHECK(retry_error == make_error_code(NetErrc::Eof));
            BOOST_CHECK(retry_data.empty());
        } else {
            saw_error = true;
            BOOST_CHECK(first_error == std::make_error_code(std::errc::not_enough_memory));
            BOOST_CHECK_EQUAL(first_data, prefix);
            BOOST_CHECK_EQUAL(used_after, payload.size());
            BOOST_CHECK(!retry_error);
            BOOST_CHECK_EQUAL(retry_data, payload);
        }
    }
    BOOST_CHECK(saw_data);
    BOOST_CHECK(saw_error);
}

/**
 * recv 事务内 ring 扩容失败：零提交、错误返回、ring 不动，fd 内字节未被
 * 取走（不是丢失），同一批字节可在解除注入后完整入库并交付。
 */
BOOST_AUTO_TEST_CASE(grant_copy_append_oom_no_throw)
{

    /**
     * 逐序号注入覆盖 prepare 扩容分配点：失败时零提交、ring 不动，fd 内字节
     * 未被取走，解除注入后同一批字节完整入库交付；成功支证明字节序无重复。
     */
    const std::string payload(2048, 'R');
    bool saw_error = false;
    bool saw_commit = false;
    for (int index = 1; index <= 12 && !(saw_error && saw_commit); ++index) {
        WaitSet ring_waiters;
        ReceiveRing ring(4096, ring_waiters);
        InputPair input;
        input.Inject(payload);
        Arm(index);
        const auto received = ring.Receive(input.ring_fd, 64 * 1024);
        Disarm();
        BOOST_TEST_MESSAGE(
            "receive fail_at=" << index << " status=" << static_cast<int>(received.status) << " " << AllocTrace());
        if (received.status == ReadStatus::Error) {
            saw_error = true;
            BOOST_CHECK(received.error == std::make_error_code(std::errc::not_enough_memory));
            BOOST_CHECK_EQUAL(received.bytes, 0);
            BOOST_CHECK_EQUAL(ring.Size(), 0);

            /**
             * fd 内字节未被失败事务消费：重新入库后完整交付，无丢失、无重复。
             */
            ReceiveInto(ring, input.ring_fd);
            BOOST_CHECK_EQUAL(ring.Size(), payload.size());
        } else {
            BOOST_REQUIRE(received.status == ReadStatus::Ok);
            saw_commit = true;
            BOOST_CHECK_EQUAL(ring.Size(), payload.size());
        }
        Buffer out;
        BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
        BOOST_CHECK_EQUAL(out.CopyTo(), payload);
    }
    BOOST_CHECK(saw_error);
    BOOST_CHECK(saw_commit);
}

/**
 * 一笔 recv 事务扩容失败只影响本事务：先入库的字节保持可交付，失败重试
 * 后追加字节按序跟在其后，不出现空洞或重排。flat_buffer 的补偿原地进行、
 * 不分配，真实分配点只有首次扩容（增长过程受 max_bytes 封顶约束）；
 * grant_copy_append_oom_no_throw 已逐序号覆盖该命中点，本例验证混合时序下
 * 先入库字节在失败事务后仍可原序交付。
 */
BOOST_AUTO_TEST_CASE(staging_append_failure_keeps_bytes)
{
    const std::string payload(2048, 'Q');
    bool saw_error = false;
    for (int index = 1; index <= 12 && !saw_error; ++index) {
        WaitSet ring_waiters;
        ReceiveRing ring(4096, ring_waiters);
        InputPair input;
        input.Inject("old");
        input.Inject(payload);

        /**
         * 合并几何：首段已写未收，第二段与首段同事务扩容入库才命中分配点；
         * 失败时「old」尚未入库仍在 fd——本例证明的是失败后重取的字节流
         * 严格保持注入序（old 在前、payload 随后）。
         */
        Arm(index);
        const auto failed = ring.Receive(input.ring_fd, 64 * 1024);
        Disarm();
        if (failed.status != ReadStatus::Error) {
            continue;
        }
        saw_error = true;
        BOOST_CHECK(failed.error == std::make_error_code(std::errc::not_enough_memory));
        BOOST_CHECK_EQUAL(failed.bytes, 0);
        BOOST_CHECK_EQUAL(ring.Size(), 0);
        ReceiveInto(ring, input.ring_fd);
        Buffer out;
        BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
        BOOST_CHECK_EQUAL(out.CopyTo(), "old" + payload);
        BOOST_CHECK_EQUAL(ring.Size(), 0);
    }
    BOOST_CHECK(saw_error);
}

/**
 * ring 复用不强迫扩容：交替入库/消费两轮，第二轮在注入分配失败下仍
 * 正常完成——容量与 backing 的复用不经过新的堆分配。
 */
BOOST_AUTO_TEST_CASE(staging_reserved_capacity_reused)
{
    const std::string payload(64, 'S');
    WaitSet ring_waiters;
    ReceiveRing ring(256, ring_waiters);
    InputPair input;
    input.Inject(payload);
    ReceiveInto(ring, input.ring_fd);
    {
        Buffer out;
        BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
        BOOST_CHECK_EQUAL(out.CopyTo(), payload);
    }

    /**
     * 第二轮注入分配失败武装：事务内任何新的堆分配都会抛 bad_alloc 并
     * 以错误返回；正常完成且计数为零证明存储复用不经过新分配。
     */
    input.Inject(payload);
    Arm(1);
    const auto received = ring.Receive(input.ring_fd, 64 * 1024);
    const int calls_during_reuse = g_calls;
    Disarm();
    BOOST_REQUIRE(received.status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(calls_during_reuse, 0);
    BOOST_CHECK_EQUAL(received.bytes, payload.size());
    Buffer out;
    BOOST_REQUIRE(ring.TryCopyConsume(out).status == ReadStatus::Ok);
    BOOST_CHECK_EQUAL(out.CopyTo(), payload);
    BOOST_CHECK_EQUAL(ring.Size(), 0);
}

/**
 * ---- （修复后契约）：Buffer 拷贝已删除，OOM 悬空段形态不可达 ----
 */
BOOST_AUTO_TEST_CASE(copy_assign_deleted)
{
    static_assert(!std::is_copy_constructible_v<Buffer>, "修复后契约：Buffer 不可拷贝构造");
    static_assert(!std::is_copy_assignable_v<Buffer>, "修复后契约：Buffer 不可拷贝赋值");
    static_assert(std::is_move_constructible_v<Buffer>, "修复后契约：Buffer 可移动构造");
    static_assert(std::is_move_assignable_v<Buffer>, "修复后契约：Buffer 可移动赋值");

    /**
     * 移动语义仍可用：move 后来源为空、目标持有全部段。
     */
    WaitSet one_waiters;
    ReceiveRing one(256, one_waiters);
    InputPair input;
    input.Inject(std::string(64, 'A'));
    ReceiveInto(one, input.ring_fd);
    Buffer dest;
    BOOST_REQUIRE(one.TryCopyConsume(dest).status == ReadStatus::Ok);
    Buffer moved = std::move(dest);
    BOOST_CHECK_EQUAL(moved.Size(), 64);
    BOOST_CHECK(dest.Segments().empty());

    /**
     * move-assign：旧 backing 移交，不留旧段悬空形态。
     */
    Buffer assigned;
    assigned = std::move(moved);
    BOOST_CHECK_EQUAL(assigned.Size(), 64);
    BOOST_CHECK_EQUAL(assigned.CopyTo().front(), 'A');
    BOOST_TEST_MESSAGE("d4 copy_deleted move_ok=1");
}

/**
 * ---- （修复后契约）：backing+segments 构造已收回 private ----
 */
BOOST_AUTO_TEST_CASE(public_ctor_forge_denied)
{
    static_assert(
        !std::is_constructible_v<Buffer, std::shared_ptr<void>, std::vector<BufferSegment>>,
        "修复后契约：公共构造已收回，owning 不变量不可伪造");

    /**
     * 内部接缝仍可构造任意分段输入；不代表 Read 的复制路径。
     */
    char backing_byte = 'B';
    auto backing = std::make_shared<char>(backing_byte);
    const char* seg_ptr = backing.get();
    Buffer made =
        BufferTestAccess::Make(std::static_pointer_cast<void>(backing), std::vector<BufferSegment>{{seg_ptr, 1}});
    BOOST_CHECK(BufferTestAccess::Backing(made) == backing.get());
    BOOST_CHECK_EQUAL(made.Size(), 1);
    BOOST_CHECK_EQUAL(made.CopyTo(), "B");
    BOOST_TEST_MESSAGE("d5 forge_denied=1 test_access_make_ok=1");
}

/**
 * 交付时原 socket 存活；单连接 Close 后 owner 必须回收它，不必等 Engine 停机。
 */
BOOST_AUTO_TEST_CASE(coaccept_physical_release)
{
    struct NullHandler : RawHandler {};

    auto handler = std::make_shared<NullHandler>();
    Engine engine(handler);
    BOOST_REQUIRE(!engine.EnableAcceptHandoff(4));
    EngineConfig config;
    std::error_code addr_ec;
    const Address loopback = Address::Ip("127.0.0.1", 0, addr_ec);
    BOOST_REQUIRE(!addr_ec);
    config.listen_addresses = {loopback};
    config.runtime_progress = RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    StartRuntime(2);
    std::error_code run_error;
    std::thread runner([&] { run_error = engine.Run(config); });

    struct RunnerGuard {
        Engine& engine;
        std::thread& thread;

        ~RunnerGuard()
        {
            (void)engine.Close();
            if (thread.joinable()) {
                thread.join();
            }
        }
    } guard{engine, runner};

    BOOST_REQUIRE(WaitUntil([&] { return engine.Phase() == EnginePhase::Running; }, 3000ms));
    std::vector<Address> addresses;
    BOOST_REQUIRE(!engine.LocalAddresses(addresses));
    BOOST_REQUIRE(!addresses.empty());

    auto socket = std::make_shared<bbt_net_test::SocketIdentity>();
    auto task = Task([&engine, socket] {
        auto res = engine.CoAccept(Until(3000ms));
        BOOST_REQUIRE(!res.error);
        BOOST_REQUIRE(res.connection.Valid());
        auto raw = res.connection.Raw();
        *socket = bbt_net_test::SocketIdentity(EngineTestAccess::FirstConnectionFd(engine));
        BOOST_REQUIRE(socket->IsOpen());
        BOOST_CHECK(!ConnectionTestAccess::OwnerReclaimed(*raw));
        BOOST_REQUIRE(!res.connection.Close());
    });
    std::error_code ec;
    NativeSocket client = NativeSocket::Open(AddressFamily::IPv4, SocketType::Stream, ec);
    BOOST_REQUIRE(!ec);
    const auto conn_err = client.Connect(addresses[0]);
    BOOST_CHECK(!conn_err || conn_err.value() == EINPROGRESS || conn_err.value() == EWOULDBLOCK);
    pollfd pfd{static_cast<int>(client.Handle()), POLLOUT, 0};
    BOOST_REQUIRE(::poll(&pfd, 1, 3000) > 0);
    BOOST_REQUIRE(!client.PendingError());
    BOOST_REQUIRE(task.wait_for(10s) == std::future_status::ready);
    task.get();

    /**
     * 在 native 线程观察，避免占住可能与测试协程同槽的 owner driver。
     */
    BOOST_CHECK(WaitUntil([&] { return socket->IsClosed(); }, 3000ms));
    BOOST_CHECK(engine.Phase() == EnginePhase::Running);
    (void)client.Close();
    (void)engine.Close();
    runner.join();
    BOOST_CHECK(!run_error);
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
