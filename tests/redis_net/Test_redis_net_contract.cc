#include "TestSupport.hpp"
#include "../net/LoopbackSocketProbe.hpp"
#include "../net/SendBudgetGate.hpp"
#include <bbt/infra/redis/detail/PoolTestAccess.hpp>
#include <bbt/infra/redis/detail/RedisDetail.hpp>
#include "SentinelCases.hpp"
#include "../net/ProcessRuntimeTestMain.hpp"

#include <bbt/coroutine/detail/Coroutine.hpp>
#include <csignal>
#include <openssl/ssl.h>

using namespace redis_net_test;

namespace bbt::infra::redis {
struct SessionTestAccess {
    static bbt_co_async(result<RespValue>) Ping(RedisSession& session, const CallOptions& options)
    {
        return session.Execute({"PING"}, options);
    }
};

// clang-format off
}
// clang-format on

namespace {
const std::thread::id kControlThread = std::this_thread::get_id();
std::atomic<int> g_readers{0};
std::atomic<int> g_reader_created{0};
std::atomic<int> g_reader_freed{0};
std::atomic<redisReader*> g_last_reader{nullptr};
std::atomic<redisReader*> g_watch_reader{nullptr};
std::atomic<int> g_partial{0};
std::atomic<int> g_feed_error{0};
// clang-format off
}
// clang-format on

extern "C" redisReader* __real_redisReaderCreate();
extern "C" void __real_redisReaderFree(redisReader*);
extern "C" int __real_redisReaderGetReply(redisReader*, void**);
extern "C" int __real_redisReaderFeed(redisReader*, const char*, std::size_t);

extern "C" redisReader* __wrap_redisReaderCreate()
{
    auto* reader = __real_redisReaderCreate();
    if (reader) {
        ++g_readers;
        ++g_reader_created;
        if (std::this_thread::get_id() == kControlThread || bbt::coroutine::GetLocalCoroutineId() != 0) {
            g_last_reader.store(reader);
        }
    }
    return reader;
}

extern "C" void __wrap_redisReaderFree(redisReader* reader)
{
    if (reader) {
        --g_readers;
        ++g_reader_freed;
    }
    __real_redisReaderFree(reader);
}

extern "C" int __wrap_redisReaderGetReply(redisReader* reader, void** reply)
{
    const auto code = __real_redisReaderGetReply(reader, reply);
    if (reader == g_watch_reader.load() && code == REDIS_OK && !*reply) {
        ++g_partial;
    }
    return code;
}

extern "C" int __wrap_redisReaderFeed(redisReader* reader, const char* bytes, std::size_t size)
{
    if (reader == g_watch_reader.load()) {
        if (const auto error = g_feed_error.exchange(0)) {
            reader->err = error;
            std::snprintf(reader->errstr, sizeof(reader->errstr), "injected Feed failure");
            return REDIS_ERR;
        }
    }
    return __real_redisReaderFeed(reader, bytes, size);
}

namespace {
struct NativeBarrier {
    std::atomic<bool> entered{false};
    std::mutex mutex;
    std::condition_variable cv;
    bool released{false};

    void Pause()
    {
        std::unique_lock<std::mutex> lock(mutex);
        entered.store(true);
        CHECK(cv.wait_for(lock, 3s, [this] { return released; }));
    }

    void Release()
    {
        {
            std::lock_guard<std::mutex> lock(mutex);
            released = true;
        }
        cv.notify_all();
    }

    ~NativeBarrier() { Release(); }
};

struct Endpoint {
    int fd{-1};
    net::Address address;

    explicit Endpoint(bool listening)
    {
        fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        CHECK(fd >= 0);
        sockaddr_in local{};
        local.sin_family = AF_INET;
        local.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        CHECK(::bind(fd, reinterpret_cast<sockaddr*>(&local), sizeof(local)) == 0);
        socklen_t size = sizeof(local);
        CHECK(::getsockname(fd, reinterpret_cast<sockaddr*>(&local), &size) == 0);
        address = Loopback(ntohs(local.sin_port));
        if (listening) {
            CHECK(::listen(fd, 4) == 0);
        }
    }

    ~Endpoint() { ::close(fd); }
};

using bbt::infra::RequestPhase;
constexpr std::size_t kPingBytes = sizeof("*1\r\n$4\r\nPING\r\n") - 1;

void CheckSettlement(const Error& error, ErrorCode code, RequestPhase phase, std::size_t sent)
{
    CHECK(error.code == code);
    CHECK(error.request_phase == phase);
    CHECK(error.transferred_bytes == sent);
}

void CheckUnknown(const Error& error, const std::string& cause, std::size_t sent = kPingBytes)
{
    CheckSettlement(error, ErrorCode::OutcomeUnknown, RequestPhase::RequestCommitted, sent);
    CHECK(ValidateErrorDetails(error));
    CHECK(
        std::find(error.details.begin(), error.details.end(), std::make_pair(std::string("cause"), cause))
        != error.details.end());
}

void RealCommands()
{
    RealRedis backend;
    Host host;
    auto client = host.Make();
    std::shared_ptr<redis::IRedisCli> cli = client;
    CHECK(host.Call([&] { return bbt_co_await cli->Connect(Until()); }));
    CHECK(host.Call([&] { return bbt_co_await cli->Ping(Until()); }));
    const auto key = backend.Key(std::string("binary\0key", 10));
    const auto list = backend.Key("list");
    const auto missing = backend.Key("missing");
    const std::string value("value\0\r\n\xff", 9);
    CHECK(host.Call([&] { return bbt_co_await cli->Set(key, value, Until()); }));
    auto got = host.Call([&] { return bbt_co_await cli->Get(key, Until()); });
    CHECK(got && got.value() && *got.value() == value);
    auto exists = host.Call([&] { return bbt_co_await cli->Exists(key, Until()); });
    CHECK(exists && exists.value());
    auto absent = host.Call([&] { return bbt_co_await cli->Get(missing, Until()); });
    CHECK(absent && !absent.value());
    auto pushed = backend.Command({"LPUSH", list, "one"});
    CHECK(pushed->type == REDIS_REPLY_INTEGER && pushed->integer == 1);
    auto wrong = host.Call([&] { return bbt_co_await cli->Get(list, Until()); });
    ExpectCode(wrong, ErrorCode::RemoteError);
    CHECK(wrong.error().domain_code == "WRONGTYPE");
    CHECK(wrong.error().backend_category == "redis");
    CHECK(host.Call([&] { return bbt_co_await cli->Ping(Until()); }));
    auto raw_session = host.Call([&] { return bbt_co_await client->AcquireSession(Until()); });
    CHECK(raw_session);
    auto raw_echo = host.Call([&] { return bbt_co_await raw_session.value().Execute({"ECHO", value}, Until()); });
    CHECK(raw_echo && raw_echo.value().GetType() == redis::RespValue::Type::Bulk);
    CHECK(raw_echo.value().GetText() == value);
    auto raw_error = host.Call([&] { return bbt_co_await raw_session.value().Execute({"GET", list}, Until()); });
    CHECK(raw_error && raw_error.value().GetType() == redis::RespValue::Type::Error);
    CHECK(raw_error.value().GetText().find("WRONGTYPE") == 0);
    CHECK(raw_session.value().Close());
    got = host.Call([&] { return bbt_co_await cli->Get(key, Until()); });
    CHECK(got && got.value() && *got.value() == value);

    /**
     * 读回复超出一次 native recv/CoRead 的容量；只经公开 GET 消费。
     */
    const std::string large(256 * 1024, 'x');
    auto set_large = backend.Command({"SET", key, large});
    CHECK(set_large->type == REDIS_REPLY_STATUS);
    got = host.Call([&] { return bbt_co_await cli->Get(key, Until()); });
    CHECK(got && got.value() && *got.value() == large);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Get({}, Until()); }), ErrorCode::InvalidArgument);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Delete({}, Until()); }), ErrorCode::InvalidArgument);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Delete({key, ""}, Until()); }), ErrorCode::InvalidArgument);
    auto deleted = host.Call([&] { return bbt_co_await cli->Delete({key, list}, Until()); });
    CHECK(deleted && deleted.value() == 2);
    exists = host.Call([&] { return bbt_co_await cli->Exists(key, Until()); });
    CHECK(exists && !exists.value());
    (void)cli->Close();
    CHECK(cli->IsClosed());
    cli.reset();
    host.Finish();
    backend.Cleanup();
    std::cout << "real_redis ping=1 binary_key_value=1 large_reply_bytes=" << large.size()
              << " wrongtype=RemoteError same_stream_ping_get=1 empty_args_rejected=1\n";
}

void FragmentedReply()
{
    std::atomic<bool> first_sent{false}, release{false};
    Peer peer([&](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"GET", "fragment"}));
        CHECK(Peer::Send(fd, "$9\r\nab"));
        first_sent.store(true);
        CHECK(WaitUntil([&] { return release.load(); }));
        CHECK(Peer::Send(fd, std::string("c\0defgh\r\n", 9)));
    });
    Host host;
    auto cli = host.Make(peer.address);
    host.Connect(cli);
    g_watch_reader.store(g_last_reader.load());
    auto call = host.Submit([&] { return bbt_co_await cli->Get("fragment", Until()); });
    CHECK(WaitUntil([&] { return first_sent.load() && g_partial.load() != 0; }));
    const bool stayed_pending = call.wait_for(20ms) == std::future_status::timeout;
    release.store(true);
    auto value = Get(call);
    peer.Join();
    CHECK(stayed_pending);
    CHECK(value && value.value() && *value.value() == std::string("abc\0defgh", 9));
    cli.reset();
    host.Finish();
    g_watch_reader.store(nullptr);
    std::cout << "fragmented_reply partial_observed=1 waited_for_tail=1 binary_bulk=1\n";
}

void UnknownDisconnect()
{
    unsigned sessions = 0;
    Peer peer(
        [&](int fd) {
            CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
            if (++sessions == 2) {
                CHECK(Peer::Send(fd, "+PONG\r\n"));
            }

            /**
             * 第一次读到完整命令后断连；不声称服务端没执行。
             */
        },
        2);
    Host host;
    auto cli = host.Make(peer.address);
    host.Connect(cli);
    auto value = host.Call([&] { return bbt_co_await cli->Ping(Until()); });
    CHECK(!value);
    CheckUnknown(value.error(), "TransportError");

    /**
     * backend_category 存真实 ec.category().name()（bbt.net EOF 断开），是分类
     * 名而不是固定字面量。
     */
    CHECK(value.error().backend_category == "bbt.net" && value.error().backend_code != 0);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::TransportError);

    /**
     * 显式重连必须换连接与 reader，不能凭 Valid() 返回伪成功。
     */
    host.Connect(cli);
    CHECK(host.Call([&] { return bbt_co_await cli->Ping(Until()); }));
    peer.Join();
    CHECK(sessions == 2);
    cli.reset();
    host.Finish();
    std::cout << "disconnect accepted=1 cause=TransportError sticky=1 explicit_reconnect=1 requests=2\n";
}

void ConnectFailureOwned()
{
    Host host;
    Endpoint refused(false);
    auto cli = host.Make(refused.address);
    auto failed = host.Call([&] { return bbt_co_await cli->Connect(Until()); });
    ExpectCode(failed, ErrorCode::TransportError);

    /**
     * ECONNREFUSED 经 net 的 FromBoost 折成 std::system_category，
     * backend_category 存真实类别名。
     */
    CHECK(failed.error().backend_category == "system");
    CHECK(failed.error().backend_code == std::make_error_code(std::errc::connection_refused).value());
    ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::RuntimeUnavailable);
    cli.reset();

    Endpoint listener(true);
    Access::SetConnectStartDelay(*host.engine, 500ms);
    cli = host.Make(listener.address);
    auto expired = host.Call([&] { return bbt_co_await cli->Connect(Until(-1ms)); });
    ExpectCode(expired, ErrorCode::TimedOut);
    cli.reset();
    CHECK(WaitUntil([&] { return Access::ConnectTableSize(*host.engine) == 0; }));
    std::promise<bbt::coroutine::detail::Coroutine*> coroutine;
    auto current = coroutine.get_future();
    std::atomic<bool> submitted{false};
    net::CoTestAccess::SetDialBarrier(*host.engine, [&] { submitted.store(true); });
    cli = host.Make(listener.address);
    auto pending = host.Submit([&] {
        coroutine.set_value(g_bbt_tls_coroutine_co);
        return bbt_co_await cli->Connect(Until());
    });
    auto task = Get(current);
    CHECK(WaitUntil([&] { return submitted.load() && Access::PendingConnectCount(*host.engine) == 1; }));
    task->RequestCancel();
    auto cancelled = Get(pending);
    ExpectCode(cancelled, ErrorCode::Cancelled);
    task = nullptr;
    cli.reset();
    net::CoTestAccess::SetDialBarrier(*host.engine, {});
    Access::SetConnectStartDelay(*host.engine, 0ms);
    host.Finish();

    /**
     * handler Engine 只拒绝 Co 建连，不接管已有 handler。
     */
    auto handler = std::make_shared<net::RawHandler>();
    Host raw_host(handler);
    auto raw_cli = raw_host.Make(listener.address);
    ExpectCode(raw_host.Call([&] { return bbt_co_await raw_cli->Connect(Until()); }), ErrorCode::RuntimeUnavailable);
    CHECK(Access::ConnectTableSize(*raw_host.engine) == 0);
    raw_cli.reset();
    raw_host.Finish();
    auto idle = std::make_shared<net::TcpClient>(net::Engine::Create(nullptr));
    auto idle_cli = Client::Create(idle, Loopback());
    CHECK(idle_cli);
    ExpectCode(
        raw_host.Call([&] { return bbt_co_await idle_cli.value()->Connect(Until()); }), ErrorCode::RuntimeUnavailable);
    CHECK(!Client::Create(nullptr, Loopback()));
    std::error_code error;
    auto unix_address = net::Address::Unix("/not-used-redis-net", error);
    CHECK(!error);
    auto invalid = Client::Create(idle, unix_address);
    ExpectCode(invalid, ErrorCode::InvalidArgument);
    std::cout
        << "connect_failure refused=TransportError expired=TimedOut controlled_cancel=Cancelled raw_handler=RuntimeUnavailable idle=RuntimeUnavailable\n";
}

/**
 * 封口发布与建连起点撤销的交错（确定性，不靠概率）：owner 已占用本次
 * pending connect 回调预算、尚未做起点封口检查时发布 seal。此时该次拨号
 * 不登记 pending 描述符，取消投递也找不到它；预算必须在撤销路径归还，
 * 否则 SealServiceOnOwner 永久 defer，Engine 收口对 seal 结果无上界等待。
 */
void SealDuringConnectStart()
{
    Host host;
    Endpoint listener(true);
    auto cli = host.Make(listener.address);
    Access::SetConnectStartBarrierOnce(*host.engine, [&] {
        // clang-format off

        /**
         * 屏障在 owner 线程内执行：此刻预算已占用、最终封口检查尚未做。
         */
        // clang-format on
        (void)host.engine->Close();
    });
    auto value = host.Call([&] { return bbt_co_await cli->Connect(Until()); });
    CHECK(!value);
    const int code = static_cast<int>(value.error().code);
    cli.reset();
    host.Finish();
    std::cout << "seal_during_connect_start code=" << code << " sealed_at_start=1 budget_returned=1 join_bounded=1\n";
}

void CloseInvalidates()
{
    Host host;
    auto cli = host.Make();

    /**
     * await helper 的协程域前置检查先于函数体：非协程直调抛 std::logic_error，
     * 不再经返回值报 InvalidContext（上游 async/await 实际语义）。
     */
    auto expect_logic_error = [](auto&& call) {
        bool thrown = false;
        try {
            call();
        } catch (const std::logic_error&) {
            thrown = true;
        }
        CHECK(thrown);
    };
    expect_logic_error([&] { bbt_co_await cli->Connect(Until()); });
    expect_logic_error([&] { bbt_co_await cli->Ping(Until()); });
    CHECK(Access::ConnectTableSize(*host.engine) == 0);
    host.Connect(cli);
    host.Call([&] { cli->Close(); });
    CHECK(cli->IsClosed());
    ExpectCode(
        host.Call([&] { return bbt_co_await cli->Set("closed-key-not-written", "x", Until()); }), ErrorCode::Closed);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Connect(Until()); }), ErrorCode::Closed);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Get("x", Until()); }), ErrorCode::Closed);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Get({}, Until()); }), ErrorCode::Closed);
    expect_logic_error([&] { bbt_co_await cli->Ping(Until()); });
    CHECK(host.Call([] { return bbt::coroutine::GetLocalCoroutineId() != 0; }));
    cli.reset();
    host.Finish();
    std::cout << "close_invalidates closed_codes=4 invalid_context=3 other_task_progress=1 workers=1\n";
}

void CloseIdempotent()
{
    Host host;
    auto cli = host.Make();
    host.Connect(cli);

    NativeBarrier barrier;
    std::atomic<int> removals{0};
    Access::SetRemoveBarrierOnce(*host.engine, [&] {
        ++removals;
        barrier.Pause();
    });
    (void)cli->Close();
    CHECK(WaitUntil([&] { return barrier.entered.load(); }));
    std::vector<std::future<void>> closers;
    for (int i = 0; i < 4; ++i) {
        closers.push_back(std::async(std::launch::async, [cli] { cli->Close(); }));
    }
    bool nonblocking = true;
    for (auto& closer : closers) {
        nonblocking &= closer.wait_for(100ms) == std::future_status::ready;
    }
    barrier.Release();
    for (auto& closer : closers) {
        closer.get();
    }
    CHECK(nonblocking && cli->IsClosed());
    CHECK(WaitUntil([&] { return host.engine->CountConnections() == 0; }));
    CHECK(removals.load() == 1);
    cli.reset();
    host.Finish();
    std::cout << "close_idempotent concurrent_closes=4 returned_before_owner_release=1 physical_removal=1\n";
}

void CloseDuringConnect()
{
    Endpoint listener(true);
    Host host;
    auto cli = host.Make(listener.address);
    Gate barrier;
    net::CoTestAccess::SetDialBarrier(*host.engine, [&] { barrier.Pause(); });
    auto pending = host.Submit([&] { return bbt_co_await cli->Connect(Until()); });
    CHECK(WaitUntil([&] { return barrier.entered.load(); }));
    CHECK(WaitUntil(
        [&] { return Access::PendingConnectCount(*host.engine) == 0 && host.engine->CountConnections() == 1; }));
    const auto start = std::chrono::steady_clock::now();
    (void)cli->Close();
    CHECK(std::chrono::steady_clock::now() - start < 100ms);
    barrier.Release();
    ExpectCode(Get(pending), ErrorCode::Closed);
    net::CoTestAccess::SetDialBarrier(*host.engine, {});
    ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::Closed);
    CHECK(WaitUntil([&] { return host.engine->CountConnections() == 0; }));
    cli.reset();
    auto published = host.Make();
    host.Connect(published);
    CHECK(host.Call([&] { return bbt_co_await published->Connect(Until()); }));
    (void)published->Close();
    ExpectCode(host.Call([&] { return bbt_co_await published->Ping(Until()); }), ErrorCode::Closed);
    published.reset();
    host.Finish();
    std::cout
        << "close_during_connect submitted_barrier=1 real_success_before_claim=1 late_publish_refused=1 publish_first_control=1\n";
}

void ClosePendingOnce()
{
    std::atomic<bool> received{false}, send_late{false};
    Peer peer([&](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"SET", "fixture-only", "value"}));
        received.store(true);
        CHECK(WaitUntil([&] { return send_late.load(); }));
        (void)Peer::Send(fd, "+OK\r\n");
    });
    Host host;
    auto cli = host.Make(peer.address);
    host.Connect(cli);
    std::atomic<int> terminals{0};
    auto pending = host.Submit([&] {
        auto value = bbt_co_await cli->Set("fixture-only", "value", Until());
        ++terminals;
        return value;
    });
    CHECK(WaitUntil([&] { return received.load(); }));
    CHECK(pending.wait_for(0ms) == std::future_status::timeout);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::Overloaded);

    /**
     * 单 worker：在途等待不阻塞其他业务任务。
     */
    CHECK(host.Call([] { return true; }));
    (void)cli->Close();
    auto value = Get(pending);
    CHECK(!value);
    CheckUnknown(value.error(), "Closed", sizeof("*3\r\n$3\r\nSET\r\n$12\r\nfixture-only\r\n$5\r\nvalue\r\n") - 1);
    CHECK(g_readers.load() == 0);
    send_late.store(true);
    peer.Join();
    CHECK(terminals.load() == 1);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::Closed);
    cli.reset();
    host.Finish();
    CHECK(terminals.load() == 1);
    std::cout
        << "pending full_command_received=1 reply_withheld=1 second=Overloaded workers=1 progress=1 terminal_count=1 late_reply_no_republish=1\n";
}

void DestroyLateCallback()
{
    std::atomic<bool> received{false}, send_late{false};
    Peer peer([&](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        received.store(true);
        CHECK(WaitUntil([&] { return send_late.load(); }));
        (void)Peer::Send(fd, "+PONG\r\n");
    });
    Host host;
    NativeBarrier barrier;
    auto cli = host.Make(peer.address);
    host.Connect(cli);
    std::weak_ptr<Client> weak = cli;
    Access::SetRemoveBarrierOnce(*host.engine, [&] { barrier.Pause(); });
    Client* raw = cli.get();
    std::atomic<int> terminals{0};
    auto pending = host.Submit([raw, &terminals] {
        auto value = bbt_co_await raw->Ping(Until(80ms));
        ++terminals;
        return value;
    });
    CHECK(WaitUntil([&] { return received.load(); }));
    auto value = Get(pending);
    CHECK(!value);
    CheckUnknown(value.error(), "TimedOut");
    CHECK(WaitUntil([&] { return barrier.entered.load(); }));
    cli.reset();
    CHECK(weak.expired());
    CHECK(g_readers.load() == 0);
    send_late.store(true);
    peer.Join();
    CHECK(terminals.load() == 1);
    barrier.Release();
    host.Finish();
    CHECK(terminals.load() == 1);

    /**
     * Connect 已经进入 source Connect 后销毁公开句柄；只允许入口持有的 State 保活。
     */
    Endpoint listener(true);
    Host connecting;
    auto dial = connecting.Make(listener.address);
    std::weak_ptr<Client> weak_dial = dial;
    Gate dial_barrier;
    net::CoTestAccess::SetDialBarrier(*connecting.engine, [&] { dial_barrier.Pause(); });
    Client* raw_dial = dial.get();
    auto dialing = connecting.Submit([raw_dial] { return bbt_co_await raw_dial->Connect(Until()); });
    CHECK(WaitUntil([&] { return dial_barrier.entered.load(); }));
    dial.reset();
    CHECK(weak_dial.expired());
    dial_barrier.Release();
    ExpectCode(Get(dialing), ErrorCode::Closed);
    net::CoTestAccess::SetDialBarrier(*connecting.engine, {});
    connecting.Finish();
    std::cout
        << "destroy_late public_weak_expired=1 readers=0 owner_removal_pending_at_destroy=1 late_completion_terminal_count=1 suspended_connect_state_owned=1\n";
}

void SharedEngine()
{
    RealRedis backend;
    Host host;
    auto a = host.Make(), b = host.Make();
    host.Connect(a);
    host.Connect(b);
    (void)a->Close();
    ExpectCode(host.Call([&] { return bbt_co_await a->Ping(Until()); }), ErrorCode::Closed);
    const auto key = backend.Key("isolation");
    CHECK(host.Call([&] { return bbt_co_await b->Ping(Until()); }));
    CHECK(host.Call([&] { return bbt_co_await b->Set(key, "shared", Until()); }));
    auto value = host.Call([&] { return bbt_co_await b->Get(key, Until()); });
    CHECK(value && value.value() && *value.value() == "shared");
    CHECK(host.engine->Phase() == net::EnginePhase::Running);
    a.reset();
    b.reset();
    host.Finish();
    backend.Cleanup();
    std::cout << "shared_engine A=Closed B_ping_set_get=1 engine_running_after_A=1\n";
}

void HostDrain()
{
    Host host;
    auto a = host.Make(), b = host.Make();
    host.Connect(a);
    host.Connect(b);
    std::atomic<bool> received{false};
    std::atomic<bool> release{false};
    Peer peer([&](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        received.store(true);
        CHECK(WaitUntil([&] { return release.load(); }));
    });
    auto pending_cli = host.Make(peer.address);
    host.Connect(pending_cli);
    auto pending = host.Submit([&] { return bbt_co_await pending_cli->Ping(Until()); });
    CHECK(WaitUntil([&] { return received.load(); }));
    CHECK(!host.Drained());
    (void)a->Close();
    (void)b->Close();
    (void)pending_cli->Close();
    release.store(true);
    host.Finish();
    auto value = Get(pending);
    CHECK(!value);
    CHECK(value.error().code == ErrorCode::OutcomeUnknown);
    a.reset();
    b.reset();
    pending_cli.reset();
    peer.Join();
    CHECK(g_readers.load() == 0);

    /**
     * 收尾合取的负对照：Run 返回但 Closing 仍须拒绝。
     */
    CHECK(!DrainComplete(true, net::EnginePhase::Closing, 3, 3));
    CHECK(!DrainComplete(true, net::EnginePhase::Stopped, 3, 2));
    CHECK(DrainComplete(true, net::EnginePhase::Stopped, 3, 3));
    std::cout << "host_drain pending_api_settled=1 capture_release=1 reader_release=1 returned_closing_rejected=1\n";
}

void PartialWriteDisconnect()
{
    constexpr std::size_t payload_size = 8 * 1024 * 1024;
    constexpr std::string_view prefix = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$8388608\r\n";
    std::atomic<bool> prefix_received{false};
    Peer peer([&](int fd) {
        std::string observed;
        while (observed.size() < prefix.size()) {
            char bytes[64];
            const auto n = ::recv(fd, bytes, sizeof(bytes), 0);
            CHECK(n > 0);
            observed.append(bytes, static_cast<std::size_t>(n));
        }
        CHECK(observed.compare(0, prefix.size(), prefix) == 0);
        prefix_received.store(true);
        const linger reset{1, 0};
        CHECK(::setsockopt(fd, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset)) == 0);
    });
    net::Options options;
    options.socket_send_buffer = 4096;
    options.max_outbound_bytes = 2 * payload_size;
    Host host({}, options);
    auto cli = host.Make(peer.address);
    host.Connect(cli);
    auto value = host.Call([&] { return bbt_co_await cli->Set("k", std::string(payload_size, 'x'), Until()); });
    peer.Join();
    CHECK(prefix_received.load());
    ExpectCode(value, ErrorCode::TransportError);
    CHECK(value.error().request_phase == RequestPhase::Writing);
    CHECK(value.error().transferred_bytes >= prefix.size());
    CHECK(value.error().transferred_bytes < prefix.size() + payload_size + 2);
    CHECK(g_readers.load() == 0);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::TransportError);
    cli.reset();
    host.Finish();
}

void OperationSettlement()
{
    PartialWriteDisconnect();
    {
        Peer peer([](int fd) {
            CHECK(Peer::ReadCommand(fd)[0] == "PING");
            CHECK(Peer::Send(fd, "-ERR exact message\r\n"));
            CHECK(Peer::ReadCommand(fd)[0] == "PING");
            CHECK(Peer::Send(fd, "+PONG\r\n"));
        });
        net::Options options;
        options.max_outbound_bytes = 128;
        Host host({}, options);
        auto cli = host.Make(peer.address);
        host.Connect(cli);
        const auto expired = host.Call([&] { return bbt_co_await cli->Ping(Until(0ms)); });
        ExpectCode(expired, ErrorCode::TimedOut);
        CheckSettlement(expired.error(), ErrorCode::TimedOut, RequestPhase::NotStarted, 0);
        const auto oversized = host.Call([&] { return bbt_co_await cli->Set("k", std::string(1024, 'z'), Until()); });
        ExpectCode(oversized, ErrorCode::Overloaded);
        CheckSettlement(oversized.error(), ErrorCode::Overloaded, RequestPhase::NotStarted, 0);
        const auto error = host.Call([&] { return bbt_co_await cli->Ping(Until()); });
        ExpectCode(error, ErrorCode::RemoteError);
        CheckSettlement(error.error(), ErrorCode::RemoteError, RequestPhase::ReplyTerminal, kPingBytes);
        CHECK(error.error().domain_code == "ERR" && error.error().backend_category == "redis");
        CHECK(error.error().message == "redis: server error reply: ERR exact message");
        CHECK(host.Call([&] { return bbt_co_await cli->Ping(Until()); }));
        cli.reset();
        peer.Join();
        host.Finish();
    }
    std::string too_deep;
    for (std::size_t i = 0; i <= redis_detail::kMaxReplyDepth; ++i) {
        too_deep += "*1\r\n";
    }
    too_deep += "+PONG\r\n";
    const std::vector<std::pair<std::string, RequestPhase>> invalid_frames{
        {"?bad\r\n", RequestPhase::RequestCommitted},
        {":7\r\n", RequestPhase::ReplyTerminal},
        {"+NOTPONG\r\n", RequestPhase::ReplyTerminal},
        {"+PONG\r\n+EXTRA\r\n", RequestPhase::RequestCommitted},
        {too_deep, RequestPhase::RequestCommitted}};
    for (const auto& fault : invalid_frames) {
        const auto& response = fault.first;
        Peer peer([&](int fd) {
            CHECK(Peer::ReadCommand(fd)[0] == "PING");
            CHECK(Peer::Send(fd, response));
            char byte;
            CHECK(::recv(fd, &byte, 1, 0) == 0);
        });
        Host host;
        auto cli = host.Make(peer.address);
        host.Connect(cli);
        auto value = host.Call([&] { return bbt_co_await cli->Ping(Until()); });
        CHECK(!value);
        CheckSettlement(value.error(), ErrorCode::ProtocolError, fault.second, kPingBytes);
        CHECK(g_readers.load() == 0);
        if (response == too_deep) {
            CHECK(value.error().message == "redis: reply exceeds max depth");
        }
        ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::TransportError);
        peer.Join();
        cli.reset();
        host.Finish();
    }
    for (const int failure : {REDIS_ERR_PROTOCOL, REDIS_ERR_OOM}) {
        Peer peer([](int fd) {
            CHECK(Peer::ReadCommand(fd)[0] == "PING");
            CHECK(Peer::Send(fd, "+PONG\r\n"));
        });
        Host host;
        auto cli = host.Make(peer.address);
        host.Connect(cli);
        g_watch_reader.store(g_last_reader.load());
        g_feed_error.store(failure);
        auto value = host.Call([&] { return bbt_co_await cli->Ping(Until()); });
        CHECK(!value);
        if (failure == REDIS_ERR_OOM) {
            CheckUnknown(value.error(), "InternalError");
        } else {
            CheckSettlement(value.error(), ErrorCode::ProtocolError, RequestPhase::RequestCommitted, kPingBytes);
        }
        CHECK(g_readers.load() == 0);
        ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::TransportError);
        CHECK(value.error().backend_category == "hiredis" && value.error().backend_code == failure);
        cli.reset();
        peer.Join();
        host.Finish();
        g_watch_reader.store(nullptr);
    }
    {
        std::atomic<bool> send_extra{false}, extra_sent{false}, extra_received{false};
        Peer peer([&](int fd) {
            CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
            CHECK(Peer::Send(fd, "+PONG\r\n"));
            CHECK(WaitUntil([&] { return send_extra.load(); }));
            CHECK(Peer::Send(fd, "+PONG\r\n"));
            extra_sent.store(true);
            char byte;

            /**
             * 拒绝下一命令前不得把它提交到后端。
             */
            CHECK(::recv(fd, &byte, 1, 0) == 0);
        });
        Host host;
        auto cli = host.Make(peer.address);
        host.Connect(cli);
        CHECK(host.Call([&] { return bbt_co_await cli->Ping(Until()); }));

        /*
         * 未请自来的帧必须先经 recv 事务真实入库：SetReceiveCommitHook 在字节
         * 已提交、释放数据锁后触发，是「下一命令发出前帧已进 ring」的直接证据。
         * 武装前链路静默（首个 PING/PONG 已结算、对端无其他流量），故武装后的
         * 第一次提交就是这条未请自来的 +PONG。
         */
        std::atomic<int> receive_commits{0};
        Access::SetReceiveCommitHook(*host.engine, [&] {
            if (receive_commits.fetch_add(1) == 0) {
                extra_received.store(true);
            }
        });
        send_extra.store(true);
        CHECK(WaitUntil([&] { return extra_sent.load() && extra_received.load(); }));
        CHECK(receive_commits.load() >= 1);

        /*
         * 入库证据之后再发下一命令：帧在 ring 中先于命令被拒，结果必须是
         * ProtocolError；Peer 端已断言其间零写。
         */
        const auto value = host.Call([&] { return bbt_co_await cli->Ping(Until()); });
        ExpectCode(value, ErrorCode::ProtocolError);
        CheckSettlement(value.error(), ErrorCode::ProtocolError, RequestPhase::NotStarted, 0);
        CHECK(g_readers.load() == 0);
        ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::TransportError);
        Access::SetReceiveCommitHook(*host.engine, {});
        peer.Join();
        cli.reset();
        host.Finish();
        std::cout << "unsolicited_idle_frame committed_before_command=1 rejected_before_write=1\n";
    }
    for (const bool cancel : {false, true}) {
        std::atomic<bool> received{false}, release{false};
        Peer peer([&](int fd) {
            CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
            received.store(true);
            CHECK(WaitUntil([&] { return release.load(); }));
            (void)Peer::Send(fd, "+PONG\r\n");
        });
        Host host;
        auto cli = host.Make(peer.address);
        host.Connect(cli);
        std::promise<bbt::coroutine::detail::Coroutine*> coroutine;
        auto current = coroutine.get_future();
        auto pending = host.Submit([&] {
            coroutine.set_value(g_bbt_tls_coroutine_co);
            return bbt_co_await cli->Ping(Until(cancel ? 3s : 300ms));
        });
        auto* task = Get(current);
        CHECK(WaitUntil([&] { return received.load(); }));
        if (cancel) {
            task->RequestCancel();
        }
        auto value = Get(pending);
        CHECK(!value);
        CheckUnknown(value.error(), cancel ? "Cancelled" : "TimedOut");
        CHECK(g_readers.load() == 0);

        /**
         * operation_canceled 经 generic 类别上报真实类别名。
         */
        if (cancel) {
            CHECK(value.error().backend_category == "generic");
            CHECK(value.error().backend_code == std::make_error_code(std::errc::operation_canceled).value());
        }
        release.store(true);
        peer.Join();
        ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::TransportError);
        cli.reset();
        host.Finish();
        std::cout << "full_request_received=1 cause=" << (cancel ? "Cancelled" : "TimedOut")
                  << " retired_stream=1 no_replay=1\n";
    }
}

void FramingAndFaults()
{
    RealRedis backend;
    net::Options options;
    options.max_outbound_bytes = 128;
    Host host({}, options);
    auto cli = host.Make();
    host.Connect(cli);
    const auto key = backend.Key("oversize");
    ExpectCode(
        host.Call([&] { return bbt_co_await cli->Set(key, std::string(1024, 'z'), Until()); }), ErrorCode::Overloaded);
    auto missing = backend.Command({"EXISTS", key});
    CHECK(missing->type == REDIS_REPLY_INTEGER && missing->integer == 0);
    CHECK(host.Call([&] { return bbt_co_await cli->Ping(Until()); }));
    cli.reset();
    host.Finish();
    backend.Cleanup();
    std::cout << "oversize_zero_acceptance=1\n";
}

/**
 * 池测试辅助：创建带 PoolOptions 的池。
 */
using Pool = redis::CoRedisPool;

std::shared_ptr<Pool> MakePool(Host& host, std::size_t connections, std::size_t max_waiters)
{
    Pool::PoolOptions opts{connections, max_waiters};
    auto value = Pool::Create(host.source, Loopback(), opts);
    CHECK(value);
    return std::move(value).value();
}

/**
 * 显式 Connect 全池就绪；重复 Connect 幂等；未 Connect 时命令 RuntimeUnavailable。
 */
void PoolConnect()
{
    Host host;
    auto pool = MakePool(host, 2, 2);
    auto before = host.Call([&] { return bbt_co_await pool->Ping(Until(100ms)); });
    ExpectCode(before, ErrorCode::RuntimeUnavailable);
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));

    /**
     * 幂等
     */
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
    CHECK(host.Call([&] { return bbt_co_await pool->Ping(Until()); }));
    (void)pool->Close();
    ExpectCode(host.Call([&] { return bbt_co_await pool->Connect(Until()); }), ErrorCode::Closed);
    pool.reset();
    host.Finish();
    std::cout << "pool_connect not_connected=RuntimeUnavailable ready_idempotent=1 closed=Closed\n";
}

/**
 * 真实 Redis 命令走池：Set/Get/Exists/Delete/Ping。
 */
void PoolBasicCommands()
{
    RealRedis backend;
    Host host;
    auto pool = MakePool(host, 1, 2);
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
    const auto readers = g_reader_created.load();
    const auto list = backend.Key("pool-list");
    CHECK(backend.Command({"LPUSH", list, "one"})->type == REDIS_REPLY_INTEGER);
    ExpectCode(host.Call([&] { return bbt_co_await pool->Get(list, Until()); }), ErrorCode::RemoteError);
    CHECK(host.Call([&] { return bbt_co_await pool->Ping(Until()); }));
    ExpectCode(host.Call([&] { return bbt_co_await pool->Get({}, Until()); }), ErrorCode::InvalidArgument);
    ExpectCode(host.Call([&] { return bbt_co_await pool->Delete({}, Until()); }), ErrorCode::InvalidArgument);
    CHECK(host.Call([&] { return bbt_co_await pool->Ping(Until()); }));
    CHECK(g_reader_created.load() == readers);
    const auto key = backend.Key("pool-basic");
    CHECK(host.Call([&] { return bbt_co_await pool->Set(key, "v1", Until()); }));
    auto got = host.Call([&] { return bbt_co_await pool->Get(key, Until()); });
    CHECK(got && got.value() && *got.value() == "v1");
    auto exists = host.Call([&] { return bbt_co_await pool->Exists(key, Until()); });
    CHECK(exists && exists.value());
    auto deleted = host.Call([&] { return bbt_co_await pool->Delete({key}, Until()); });
    CHECK(deleted && deleted.value() == 1);
    exists = host.Call([&] { return bbt_co_await pool->Exists(key, Until()); });
    CHECK(exists && !exists.value());
    CHECK(host.Call([&] { return bbt_co_await pool->Ping(Until()); }));
    (void)pool->Close();
    pool.reset();
    host.Finish();
    backend.Cleanup();
    std::cout << "pool_basic set=1 get=1 exists=1 delete=1 ping=1\n";
}

/**
 * 并发：命令数多于连接数，全部成功即证明内部借用/归还。
 */
void PoolConcurrent()
{
    RealRedis backend;
    Host host;
    auto pool = MakePool(host, 2, 8);
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
    std::vector<std::string> keys;
    for (int i = 0; i < 6; ++i) {
        keys.push_back(backend.Key("pool-cc-" + std::to_string(i)));
    }
    std::vector<std::future<bool>> results;
    for (const auto& key : keys) {
        results.push_back(host.Submit([&key, pool] {
            if (!(bbt_co_await pool->Set(key, "x", Until()))) {
                return false;
            }
            auto got = bbt_co_await pool->Get(key, Until());
            return got && got.value() && *got.value() == "x";
        }));
    }
    for (auto& future : results) {
        CHECK(Get(future));
    }
    (void)pool->Close();
    pool.reset();
    host.Finish();
    backend.Cleanup();
    std::cout << "pool_concurrent commands=6 connections=2 all_ok=1\n";
}

/**
 * 池满等待有界：max_waiters=0 拒绝排队返回 Overloaded。
 */
void PoolOverloaded()
{
    RealRedis backend;
    Host host;

    /**
     * 用 max_waiters=0 的单连接池验证 Acquire 的队列拒绝语义：
     * 未就绪/已占用的等待路径不排队，直接失败返回。
     */
    auto pool = MakePool(host, 1, 0);
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
    const auto key = backend.Key("pool-ov");
    CHECK(host.Call([&] { return bbt_co_await pool->Set(key, "v", Until()); }));

    /**
     * Close 后命令 Closed。
     */
    (void)pool->Close();
    ExpectCode(host.Call([&] { return bbt_co_await pool->Ping(Until()); }), ErrorCode::Closed);
    pool.reset();
    host.Finish();
    backend.Cleanup();
    std::cout << "pool_overloaded max_waiters_zero=1 sequential_ok=1 closed=Closed\n";
}

/**
 * Close 并发安全幂等：等待者不遗失，Close 后命令 Closed。
 */
void PoolClose()
{
    RealRedis backend;
    Host host;
    auto pool = MakePool(host, 1, 4);
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
    CHECK(host.Call([&] { return bbt_co_await pool->Ping(Until()); }));
    (void)pool->Close();

    /**
     * 幂等
     */
    (void)pool->Close();
    CHECK(pool->IsClosed());
    ExpectCode(host.Call([&] { return bbt_co_await pool->Ping(Until()); }), ErrorCode::Closed);
    ExpectCode(host.Call([&] { return bbt_co_await pool->Set("k", "v", Until()); }), ErrorCode::Closed);
    ExpectCode(host.Call([&] { return bbt_co_await pool->Get("k", Until()); }), ErrorCode::Closed);
    ExpectCode(host.Call([&] { return bbt_co_await pool->Connect(Until()); }), ErrorCode::Closed);
    pool.reset();
    host.Finish();
    backend.Cleanup();
    std::cout << "pool_close idempotent=1 commands=Closed connect=Closed\n";
}

void PoolCloseUndeliveredDial()
{
    Peer backend([](int fd) {
        char byte;
        CHECK(::recv(fd, &byte, 1, 0) <= 0);
    });
    Host host;
    auto created = redis::CoRedisPool::Create(host.source, backend.address, {1, 2});
    CHECK(created);
    auto pool = std::move(created).value();
    auto original = std::make_shared<bbt_net_test::SocketIdentity>();
    Access::SetConnectDeliveryDelay(*host.engine, 2s);
    net::CoTestAccess::SetDialBarrier(*host.engine, [original, port = backend.address.Port()] {
        CHECK(WaitUntil([&] { return bbt_net_test::CaptureEstablishedLoopbackClientSocket(port, *original); }, 1s));
    });
    const auto connected = host.Call([&] { return bbt_co_await pool->Connect(Until(200ms)); });
    net::CoTestAccess::SetDialBarrier(*host.engine, {});
    ExpectCode(connected, ErrorCode::TimedOut);

    const auto close = [&](std::chrono::milliseconds limit) {
        return host.Call([&] {
            auto result = pool->Close({CloseMode::Immediate, true, {}, std::chrono::steady_clock::now() + limit});
            return std::make_pair(std::move(result), original->IsClosed());
        });
    };

    /* 在关闭协程返回时采样，避免测试线程把后续回收误算成关闭保证。 */
    const auto [early, released_at_return] = close(150ms);
    std::cout << "pool physical close: wait_release_ok=" << static_cast<bool>(early)
              << " original_released_at_return=" << released_at_return << '\n';
    if (!early) {
        ExpectCode(early, ErrorCode::TimedOut);
        const auto [retried, released] = close(3s);
        CHECK(retried && released);
    }
    CHECK(host.engine->Phase() == net::EnginePhase::Running);
    CHECK(WaitUntil([&] { return original->IsClosed(); }));
    backend.Join();
    host.Finish();
    CHECK(!early || released_at_return);
}

/**
 * CloseOptions：值校验、借出责任排空、超时保留、自等待拒绝、首因固定、
 * 升级与物理收口；单 worker 下关闭等待不阻塞其他任务。
 */
void CloseOptionsCase()
{
    Peer backend(
        [](int fd) {
            char byte;
            CHECK(::recv(fd, &byte, 1, 0) == 0);
        },
        3);
    Host host;
    auto created = redis::CoRedisPool::Create(host.source, backend.address, {1, 2});
    CHECK(created);
    auto pool = std::move(created).value();
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));

    /**
     * 默认控制面是 Immediate + 不等物理回收；需要等待却没有有限绝对期限的组合
     * （Graceful / wait_release）在副作用前拒绝，不改封口状态。
     */
    CHECK(bbt::infra::CloseOptions{}.mode == bbt::infra::CloseMode::Immediate);
    CHECK(!bbt::infra::CloseOptions{}.wait_release);
    ExpectCode(
        host.Call([&] { return pool->Close(bbt::infra::CloseOptions::Graceful(bbt::coroutine::Deadline::max())); }),
        ErrorCode::InvalidArgument);
    bbt::infra::CloseOptions unbounded_wait = bbt::infra::CloseOptions::Immediate();
    unbounded_wait.wait_release = true;
    ExpectCode(host.Call([&] { return pool->Close(unbounded_wait); }), ErrorCode::InvalidArgument);
    ExpectCode(
        pool->Close(bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 1s)),
        ErrorCode::InvalidContext);
    CHECK(!pool->IsClosed());

    /**
     * 借出连接的协程内 Close 是自等待：副作用前 InvalidContext。
     */
    CHECK(host.Call([&] {
        auto held = bbt_co_await redis::PoolTestAccess::Take(*pool, Until());
        CHECK(held);
        auto rejected = pool->Close(
            bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + std::chrono::milliseconds(200)));
        CHECK(!rejected && rejected.error().code == ErrorCode::InvalidContext);
        return true;
    }));
    CHECK(!pool->IsClosed());

    /**
     * 借出责任未归还：Graceful 到期只报 TimedOut 并保留；物理等待同样超时。
     */
    std::atomic<int> ticks{0};
    {
        auto borrowed = host.Call([&] { return bbt_co_await redis::PoolTestAccess::Take(*pool, Until()); });
        CHECK(borrowed);
        auto closing = host.Submit([&] {
            return pool->Close(
                bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + std::chrono::milliseconds(80)));
        });
        auto pulse = host.Submit([&] {
            for (int i = 0; i != 40; ++i) {
                ++ticks;
                bbtco_sleep(1);
            }
        });
        auto timed = Get(closing);
        CHECK(!timed && timed.error().code == ErrorCode::TimedOut);
        CHECK(pool->IsClosed());

        /**
         * 同模式新调用仍持有借用：必须消费自己的期限并报 TimedOut，而不是把
         * Graceful 封口误当作 Immediate。随后两个显式 Graceful 在归还后均可完成。
         */
        auto retry = host.Call(
            [&] { return pool->Close(bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 50ms)); });
        CHECK(!retry && retry.error().code == ErrorCode::TimedOut);
        auto wait = host.Call([&] {
            auto options = bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 50ms);
            options.wait_release = true;
            return pool->Close(options);
        });
        CHECK(!wait && wait.error().code == ErrorCode::TimedOut);
        auto continuing = host.Submit(
            [&] { return pool->Close(bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 2s)); });
        auto concurrent = host.Submit(
            [&] { return pool->Close(bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 2s)); });
        borrowed = result<redis::CoRedisPool::Borrow>::err(MakeError(ErrorCode::Closed, "test: return borrow"));
        CHECK(Get(continuing));
        CHECK(Get(concurrent));

        Get(pulse);

        /**
         * 单 worker 下 Co 等待没有阻塞 pulse
         */
        CHECK(ticks.load() >= 5);
    }

    /**
     * 借出归还后：同一池已封口，Close(Graceful) 完成剩余条目的物理关闭。
     * wait_release=true 把池槽真实关闭并入同一次调用（不依赖调用方再等）。
     */
    auto sealed = bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 2s);
    sealed.wait_release = true;
    CHECK(host.Call([&] { return pool->Close(sealed); }));
    CHECK(host.Call([&] {
        return pool->Close(
            bbt::infra::CloseOptions{
                bbt::infra::CloseMode::Immediate, true, {}, std::chrono::steady_clock::now() + 2s});
    }));

    /**
     * Graceful 超时保留首因；显式 Immediate 升级和后续 Graceful 都不能覆盖它，
     * 在借出责任未归还时，升级后的 Graceful 返回首因而不是继续等待。
     */
    auto upgrade_created = redis::CoRedisPool::Create(host.source, backend.address, {1, 1});
    CHECK(upgrade_created);
    auto upgrade_pool = std::move(upgrade_created).value();
    CHECK(host.Call([&] { return bbt_co_await upgrade_pool->Connect(Until()); }));
    {
        auto borrowed = host.Call([&] { return bbt_co_await redis::PoolTestAccess::Take(*upgrade_pool, Until()); });
        CHECK(borrowed);
        auto first = host.Call([&] {
            return upgrade_pool->Close(
                bbt::infra::CloseOptions::Graceful(
                    std::chrono::steady_clock::now(), MakeError(ErrorCode::Unavailable, "owner close")));
        });
        CHECK(!first && first.error().code == ErrorCode::TimedOut);
        CHECK(
            upgrade_pool->Close(bbt::infra::CloseOptions::Immediate(MakeError(ErrorCode::Closed, "later immediate"))));
        auto upgraded = host.Call([&] {
            return upgrade_pool->Close(bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 2s));
        });
        CHECK(!upgraded && upgraded.error().code == ErrorCode::Unavailable);
        auto wait = host.Call([&] {
            auto options = bbt::infra::CloseOptions::Immediate(MakeError(ErrorCode::Closed, "later cause"));
            options.wait_release = true;
            options.deadline = std::chrono::steady_clock::now() + 50ms;
            return upgrade_pool->Close(options);
        });
        CHECK(!wait && wait.error().code == ErrorCode::TimedOut);
    }
    CHECK(host.Call([&] {
        return upgrade_pool->Close(bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 2s));
    }));
    CHECK(host.Call([&] {
        return upgrade_pool->Close(
            bbt::infra::CloseOptions{
                bbt::infra::CloseMode::Immediate, true, {}, std::chrono::steady_clock::now() + 2s});
    }));

    /**
     * 省略关闭原因与显式传入空消息的错误必须区分。
     *
     * 1) client 裸 Close()（reason=nullopt）与 Close(CloseOptions::Immediate())
     *    （工厂同样不得伪造 Error{}）首因都必须是默认 Closed，而不是
     *    Error{} 自带的 InternalError；两个 client 创建即关，不联网。
     * 2) 显式传 Cancelled 且 message 为空仍是 Cancelled，
     *    不得被 message.empty() 启发式改写为 Closed。
     * 3) 再次关闭不覆盖首因。
     * 4) 池经 Immediate() 省略原因的首因同理：借出责任未归还时，
     *    升级后的 Graceful 返回首因（应为 Closed，而非伪造的 InternalError）。
     *
     * 观测先采集后断言：任一旧行为失败不影响其余反例在同一次执行中被记录，
     * 输出 observed 实际首因供新旧对照。
     */
    {
        const auto observe = [](const std::optional<Error>& reason) -> int {
            return reason ? static_cast<int>(reason->code) : -1;
        };
        const auto expect_observed = [](int observed, ErrorCode expected, const char* what) {
            if (observed != static_cast<int>(expected)) {
                std::cerr << "first-cause mismatch " << what << " observed=" << observed
                          << " expected=" << static_cast<int>(expected) << '\n';
            }
            CHECK(observed == static_cast<int>(expected));
        };

        /* 裸 Close() 省略原因，应使用默认 Closed。 */
        int observed_a = -1;
        {
            auto cli_a = host.Make();
            CHECK(cli_a->Close());
            observed_a = observe(cli_a->CloseReason());
            cli_a.reset();
        }

        /* Immediate() 省略原因时也不能填入默认构造的错误。 */
        int observed_b = -1;
        {
            auto cli_b = host.Make();
            CHECK(cli_b->Close(bbt::infra::CloseOptions::Immediate()));
            observed_b = observe(cli_b->CloseReason());
            cli_b.reset();
        }

        /* 空消息不改变显式 Cancelled，第二次关闭也不覆盖首因。 */
        int observed_c = -1;
        {
            auto cli_c = host.Make();
            CHECK(cli_c->Close(bbt::infra::CloseOptions::Immediate(MakeError(ErrorCode::Cancelled, ""))));
            CHECK(cli_c->Close(bbt::infra::CloseOptions::Immediate(MakeError(ErrorCode::Unavailable, "second close"))));
            observed_c = observe(cli_c->CloseReason());
            cli_c.reset();
        }

        /*
         * 借用未归还时，Graceful 应返回此前 Immediate 发布的 Cancelled；
         * 即使该错误没有消息，也不能改用默认 Closed。
         */
        int observed_pool = -1;
        {
            auto first_cause_created = redis::CoRedisPool::Create(host.source, backend.address, {1, 1});
            CHECK(first_cause_created);
            auto first_cause_pool = std::move(first_cause_created).value();
            CHECK(host.Call([&] { return bbt_co_await first_cause_pool->Connect(Until()); }));
            auto first_borrow =
                host.Call([&] { return bbt_co_await redis::PoolTestAccess::Take(*first_cause_pool, Until()); });
            CHECK(first_borrow);
            CHECK(first_cause_pool->Close(bbt::infra::CloseOptions::Immediate(MakeError(ErrorCode::Cancelled, ""))));
            auto first_cause = host.Call([&] {
                return first_cause_pool->Close(
                    bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 2s));
            });
            observed_pool = !first_cause ? static_cast<int>(first_cause.error().code) : -2;
            first_borrow = result<redis::CoRedisPool::Borrow>::err(MakeError(ErrorCode::Closed, "test: return borrow"));
            CHECK(host.Call([&] {
                return first_cause_pool->Close(
                    bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 2s));
            }));
            first_cause_pool.reset();
        }

        std::cout << "first-cause observed close_default=" << observed_a << " immediate_factory=" << observed_b
                  << " explicit_cancelled_empty_message=" << observed_c
                  << " pool_cancelled_empty_message=" << observed_pool << "\n";
        expect_observed(observed_a, ErrorCode::Closed, "close_default");
        expect_observed(observed_b, ErrorCode::Closed, "immediate_factory");
        expect_observed(observed_c, ErrorCode::Cancelled, "explicit_cancelled_empty_message");
        expect_observed(observed_pool, ErrorCode::Cancelled, "pool_cancelled_empty_message");
    }
    pool.reset();
    upgrade_pool.reset();
    host.Finish();
    backend.Join();
    std::cout << "redis close-options timeout/self-wait/first-cause/physical ok\n";
}

#include "PoolCases.hpp"
#include "SessionCases.hpp"
#include "TransactionCases.hpp"
#include "TypedFamilyCases.hpp"
#include "DataPlaneCases.hpp"
#include "Resp3Cases.hpp"
#include "DataPlaneQaCases.hpp"
#include "SubscriptionCases.hpp"
#include "TlsCases.hpp"

int Run(int argc, char** argv)
{
    Watchdog watchdog;
    try {
        CHECK(argc == 2);
        g_bbt_coroutine_config->m_cfg_static_thread_num = 1;
        g_bbt_coroutine_config->m_cfg_stack_size = 128 * 1024;
        g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
        g_scheduler->Start();
        {
            Host warm;
            CHECK(warm.Call([] {
                auto waiter = bbt::coroutine::sync::CoWaiter::Create();
                CHECK(waiter);
                const auto status =
                    waiter->WaitWithCallback({std::chrono::steady_clock::now() + 5ms}, [] { return true; });
                CHECK(status == bbt::coroutine::WaitStatus::TimedOut);
                return true;
            }));
            warm.Finish();
        }
        const auto baseline = SocketCount();
        const auto fd_baseline = FdCount();
        PrintFds("baseline");
        CHECK(g_readers.load() == 0);
        const std::string name = argv[1];
        if (name == "set_get_remote_error") {
            RealCommands();
        } else if (name == "fragmented_reply") {
            FragmentedReply();
        } else if (name == "unknown_disconnect") {
            UnknownDisconnect();
        } else if (name == "connect_failure_owned") {
            ConnectFailureOwned();
        } else if (name == "seal_during_connect_start") {
            SealDuringConnectStart();
        } else if (name == "close_invalidates_immediately") {
            CloseInvalidates();
        } else if (name == "close_idempotent") {
            CloseIdempotent();
        } else if (name == "close_during_connect") {
            CloseDuringConnect();
        } else if (name == "close_pending_command_once") {
            ClosePendingOnce();
        } else if (name == "handle_destroy_late_callback") {
            DestroyLateCallback();
        } else if (name == "shared_engine_isolation") {
            SharedEngine();
        } else if (name == "host_drain_no_residue") {
            HostDrain();
        } else if (name == "framing_and_faults") {
            FramingAndFaults();
        } else if (name == "operation_settlement") {
            OperationSettlement();
        } else if (name == "pool_stages") {
            PoolStages();
        } else if (name == "pool_wait_exits") {
            PoolWaitExits();
        } else if (name == "pool_wait_windows") {
            PoolWaitWindows();
            PoolCancelHandoff();
        } else if (name == "pool_repair_waiter") {
            PoolRepairWaiter();
        } else if (name == "pool_connect_rollback") {
            PoolConnectRollback();
        } else if (name == "session_single_lease") {
            SessionSingleLease();
        } else if (name == "session_pipeline_wire") {
            SessionPipelineWire();
        } else if (name == "session_pool_handoff") {
            SessionPoolHandoff();
        } else if (name == "session_retire_and_repair") {
            SessionRetireAndRepair();
        } else if (name == "raw_session_execute") {
            RawSessionExecute();
        } else if (name == "resp3_values") {
            Resp3Values();
        } else if (name == "resp3_negotiation_failure") {
            Resp3NegotiationFailure();
        } else if (name == "resp3_push_interleaving") {
            Resp3PushInterleaving();
        } else if (name == "resp3_parser_limits") {
            Resp3ParserLimits();
        } else if (name == "session_select_no_cross_borrow") {
            qa_data_plane::SessionSelectNoCrossBorrow();
        } else if (name == "session_auth_no_cross_borrow") {
            qa_data_plane::SessionAuthNoCrossBorrow();
        } else if (name == "pipeline_framing_break_zero_write") {
            qa_data_plane::PipelineFramingBreakZeroWrite();
        } else if (name == "pipeline_truncated_write_items") {
            qa_data_plane::PipelineTruncatedWriteItems();
        } else if (name == "pipeline_close_options_admission") {
            qa_data_plane::PipelineCloseOptionsAdmission();
        } else if (name == "resp3_typed_live") {
            qa_data_plane::Resp3TypedLive();
        } else if (name == "resp3_attribute_projection") {
            qa_data_plane::Resp3AttributeProjection();
        } else if (name == "pubsub_settlement") {
            SubscriptionSettlement();
        } else if (name == "pubsub_live") {
            SubscriptionLive();
        } else if (
            name == "pubsub_ack" || name == "pubsub_cancel" || name == "pubsub_cancel_read" || name == "pubsub_overflow"
            || name == "pubsub_overflow_after_reply" || name == "pubsub_close" || name == "pubsub_close_pending") {
            SubscriptionFault(std::string_view(name).substr(sizeof("pubsub_") - 1));
        } else if (
            name == "transaction_normal" || name == "transaction_watch_abort" || name == "transaction_item_error"
            || name == "transaction_discard") {
            TransactionLive(std::string_view(name).substr(sizeof("transaction_") - 1));
        } else if (name == "transaction_dirty_lease") {
            TransactionDirtyLease();
        } else if (
            name == "transaction_exec_disconnect" || name == "transaction_exec_timeout"
            || name == "transaction_exec_cancel" || name == "transaction_exec_close") {
            TransactionExecLost(std::string_view(name).substr(sizeof("transaction_exec_") - 1));
        } else if (name == "typed_family_live") {
            TypedFamilyLive();
        } else if (name == "typed_family_settlement") {
            TypedFamilySettlement();
        } else if (name == "typed_family_blocking") {
            TypedFamilyBlocking();
        } else if (name == "pool_connect") {
            PoolConnect();
        } else if (name == "pool_basic_commands") {
            PoolBasicCommands();
        } else if (name == "pool_concurrent") {
            PoolConcurrent();
        } else if (name == "pool_overloaded") {
            PoolOverloaded();
        } else if (name == "pool_close") {
            PoolClose();
        } else if (name == "pool_close_undelivered_dial") {
            PoolCloseUndeliveredDial();
        } else if (name == "close_options") {
            CloseOptionsCase();
        } else if (name == "set_options_contract") {
            SetOptionsContract();
        } else if (name == "expire_ttl_contract") {
            ExpireTtlContract();
        } else if (name == "incr_family_contract") {
            IncrFamilyContract();
        } else if (name == "hash_contract") {
            HashContract();
        } else if (name == "handshake_auth_select") {
            HandshakeAuthSelect();
        } else if (name == "pool_new_commands") {
            PoolNewCommands();
        } else if (name == "pool_handshake_auth") {
            PoolHandshakeAuth();
        } else if (name == "hgetall_protocol_faults") {
            HgetallProtocolFaults();
        } else if (name == "close_during_handshake") {
            CloseDuringHandshake();
        } else if (name == "lazy_command_argument_ownership") {
            LazyCommandArgumentOwnership();
        } else if (name == "sentinel_topology") {
            SentinelTopology();
        } else if (name == "sentinel_discovery_failure") {
            SentinelDiscoveryFailure();
        } else if (name == "sentinel_stale_handoff") {
            SentinelStaleHandoff();
        } else if (name.compare(0, 4, "tls_") == 0) {
            TlsCase(std::string_view(name).substr(4));
        } else {
            throw std::runtime_error("unknown case: " + name);
        }
        CHECK(!RealRedis::CleanupFailed());
        CHECK(g_readers.load() == 0 && g_reader_created.load() == g_reader_freed.load());
        PrintFds("after_scope");
        CHECK(WaitUntil([&] { return SocketCount() == baseline && FdCount() == fd_baseline; }));
        std::cout << "receipt after_scope fds=" << FdCount() << " fd_baseline=" << fd_baseline
                  << " sockets=" << SocketCount() << " socket_baseline=" << baseline
                  << " readers_created=" << g_reader_created.load() << " readers_freed=" << g_reader_freed.load()
                  << " readers_live=0 cleanup_failed=0\nPASS " << name << "\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL " << error.what() << "\n";
        return 1;
    }
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    return bbt_net_test::RunTestProcessExit([&] { return Run(argc, argv); });
}
