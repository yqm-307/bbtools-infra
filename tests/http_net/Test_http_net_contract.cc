/**
 * http_net 契约测试：GET/POST 连接复用、池排队/超时/过载、关闭与取消竞争、
 * 坏流退役、keepalive 过期。全部走自有进程动态端口的真实 loopback HTTP 对端，
 * 目标阶段用真实请求到达/池状态屏障证明，不用固定 sleep 冒充时序。
 */
#include "TestSupport.hpp"
#include "../net/ProcessRuntimeTestMain.hpp"

#include <bbt/coroutine/detail/Coroutine.hpp>
#include <bbt/infra/http/Router.hpp>
#include <bbt/infra/http/detail/Pool.hpp>

#include <cctype>

namespace bbt::infra::http::detail {
struct ConnectionPoolTestAccess {
    static void SetBeforeDialHandoff(ConnectionPool& pool, std::function<void()> barrier)
    {
        pool.m_state->before_dial_handoff_for_test = std::move(barrier);
    }
};

// clang-format off
}
// clang-format on

using namespace http_net_test;
namespace http = bbt::infra::http;

namespace {

bool EqualsIgnoreCase(std::string_view left, std::string_view right)
{
    if (left.size() != right.size()) {
        return false;
    }
    for (std::size_t i = 0; i < left.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(left[i])) != std::tolower(static_cast<unsigned char>(right[i]))) {
            return false;
        }
    }
    return true;
}

bool HasHeader(const http::Headers& headers, const std::string& name, const std::string& value)
{
    for (const auto& header : headers) {
        if (EqualsIgnoreCase(header.first, name) && header.second == value) {
            return true;
        }
    }
    return false;
}

http::ClientOptions ClientOptionsFor(const HttpPeer& peer, http::PoolLimits limits)
{
    http::ClientOptions options;
    options.base_url = peer.base_url();
    options.headers = {{"X-Default", "d1"}};
    options.params = {{"client", "1"}};
    options.limits = limits;
    return options;
}

/**
 * native 侧真实屏障：对端 hook 读到完整请求后置 entered，主线程 Release 才回
 * 响应——用于证明「请求确实在飞」后再做 Close/Shutdown，不用固定 sleep。
 */
struct PeerHold {
    std::promise<void> entered;
    std::future<void> arrival{entered.get_future()};
    std::promise<void> release;
    std::shared_future<void> released{release.get_future().share()};

    void SignalEntered()
    {
        try {
            entered.set_value();
        } catch (...) {
        }
    }

    bool WaitEntered(std::chrono::milliseconds timeout)
    {
        return arrival.wait_for(timeout) == std::future_status::ready;
    }

    bool WaitRelease(std::chrono::milliseconds timeout)
    {
        return released.wait_for(timeout) == std::future_status::ready;
    }

    void Release()
    {
        try {
            release.set_value();
        } catch (...) {
        }
    }

    /**
     * 失败路径兜底：用例中途 CHECK 失败展开时先释放对端 hook，避免
     * ~HttpPeer().Stop() 等 hold 线程超时而掩盖首个失败原因。
     */
    ~PeerHold() { Release(); }
};

/**
 * GET/POST/base_url/默认头/params 编码/连接复用（服务端 accept 总数与单连接
 * 请求数为真实证据，不是 client 自述）。
 */
void GetPostReuse()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    const auto sockets_base = SocketCount();
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, {}));
    CHECK(created);
    auto client = std::move(created).value();

    auto first = host.Call([&] {
        http::RequestOptions options;
        options.params = {{"page", "1"}, {"q", "hello world"}};
        options.headers = {{"X-Request", "r1"}};
        return bbt_co_await client->Get("/items", options, Until());
    });
    CHECK(first);
    CHECK(first.value().status_code == 200);
    CHECK(first.value().Ok());
    CHECK(first.value().body == "peer-default");
    CHECK(HasHeader(first.value().headers, "Content-Length", "12"));

    auto second = host.Call([&] {
        http::RequestOptions options;
        options.params = {{"page", "2"}};
        return bbt_co_await client->Get("/items", options, Until());
    });
    CHECK(second);
    CHECK(second.value().body == "peer-default");

    /**
     * 复用证据：一次 accept、两个请求在同一条连接上。
     */
    CHECK(peer.accept_total() == 1);
    CHECK(peer.max_requests_on_one_connection() == 2);
    CHECK(peer.requests_total() == 2);

    auto requests = peer.requests();
    CHECK(requests.size() == 2);
    CHECK(requests[0].method == "GET");

    /**
     * params merge：client 在前，请求级追加（对齐 httpx merge_queryparams 顺序）；
     * 空格 %20 编码。
     */
    CHECK(requests[0].target == "/items?client=1&page=1&q=hello%20world");
    CHECK(HasHeader(requests[0].headers, "X-Default", "d1"));
    CHECK(HasHeader(requests[0].headers, "X-Request", "r1"));
    CHECK(HasHeader(requests[0].headers, "Host", peer.base_url().substr(7)));
    CHECK(requests[1].target == "/items?client=1&page=2");
    CHECK(HasHeader(requests[1].headers, "X-Request", "r1") == false);

    /**
     * POST：服务端校验收到的字节后回显。
     */
    peer.set_canned([](const HttpPeer::Recorded& request) {
        return HttpPeer::HttpResponse(201, "Created", "echo:" + request.body);
    });
    auto posted = host.Call([&] {
        http::RequestOptions options;
        http::RequestBody body;
        body.content = "raw-bytes-\x01\x02";
        body.content_type = "text/plain";
        return bbt_co_await client->Post("/submit", body, options, Until());
    });
    CHECK(posted);
    CHECK(posted.value().status_code == 201);
    CHECK(posted.value().body == "echo:raw-bytes-\x01\x02");
    requests = peer.requests();
    CHECK(requests.size() == 3);
    CHECK(requests[2].method == "POST");
    CHECK(requests[2].target == "/submit?client=1");
    CHECK(requests[2].body == std::string("raw-bytes-\x01\x02"));
    CHECK(HasHeader(requests[2].headers, "Content-Type", "text/plain"));

    const auto stats = client->Stats();
    CHECK(stats.idle == 1);
    CHECK(stats.active == 0);
    CHECK(stats.budget == 1);

    (void)client->Close();
    peer.Stop();
    host.Finish();
    CHECK(WaitUntil([&] { return SocketCount() <= sockets_base; }));
    std::cout << "get_post_reuse accepts=1 single_conn=2(post=3) params_encoded=1\n";
}

/**
 * 五次混合入口共用一个池；首个 Response 一直保留。构造产物与实收报文分别验证，
 * 以区分错误地二次合并默认值、透出传输字段及把租借挂到 Response 上。
 */
void ClientRequestMixedReuse()
{
    Watchdog watchdog;
    HttpPeer peer;
    CHECK(!bbt::coroutine::IsInCoroutineContext());
    static_assert(!std::is_same_v<http::ClientRequest, http::Request>);
    static_assert(std::is_aggregate_v<http::ClientRequest>);
    http::RequestOptions explicit_options;
    explicit_options.headers = {{"X-Direct", "d"}};
    explicit_options.params = {{"q", "a+b"}};
    const http::ClientRequest direct{"PUT", peer.base_url() + "/direct?raw=%2F", explicit_options, "put-body"};
    Host host;
    auto options = ClientOptionsFor(peer, {});
    options.limits.max_connections = 1;
    options.limits.max_keepalive_connections = 1;
    options.limits.keepalive_expiry = std::nullopt;
    options.headers.emplace_back("X-Override", "default");
    options.SetConnectTimeout(2s).SetReadTimeout(3s).SetWriteTimeout(4s).SetPoolTimeout(5s);
    auto created = http::Client::Create(host.source, options);
    CHECK(created);
    auto client = std::move(created).value();

    constexpr auto relative = "/merged?raw=%2F";
    http::RequestOptions overrides;
    overrides.headers = {{"x-override", "first"}, {"X-Override", "second"}, {"Content-Type", "text/plain"}};
    overrides.params = {{"q", "a+b"}};
    overrides.SetReadTimeout(1500ms);
    auto built = client->BuildRequest("POST", relative, overrides);
    static_assert(std::is_same_v<decltype(built), result<http::ClientRequest>>);
    CHECK(built);
    auto& [method, url, request_options, body] = built.value();
    static_assert(std::is_same_v<decltype(method), std::string>);
    static_assert(std::is_same_v<decltype(url), std::string>);
    static_assert(std::is_same_v<decltype(request_options), http::RequestOptions>);
    static_assert(std::is_same_v<decltype(body), std::string>);
    CHECK(method == "POST" && url == peer.base_url() + relative && body.empty());
    CHECK(request_options.params == http::QueryParams({{"client", "1"}, {"q", "a+b"}}));
    CHECK(
        request_options.headers
        == http::Headers(
            {{"X-Default", "d1"}, {"x-override", "first"}, {"X-Override", "second"}, {"Content-Type", "text/plain"}}));
    CHECK(request_options.connect_timeout == 2s && request_options.read_timeout == 1500ms);
    CHECK(request_options.write_timeout == 4s && request_options.pool_timeout == 5s);
    body = "same-body";
    CHECK(peer.accept_total() == 0 && peer.requests_total() == 0);
    CHECK(client->Stats().budget == 0 && Access::ConnectTableSize(*host.engine) == 0);

    peer.set_canned([](const HttpPeer::Recorded& request) {
        if (request.method == "DELETE") {
            return HttpPeer::HttpResponse(404, "Not Found", "missing");
        }
        if (request.method == "PUT") {
            return HttpPeer::HttpResponse(503, "Service Unavailable", "retry later");
        }
        return HttpPeer::HttpResponse(200, "OK", request.method == "GET" ? "first" : request.body);
    });
    auto first = host.Call([&] { return bbt_co_await client->Get("/first", {}); });
    static_assert(std::is_same_v<decltype(first), result<http::Response>>);
    CHECK(first && first.value().Ok());
    auto posted = host.Call([&] { return bbt_co_await client->Post(relative, {"same-body", ""}, overrides); });
    static_assert(std::is_same_v<decltype(posted), result<http::Response>>);
    CHECK(posted && posted.value().Ok());
    auto missing = host.Call([&] { return bbt_co_await client->Request("DELETE", "/missing", {}); });
    static_assert(std::is_same_v<decltype(missing), result<http::Response>>);
    CHECK(missing && missing.value().status_code == 404 && !missing.value().Ok());
    CHECK(missing.value().body == "missing");
    auto unavailable = host.Call([&] { return bbt_co_await client->Send(direct); });
    static_assert(std::is_same_v<decltype(unavailable), result<http::Response>>);
    CHECK(unavailable && unavailable.value().status_code == 503 && !unavailable.value().Ok());
    CHECK(unavailable.value().body == "retry later");
    auto sent = host.Call([&] { return bbt_co_await client->Send(built.value()); });
    CHECK(sent && sent.value().Ok() && sent.value().body == "same-body");
    CHECK(posted.value().body == sent.value().body);
    CHECK(first.value().body == "first");

    const auto stats = client->Stats();
    CHECK(stats.active == 0 && stats.idle == 1 && stats.waiting == 0 && stats.budget == 1);
    CHECK(peer.accept_total() == 1 && peer.requests_total() == 5 && peer.max_requests_on_one_connection() == 5);
    const auto requests = peer.requests();
    CHECK(requests.size() == 5);
    CHECK(requests[0].method == "GET" && requests[2].method == "DELETE");
    CHECK(requests[3].method == "PUT" && requests[3].body == "put-body");
    CHECK(requests[3].target == "/direct?raw=%2F&q=a%2Bb");
    CHECK(HasHeader(requests[3].headers, "X-Direct", "d"));
    CHECK(!HasHeader(requests[3].headers, "X-Default", "d1"));
    CHECK(HasHeader(requests[3].headers, "Host", peer.base_url().substr(7)));
    for (auto index : {1, 4}) {
        const auto& request = requests[index];
        CHECK(request.method == "POST" && request.body == "same-body");
        CHECK(request.target == "/merged?raw=%2F&client=1&q=a%2Bb");
        CHECK(HasHeader(request.headers, "X-Default", "d1"));
        std::vector<std::string> values;
        for (const auto& header : request.headers) {
            if (EqualsIgnoreCase(header.first, "X-Override")) {
                values.push_back(header.second);
            }
        }
        CHECK(values == std::vector<std::string>({"first", "second"}));
    }
    CHECK(requests[1].headers == requests[4].headers);
    CHECK(client->Close());
    peer.Stop();
    host.Finish();
}

/**
 * 池 max 满→排队→过载→pool 超时；真实屏障：服务端扣留首个响应，请求字节
 * 已到对端才提交排队者。
 */
void PoolQueueTimeout()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    const auto sockets_base = SocketCount();
    http::PoolLimits limits;
    limits.max_connections = 1;
    limits.max_keepalive_connections = 1;
    limits.max_queue = 1;
    limits.keepalive_expiry = std::chrono::milliseconds{30000};
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, limits));
    CHECK(created);
    auto client = std::move(created).value();

    auto hold = std::make_shared<PeerHold>();
    peer.PushConnectionHook([hold](int fd) {
        auto request = HttpPeer::ReadRequestForHook(fd);
        CHECK(request);
        CHECK(request->target == "/slow?client=1");
        hold->SignalEntered();
        if (!hold->WaitRelease(5s)) {
            return;
        }
        CHECK(HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "slow")));
        while (HttpPeer::ReadRequestForHook(fd)) {
            CHECK(HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "fast")));
        }
    });

    auto worker = std::make_shared<std::promise<std::thread::id>>();
    auto worker_id = worker->get_future();
    auto a = host.Submit([client, worker] {
        worker->set_value(std::this_thread::get_id());
        return bbt_co_await client->Get("/slow", {}, Until(5s));
    });
    CHECK(hold->WaitEntered(3s));
    CHECK(client->Stats().active == 1);

    /*
     * 首个响应扣留时，第二个协程须进入池等待；两个请求仍挂起时，第三个协程须在同一 worker 执行。
     */
    auto queued_worker = std::make_shared<std::promise<std::thread::id>>();
    auto queued_id = queued_worker->get_future();
    auto b = host.Submit([client, queued_worker] {
        queued_worker->set_value(std::this_thread::get_id());
        http::RequestOptions options;
        options.SetPoolTimeout(1s);
        return bbt_co_await client->Get("/queued", options);
    });
    CHECK(WaitUntil([&] { return client->Stats().waiting == 1; }));
    const auto id = Get(worker_id);
    CHECK(Get(queued_id) == id);
    auto overloaded = host.Submit([client, id] {
        CHECK(std::this_thread::get_id() == id);
        CHECK(client->Stats().active == 1 && client->Stats().waiting == 1);
        return bbt_co_await client->Get("/overload", {}, Until());
    });
    ExpectCode(Get(overloaded), ErrorCode::Overloaded);
    CHECK(a.wait_for(0ms) == std::future_status::timeout);
    ExpectCode(Get(b), ErrorCode::TimedOut);
    CHECK(client->Stats().waiting == 0);

    /* 在同一 worker 取消新的排队请求，不关闭活跃租借。 */
    auto queued_co = std::make_shared<std::promise<bbt::coroutine::detail::Coroutine*>>();
    auto queued_coroutine = queued_co->get_future();
    auto cancelled = host.Submit([client, queued_co] {
        queued_co->set_value(g_bbt_tls_coroutine_co);
        return bbt_co_await client->Get("/queued-cancel", {}, Until(5s));
    });
    CHECK(WaitUntil([&] { return client->Stats().waiting == 1; }));
    auto* current = Get(queued_coroutine);
    host.Call([client, current] {
        CHECK(client->Stats().waiting == 1);
        current->RequestCancel();
    });
    ExpectCode(Get(cancelled), ErrorCode::Cancelled);
    CHECK(client->Stats().waiting == 0 && client->Stats().active == 1);
    CHECK(a.wait_for(0ms) == std::future_status::timeout);
    hold->Release();
    auto a_result = Get(a);
    CHECK(a_result);
    CHECK(a_result.value().body == "slow");
    CHECK(WaitUntil([&] { return client->Stats().idle == 1; }));

    /**
     * 空闲连接复用：不再新建（accept 仍为 1；hook 续接服务返回 "fast"）。
     */
    auto again = host.Call([&] { return bbt_co_await client->Get("/fast", http::RequestOptions{}, Until()); });
    CHECK(again);
    CHECK(again.value().body == "fast");
    CHECK(peer.accept_total() == 1);

    (void)client->Close();
    peer.Stop();
    host.Finish();
    CHECK(WaitUntil([&] { return SocketCount() <= sockets_base; }));
    std::cout << "pool_queue_timeout overload=1 pool_timeout=1 reuse_after=1\n";
}

/**
 * 关闭/取消与在飞、排队请求的竞争：结果唯一、等待者全部出账、Engine 收口。
 */
void CloseCancelRace()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    const auto sockets_base = SocketCount();
    http::PoolLimits limits;
    limits.max_connections = 1;
    limits.max_keepalive_connections = 1;
    limits.max_queue = 2;
    limits.keepalive_expiry = std::nullopt;
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, limits));
    CHECK(created);
    auto client = std::move(created).value();

    std::atomic<bool> release{false};
    std::atomic<bool> first_seen{false};
    peer.PushConnectionHook([&](int fd) {
        auto request = HttpPeer::ReadRequestForHook(fd);
        CHECK(request);
        first_seen.store(true);
        while (!release.load()) {
            std::this_thread::sleep_for(1ms);
        }

        /**
         * Close 已请求关闭本连接：发送可能失败，对端不得因此 abort（失败是预期）。
         */
        (void)HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "late"));
    });

    /**
     * a 占池；请求字节已到对端。
     */
    auto a = host.Submit([&] { return bbt_co_await client->Get("/inflight", http::RequestOptions{}, Until(5s)); });
    CHECK(WaitUntil([&] { return first_seen.load(); }));
    CHECK(WaitUntil([&] { return client->Stats().active == 1; }));

    /**
     * b 排队；拿到协程句柄后外部取消。
     */
    std::promise<bbt::coroutine::detail::Coroutine*> co_promise;
    auto co_future = co_promise.get_future();
    auto b = host.Submit([&] {
        co_promise.set_value(g_bbt_tls_coroutine_co);
        return bbt_co_await client->Get("/queued-cancel", http::RequestOptions{}, Until(5s));
    });
    CHECK(WaitUntil([&] { return client->Stats().waiting == 1; }));
    auto* current = Get(co_future);
    CHECK(current != nullptr);
    current->RequestCancel();
    ExpectCode(Get(b), ErrorCode::Cancelled);
    CHECK(WaitUntil([&] { return client->Stats().waiting == 0; }));

    /**
     * c 排队后 Client 封口：Closed 一次出账，不悬挂。
     */
    auto c = host.Submit([&] { return bbt_co_await client->Get("/queued-close", http::RequestOptions{}, Until(5s)); });
    CHECK(WaitUntil([&] { return client->Stats().waiting == 1; }));
    (void)client->Close();
    ExpectCode(Get(c), ErrorCode::Closed);
    CHECK(client->IsClosed());

    /**
     * 在飞 a：Close 令其失败（不再继续等业务完成）。请求字节已到对端，
     * 结果未知的事实必须保留，不谎报未执行。
     */
    release.store(true);
    auto a_result = Get(a);
    CHECK(!a_result);
    CHECK(a_result.error().code == ErrorCode::OutcomeUnknown);
    CHECK(a_result.error().request_phase == bbt::infra::RequestPhase::RequestCommitted);

    /**
     * 封口后新请求立即 Closed；重复 Close 幂等。
     */
    ExpectCode(
        host.Call([&] { return bbt_co_await client->Get("/after-close", http::RequestOptions{}, Until(5s)); }),
        ErrorCode::Closed);
    (void)client->Close();

    peer.Stop();
    host.Finish();
    CHECK(WaitUntil([&] { return SocketCount() <= sockets_base; }));
    std::cout << "close_cancel_race cancelled=1 closed_waiter=1 inflight_completed=1\n";
}

/**
 * Close(reason)：立即封口、发布原因，令在飞请求失败；请求已提交时保留
 * OutcomeUnknown + request_phase，原因作为可观察详情，不谎报未执行。
 */
void ClientCloseReason()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    auto hold = std::make_shared<PeerHold>();
    peer.PushConnectionHook([hold](int fd) {
        auto request = HttpPeer::ReadRequestForHook(fd);
        CHECK(request);
        hold->SignalEntered();
        (void)hold->WaitRelease(5s);
        (void)HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "late"));
    });
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, {}));
    CHECK(created);
    auto client = std::move(created).value();

    auto in_flight = host.Submit([&] { return bbt_co_await client->Get("/hold", http::RequestOptions{}, Until(5s)); });
    CHECK(hold->WaitEntered(5s));
    CHECK(WaitUntil([&] { return client->Stats().active == 1; }));

    (void)client->Close(MakeError(ErrorCode::Unavailable, "owner close"));
    auto observed = client->CloseReason();
    CHECK(observed.has_value());
    if (observed) {
        CHECK(observed->code == ErrorCode::Unavailable);
        CHECK(observed->message == "owner close");
    }
    auto failed = Get(in_flight);
    CHECK(!failed);
    CHECK(failed.error().code == ErrorCode::OutcomeUnknown);
    CHECK(failed.error().request_phase == bbt::infra::RequestPhase::RequestCommitted);
    bool has_reason = false;
    for (const auto& detail : failed.error().details) {
        if (detail.first == "close_reason" && detail.second == "owner close") {
            has_reason = true;
        }
    }
    CHECK(has_reason);

    auto late = host.Call([&] { return bbt_co_await client->Get("/late", http::RequestOptions{}, Until()); });
    CHECK(!late);
    CHECK(late.error().code == ErrorCode::Unavailable);
    CHECK(late.error().message == "owner close");

    hold->Release();
    peer.Stop();
    host.Finish();
    std::cout << "client close reason observable, inflight failed with phase kept\n";
}

/**
 * Shutdown：封口拒新但已接纳请求照常完成；超时诚实 TimedOut；排空后成功。
 */
void ClientShutdownDrain()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    auto hold = std::make_shared<PeerHold>();
    peer.PushConnectionHook([hold](int fd) {
        auto request = HttpPeer::ReadRequestForHook(fd);
        CHECK(request);
        hold->SignalEntered();
        (void)hold->WaitRelease(5s);
        CHECK(HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "drained")));
    });
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, {}));
    CHECK(created);
    auto client = std::move(created).value();

    auto in_flight = host.Submit([&] { return bbt_co_await client->Get("/drain", http::RequestOptions{}, Until(5s)); });
    CHECK(hold->WaitEntered(5s));
    CHECK(WaitUntil([&] { return client->Stats().active == 1; }));

    ExpectCode(client->Shutdown(std::chrono::steady_clock::now() + 50ms), ErrorCode::TimedOut);
    CHECK(client->IsClosed());

    /**
     * 封口即发布首因
     */
    CHECK(client->CloseReason().has_value());

    auto rejected = host.Call([&] { return bbt_co_await client->Get("/rejected", http::RequestOptions{}, Until()); });
    CHECK(!rejected);
    CHECK(rejected.error().code == ErrorCode::Closed);

    hold->Release();
    auto completed = Get(in_flight);
    CHECK(completed);
    CHECK(completed.value().body == "drained");
    CHECK(client->Shutdown(std::chrono::steady_clock::now() + 3s));

    peer.Stop();
    host.Finish();
    std::cout << "client shutdown timeout sealed, admitted call completed after release\n";
}

/**
 * Close 打断等待在飞租借的 Shutdown，使其返回首因。
 * 已提交的请求仍按 OutcomeUnknown 加首因详情结算。
 */
void ClientShutdownInterruptedByClose()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    auto hold = std::make_shared<PeerHold>();
    peer.PushConnectionHook([hold](int fd) {
        auto request = HttpPeer::ReadRequestForHook(fd);
        CHECK(request);
        hold->SignalEntered();
        (void)hold->WaitRelease(5s);
        (void)HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "late"));
    });
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, {}));
    CHECK(created);
    auto client = std::move(created).value();

    auto in_flight = host.Submit([&] { return bbt_co_await client->Get("/hold", http::RequestOptions{}, Until(5s)); });
    CHECK(hold->WaitEntered(5s));
    CHECK(WaitUntil([&] { return client->Stats().active == 1; }));

    /**
     * Shutdown 在等待线程阻塞；IsClosed 只由 Shutdown 封口产生，作阶段屏障。
     */
    auto waiter =
        std::async(std::launch::async, [&] { return client->Shutdown(std::chrono::steady_clock::now() + 10s); });
    CHECK(WaitUntil([&] { return client->IsClosed(); }));

    /**
     * 屏障：Shutdown 仍在等，不是先排空后 Close
     */
    CHECK(waiter.wait_for(0ms) == std::future_status::timeout);

    (void)client->Close(MakeError(ErrorCode::Unavailable, "owner abort"));
    CHECK(waiter.wait_for(2s) == std::future_status::ready);
    const auto interrupted = waiter.get();
    CHECK(!interrupted && interrupted.error().code == ErrorCode::Closed);
    CHECK(interrupted.error().message == "http client: closed by owner");

    /*
     * 封口即释放逻辑额度：Retiring 中间态已不存在，出借条目当场退役出账，
     * 故 idle/active/dialing 与 budget 全为零。物理回收不是本层承诺，由宿主
     * Engine 收口证明（host.Finish）。
     */
    const auto after_close = client->Stats();
    CHECK(after_close.idle == 0 && after_close.active == 0 && after_close.dialing == 0);
    CHECK(after_close.budget == 0);

    hold->Release();
    auto failed = Get(in_flight);
    CHECK(!failed);
    CHECK(failed.error().code == ErrorCode::OutcomeUnknown);
    CHECK(failed.error().request_phase == bbt::infra::RequestPhase::RequestCommitted);
    bool has_reason = false;
    for (const auto& detail : failed.error().details) {
        if (detail.first == "close_reason" && detail.second == "http client: closed by owner") {
            has_reason = true;
        }
    }
    CHECK(has_reason);

    peer.Stop();
    host.Finish();
    std::cout << "client close during shutdown aborts inflight, then shutdown awaits logical settle\n";
}

/**
 * 坏流退役：非 HTTP 字节→ProtocolError→连接退役不回池；下一请求新建连接成功。
 */
void BadStreamRetire()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    const auto sockets_base = SocketCount();
    http::PoolLimits limits;
    limits.max_connections = 2;
    limits.max_keepalive_connections = 1;
    limits.keepalive_expiry = std::nullopt;
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, limits));
    CHECK(created);
    auto client = std::move(created).value();

    peer.PushConnectionHook([](int fd) {
        // clang-format off

        /**
         * 坏流：合法 HTTP 头前面是垃圾字节，Beast 解析必须拒绝。
         */
        // clang-format on
        (void)HttpPeer::SendForHook(fd, "GARBAGE NOT HTTP\r\n\r\n");
        ::shutdown(fd, SHUT_RDWR);
    });

    auto bad = host.Call([&] { return bbt_co_await client->Get("/poisoned", http::RequestOptions{}, Until()); });
    ExpectCode(bad, ErrorCode::ProtocolError);

    /*
     * 坏流不能回池：唯一连接逻辑退役并立即出账，逻辑额度归零（物理回收由宿主
     * Engine 收口证明）。
     */
    const auto retired = client->Stats();
    CHECK(retired.idle == 0 && retired.active == 0 && retired.dialing == 0);
    CHECK(retired.budget == 0);

    /**
     * 退役后新建连接成功；退役连接没有被复用（第一次 accept 是坏流连接）。
     */
    auto good = host.Call([&] { return bbt_co_await client->Get("/fresh", http::RequestOptions{}, Until()); });
    CHECK(good);
    CHECK(good.value().body == "peer-default");
    CHECK(peer.accept_total() == 2);
    CHECK(peer.requests_total() == 1);
    CHECK(peer.max_requests_on_one_connection() == 1);
    CHECK(WaitUntil([&] { return client->Stats().idle == 1; }));

    /**
     * 退役连接物理收口观察后出账：预算只剩新连接。
     */
    CHECK(WaitUntil([&] { return client->Stats().budget == 1; }, 5s));

    (void)client->Close();
    peer.Stop();
    host.Finish();
    CHECK(WaitUntil([&] { return SocketCount() <= sockets_base; }));
    std::cout << "bad_stream_retire protocol_error=1 retired=1 redial=1\n";
}

/**
 * 省略最终 CallOptions 走真实成功请求（Deadline::max() 缺省），且显式
 * CallOptions{}（epoch 期限）在池/I/O 前拒绝、对端零请求。两种形态分别证明
 * 「省略参数」与「显式过期」是不同语义。
 */
void OmittedCallOptionsDeadline()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    const auto sockets_base = SocketCount();
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, {}));
    CHECK(created);
    auto client = std::move(created).value();

    /**
     * 省略 call：Get 双参形态，真实成功（先前缺省 epoch 必 TimedOut）。
     */
    auto omitted_get = host.Call([&] { return bbt_co_await client->Get("/omitted", http::RequestOptions{}); });
    CHECK(omitted_get);
    CHECK(omitted_get.value().status_code == 200);
    CHECK(omitted_get.value().body == "peer-default");

    /**
     * 省略 call：Send 直接形态（BuildRequest 产物复用同一路径）。
     */
    auto built = host.Call([&] {
        auto prepared = client->BuildRequest("GET", "/omitted-send", http::RequestOptions{});
        CHECK(prepared);
        return bbt_co_await client->Send(prepared.value());
    });
    CHECK(built);
    CHECK(built.value().body == "peer-default");
    CHECK(peer.accept_total() == 1);
    CHECK(peer.requests_total() == 2);

    /**
     * 显式 CallOptions{}：deadline=epoch 已过期，CheckCall 在池借用与序列化
     * 发送之前拒绝；对端观察零新请求（accept/requests 不变）。
     */
    const auto accepts_before = peer.accept_total();
    const auto requests_before = peer.requests_total();
    auto expired =
        host.Call([&] { return bbt_co_await client->Get("/expired", http::RequestOptions{}, CallOptions{}); });
    ExpectCode(expired, ErrorCode::TimedOut);
    CHECK(peer.accept_total() == accepts_before);
    CHECK(peer.requests_total() == requests_before);

    /**
     * Send 路径同样显式过期拒绝。
     */
    auto expired_send = host.Call([&] {
        auto prepared = client->BuildRequest("GET", "/expired-send", http::RequestOptions{});
        CHECK(prepared);
        return bbt_co_await client->Send(prepared.value(), CallOptions{});
    });
    ExpectCode(expired_send, ErrorCode::TimedOut);
    CHECK(peer.requests_total() == requests_before);

    (void)client->Close();
    peer.Stop();
    host.Finish();
    CHECK(WaitUntil([&] { return SocketCount() <= sockets_base; }));
    std::cout << "omitted_call_options get_ok=1 send_ok=1 expired_rejected=2 peer_zero_new=1\n";
}

/**
 * 不传总期限也要应用读超时：分别验证手工请求继承发送方默认值、构造产物保留覆盖。
 */
void OmittedSendReadTimeout()
{
    Watchdog watchdog;
    Host host;
    for (bool built_request : {false, true}) {
        HttpPeer peer;
        auto hold = std::make_shared<PeerHold>();
        peer.PushConnectionHook([hold](int fd) {
            CHECK(HttpPeer::ReadRequestForHook(fd));
            hold->SignalEntered();
            if (hold->WaitRelease(5s)) {
                (void)HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "late"));
            }
        });
        auto options = ClientOptionsFor(peer, {});
        options.SetReadTimeout(built_request ? 30s : 1s);
        auto created = http::Client::Create(host.source, options);
        CHECK(created);
        auto client = std::move(created).value();
        http::ClientRequest request{"POST", peer.base_url() + "/held", {}, "body"};
        if (built_request) {
            http::RequestOptions overrides;
            overrides.SetReadTimeout(1s);
            auto built = client->BuildRequest("POST", "/held", overrides);
            CHECK(built);
            request = std::move(built).value();
            request.body = "body";
        }

        auto pending = host.Submit([client, request] { return bbt_co_await client->Send(request); });
        CHECK(hold->WaitEntered(3s));
        CHECK(pending.wait_for(3s) == std::future_status::ready);
        const auto response = Get(pending);
        ExpectCode(response, ErrorCode::OutcomeUnknown);
        CHECK(response.error().request_phase == RequestPhase::RequestCommitted);
        CHECK(client->Stats().active == 0 && client->Stats().idle == 0);
        CHECK(peer.accept_total() == 1);
        hold->Release();
        CHECK(client->Close());
        peer.Stop();
    }
    host.Finish();
}

/**
 * 先在池里消耗总预算，再进入真实读等待；进入下一阶段不能重置总期限。
 */
void SendTotalAcrossPoolAndRead()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    auto first_hold = std::make_shared<PeerHold>();
    auto second_hold = std::make_shared<PeerHold>();
    peer.PushConnectionHook([first_hold, second_hold](int fd) {
        if (!HttpPeer::ReadRequestForHook(fd)) {
            return;
        }
        first_hold->SignalEntered();
        if (!first_hold->WaitRelease(5s) || !HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "first"))) {
            return;
        }
        if (HttpPeer::ReadRequestForHook(fd)) {
            second_hold->SignalEntered();
            (void)second_hold->WaitRelease(5s);
        }
    });
    http::PoolLimits limits;
    limits.max_connections = 1;
    limits.max_keepalive_connections = 1;
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, limits));
    CHECK(created);
    auto client = std::move(created).value();
    auto first = host.Submit([client] { return bbt_co_await client->Get("/hold", {}, Until(5s)); });
    CHECK(first_hold->WaitEntered(3s));

    http::ClientRequest request{"POST", peer.base_url() + "/total", {}, "body"};
    request.options.DisableTimeout();
    const auto call = Until(3s);
    auto second = host.Submit([client, request, call] { return bbt_co_await client->Send(request, call); });
    CHECK(WaitUntil([&] { return client->Stats().waiting == 1; }));

    /**
     * 故意消耗已确认排队的预算；两个请求到达由对端屏障证明。
     */
    std::this_thread::sleep_until(call.deadline - 1200ms);
    CHECK(second.wait_for(0ms) == std::future_status::timeout);
    first_hold->Release();
    CHECK(second_hold->WaitEntered(1200ms));
    CHECK(Get(first));
    CHECK(second.wait_until(call.deadline + 500ms) == std::future_status::ready);
    const auto outcome = Get(second);
    ExpectCode(outcome, ErrorCode::OutcomeUnknown);
    CHECK(outcome.error().request_phase == RequestPhase::RequestCommitted);
    CHECK(peer.accept_total() == 1);
    CHECK(client->Stats().idle == 0 && client->Stats().active == 0 && client->Stats().waiting == 0);
    second_hold->Release();
    CHECK(client->Close());
    peer.Stop();
    host.Finish();
}

/**
 * keepalive 过期：expiry=0 → 响应后连接立即过期，下一请求必须新建连接
 * （httpcore immediate_expiry 的等价验收，走真实 sweep 而不是 mock）。
 */
void KeepaliveExpiry()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    const auto sockets_base = SocketCount();
    http::PoolLimits limits;
    limits.max_connections = 4;
    limits.max_keepalive_connections = 2;
    limits.keepalive_expiry = std::chrono::milliseconds{0};
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, limits));
    CHECK(created);
    auto client = std::move(created).value();

    auto first = host.Call([&] { return bbt_co_await client->Get("/one", http::RequestOptions{}, Until()); });
    CHECK(first);

    /**
     * 读尽即过期：下一次分配 sweep 必然退役，不会复用。
     */
    auto second = host.Call([&] { return bbt_co_await client->Get("/two", http::RequestOptions{}, Until()); });
    CHECK(second);
    CHECK(peer.accept_total() == 2);
    CHECK(peer.requests_total() == 2);
    CHECK(peer.max_requests_on_one_connection() == 1);

    /**
     * expiry=0：归还即过期，观察面永不出现 idle（sweep 退役），也不会复用。
     */
    CHECK(client->Stats().idle == 0);

    (void)client->Close();
    peer.Stop();
    host.Finish();
    CHECK(WaitUntil([&] { return SocketCount() <= sockets_base; }));
    std::cout << "keepalive_expiry immediate=1 dials=2\n";
}

/**
 * 直接驱动真实池租借，检查责任移动、重复归还、早退/异常及池句柄先销毁。
 */
void LeaseOwnership()
{
    using Pool = http::detail::ConnectionPool;
    using Lease = Pool::Lease;
    static_assert(!std::is_copy_constructible_v<Lease>);
    static_assert(!std::is_copy_assignable_v<Lease>);
    static_assert(std::is_nothrow_move_constructible_v<Lease>);
    static_assert(std::is_nothrow_move_assignable_v<Lease>);
    static_assert(std::is_nothrow_destructible_v<Lease>);

    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    const auto sockets_base = SocketCount();
    http::PoolLimits limits;
    limits.max_connections = 2;
    limits.max_keepalive_connections = 2;
    Pool pool(host.source, limits, 1024 * 1024, std::nullopt);
    const http::detail::Origin origin{"http", "127.0.0.1", static_cast<std::uint16_t>(peer.port())};
    const auto acquire = [&](Pool& owner) {
        return host.Call([&] {
            return bbt_co_await owner.Acquire(
                origin,
                peer.address(),
                http::detail::ResolveDeadlines(
                    {}, {}, Until().deadline, std::chrono::steady_clock::now()));
        });
    };
    const auto empty = [&] {
        return WaitUntil([&] { return pool.Stats().budget == 0; });
    };

    Lease moved;
    {
        auto acquired = acquire(pool);
        CHECK(acquired);
        Lease source(std::move(acquired).value());
        moved = std::move(source);
        CHECK(!source.connection);
        source.Release(true);
    }
    CHECK(pool.Stats().active == 1);
    CHECK(!moved.connection->Net()->IsClosed());
    const auto reused_connection = moved.connection->Net();

    /**
     * 完整 HTTP 回程后确认可复用；移动源销毁没有关闭目标持有的连接。
     */
    auto builder = http::Client::Create(host.source, ClientOptionsFor(peer, limits));
    CHECK(builder);
    auto request = builder.value()->BuildRequest("GET", "/lease", http::RequestOptions{});
    CHECK(request);
    request.value().options.headers.emplace_back("Host", peer.base_url().substr(7));
    auto serialized = http::detail::SerializeRequest(request.value(), "/lease");
    CHECK(serialized);
    CHECK(host.Call([&] {
        auto exchanged = bbt_co_await moved.connection->Exchange(
            request.value(),
            serialized.value(),
            http::detail::ResolveDeadlines(
                request.value().options, {}, Until().deadline, std::chrono::steady_clock::now()));
        CHECK(exchanged);
        CHECK(exchanged.value().response.body == "peer-default");
        CHECK(exchanged.value().keep_alive);
        return true;
    }));
    moved.Release(true);
    moved.Release(false);
    CHECK(!moved.connection);
    CHECK(pool.Stats().idle == 1);
    CHECK(pool.Stats().active == 0);
    CHECK(peer.requests_total() == 1);
    CHECK(peer.accept_total() == 1);

    /**
     * 覆盖已有责任的移动赋值必须先退役旧租借，不能误退役新租借。
     */
    auto first = acquire(pool);
    CHECK(first);
    CHECK(first.value().connection->Net() == reused_connection);
    auto old_connection = first.value().connection->Net();
    auto second = acquire(pool);
    CHECK(second);
    auto new_connection = second.value().connection->Net();
    first.value() = std::move(second).value();
    CHECK(WaitUntil([&] { return old_connection->IsClosed(); }));
    CHECK(!new_connection->IsClosed());
    CHECK(!second.value().connection);
    first.value().Release(false);
    CHECK(WaitUntil([&] { return new_connection->IsClosed(); }));
    CHECK(empty());

    /**
     * 未确认健康时，正常早退和异常展开都保守退役且无需协程析构。
     */
    auto early = host.Call([&] {
        auto acquired = bbt_co_await pool.Acquire(
            origin,
            peer.address(),
            http::detail::ResolveDeadlines(
                {}, {}, Until().deadline, std::chrono::steady_clock::now()));
        CHECK(acquired);
        auto refused = pool.Shutdown(std::chrono::steady_clock::now() + 1s, std::nullopt);
        CHECK(!refused);
        CHECK(refused.error().code == ErrorCode::InvalidContext);
        CHECK(!pool.IsClosed());
        return acquired.value().connection->Net();
    });
    CHECK(WaitUntil([&] { return early->IsClosed(); }));
    CHECK(empty());
    std::shared_ptr<net::IConnection> exceptional;
    bool caught = false;
    try {
        host.Call([&] {
            auto acquired = bbt_co_await pool.Acquire(
                origin,
                peer.address(),
                http::detail::ResolveDeadlines(
                    {}, {}, Until().deadline, std::chrono::steady_clock::now()));
            CHECK(acquired);
            exceptional = acquired.value().connection->Net();
            throw std::runtime_error("lease unwind");
        });
    } catch (const std::runtime_error& error) {
        CHECK(std::string(error.what()) == "lease unwind");
        caught = true;
    }
    CHECK(caught);
    CHECK(WaitUntil([&] { return exceptional->IsClosed(); }));
    CHECK(empty());

    /**
     * 重复归还/移动源析构不能多减 inflight：仍持有一份时必须拒绝排空成功。
     */
    auto held = acquire(pool);
    CHECK(held);
    moved.Release(true);
    ExpectCode(pool.Shutdown(std::chrono::steady_clock::now() + 10ms, std::nullopt), ErrorCode::TimedOut);
    held.value().Release(false);
    CHECK(pool.Shutdown(std::chrono::steady_clock::now() + 1s, std::nullopt));
    CHECK(empty());

    auto owner = std::make_unique<Pool>(host.source, limits, 1024 * 1024, std::nullopt);
    auto survivor = acquire(*owner);
    CHECK(survivor);
    auto surviving_connection = survivor.value().connection->Net();
    owner.reset();
    survivor.value().Release(false);
    CHECK(WaitUntil([&] { return surviving_connection->IsClosed(); }));

    (void)builder.value()->Close();
    pool.RequestClose(MakeError(ErrorCode::Closed, "test complete"));
    peer.Stop();
    host.Finish();
    CHECK(WaitUntil([&] { return SocketCount() <= sockets_base; }));
}

/**
 * 单 worker 的 Co 域逻辑排空：Shutdown(deadline) 以 50ms 分片等待在飞请求，
 * 同 worker 的 pulse 任务必须在等待期间推进；物理收口由 host.Finish 证明。
 */
void ShutdownFromCoroutine()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    auto hold = std::make_shared<PeerHold>();
    peer.PushConnectionHook([hold](int fd) {
        auto request = HttpPeer::ReadRequestForHook(fd);
        CHECK(request);
        hold->SignalEntered();
        (void)hold->WaitRelease(5s);
        CHECK(HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "co-drain")));
    });
    auto created = http::Client::Create(host.source, ClientOptionsFor(peer, {}));
    CHECK(created);
    auto client = std::move(created).value();

    /*
     * 需要等待的 Shutdown 必须给有限绝对期限：无期限组合在任何副作用之前拒绝；
     * 失败调用不得污染关闭位（无首因、未封口），后续合法关闭仍能工作。
     */
    auto unbounded_shutdown = host.Call([&] { return client->Shutdown(bbt::coroutine::Deadline::max()); });
    CHECK(!unbounded_shutdown && unbounded_shutdown.error().code == ErrorCode::InvalidArgument);
    CHECK(!client->IsClosed());
    CHECK(!client->CloseReason().has_value());

    auto in_flight = host.Submit([&] { return bbt_co_await client->Get("/co", http::RequestOptions{}, Until(5s)); });
    CHECK(hold->WaitEntered(5s));
    std::atomic<int> ticks{0};
    auto close_future = host.Submit([&] {
        // clang-format off

        /**
         * Shutdown 在同一调用内等已借出租借与在途操作归零，不推进物理回收。
         */
        // clang-format on
        return client->Shutdown(std::chrono::steady_clock::now() + 5s);
    });
    auto pulse = host.Submit([&] {
        for (int i = 0; i != 50; ++i) {
            ++ticks;
            bbtco_sleep(1);
        }
    });

    /**
     * 分片等待让出唯一 worker：pulse 推进即证明 Co 域没有静默退回原生等待。
     */
    CHECK(WaitUntil([&] { return ticks.load() >= 5; }, 2s));
    CHECK(close_future.wait_for(0ms) != std::future_status::ready);
    hold->Release();
    CHECK(Get(in_flight));
    CHECK(Get(close_future));
    Get(pulse);
    CHECK(ticks.load() >= 5);

    /**
     * 排空成功即逻辑额度归零，可立即观察；重复 Shutdown 幂等成功。
     */
    CHECK(client->Stats().budget == 0);
    CHECK(host.Call([&] { return client->Shutdown(std::chrono::steady_clock::now() + 3s); }));
    CHECK(client->Stats().budget == 0);
    peer.Stop();
    host.Finish();
    std::cout << "http Shutdown Co slices advanced pulse on single worker\n";
}

void ImmediateDuringDial()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    auto pool = std::make_shared<http::detail::ConnectionPool>(host.source, http::PoolLimits{}, 1024, std::nullopt);
    auto entered = std::make_shared<std::promise<void>>();
    auto arrival = entered->get_future();
    auto resume = std::make_shared<bbt::coroutine::sync::CoSignal>();
    http::detail::ConnectionPoolTestAccess::SetBeforeDialHandoff(*pool, [entered, resume] {
        entered->set_value();
        CHECK(resume->Wait({Until(5s).deadline}) == bbt::coroutine::WaitStatus::Completed);
    });

    const http::detail::Origin origin{"http", "127.0.0.1", static_cast<std::uint16_t>(peer.port())};
    auto acquire = host.Submit([pool, origin, address = peer.address()] {
        return bbt_co_await pool->Acquire(
            origin,
            address,
            http::detail::ResolveDeadlines(
                {}, {}, Until().deadline, std::chrono::steady_clock::now()));
    });
    Get(arrival);
    CHECK(pool->Stats().dialing == 1);
    pool->RequestClose(MakeError(ErrorCode::Closed, "http pool: closed by owner"));

    /*
     * 扣住已经成功的 net 拨号，验证封口后的 Shutdown 不会把未交付拨号当成
     * 已结算责任。用已到期限触发一次确定的检查，不靠延时撞窗口。
     */
    const auto stopped = pool->Shutdown(std::chrono::steady_clock::now(), std::nullopt);
    CHECK(!stopped && stopped.error().code == ErrorCode::TimedOut);
    const auto retained = pool->Stats();
    CHECK(retained.budget == 1 && retained.dialing == 1);

    resume->Notify();
    const auto acquired = Get(acquire);
    CHECK(!acquired && acquired.error().code == ErrorCode::Closed);
    CHECK(host.Call([&] { return pool->Shutdown(Until().deadline, std::nullopt); }));
    CHECK(pool->Stats().budget == 0);
    CHECK(WaitUntil([&] { return host.engine->CountConnections() == 0; }));
    peer.Stop();
    host.Finish();
}

/**
 * 重复请求头保持（A8）：同一次请求内重复键与覆盖默认头后的多值头都必须原样上链，
 * 既不在 Client 合并阶段互相覆盖，也不在 Http11 序列化阶段用 set 覆写。
 */
void DuplicateRequestHeaders()
{
    Watchdog watchdog;
    HttpPeer peer;
    Host host;
    auto client_options = ClientOptionsFor(peer, {});
    client_options.headers.emplace_back("X-Override", "def");
    auto created = http::Client::Create(host.source, client_options);
    CHECK(created);
    auto client = std::move(created).value();

    auto response = host.Call([&] {
        http::RequestOptions options;
        options.headers = {
            {"X-Multi", "v1"},
            {"X-Multi", "v2"},
            {"x-override", "r1"},
            {"X-Override", "r2"},
        };
        return bbt_co_await client->Get("/dup", options, Until());
    });
    CHECK(response);
    CHECK(response.value().status_code == 200);

    const auto requests = peer.requests();
    CHECK(requests.size() == 1);
    std::vector<std::string> multi_values;
    std::vector<std::string> override_values;
    for (const auto& [name, value] : requests[0].headers) {
        if (EqualsIgnoreCase(name, "X-Multi")) {
            multi_values.push_back(value);
        } else if (EqualsIgnoreCase(name, "X-Override")) {
            override_values.push_back(value);
        }
    }
    CHECK(HasHeader(requests[0].headers, "X-Default", "d1"));
    CHECK(multi_values == std::vector<std::string>({"v1", "v2"}));
    CHECK(override_values == std::vector<std::string>({"r1", "r2"}));

    CHECK(host.Call([&] { return client->Shutdown(Until().deadline); }));
    peer.Stop();
    host.Finish();
}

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

            /**
             * 延迟初始化后建立稳定基线（对齐 redis_net：warm host 先推进一次）。
             */
            Host warm;
            CHECK(warm.Call([] {
                auto waiter = bbt::coroutine::sync::CoWaiter::Create();
                CHECK(waiter);
                const auto status =
                    waiter->WaitWithCallback({std::chrono::steady_clock::now() + 5ms}, [] { return true; });
                CHECK(status == bbt::coroutine::WaitStatus::TimedOut);
                return true;
            }));
        }
        const std::string test_case = argv[1];
        if (test_case == "get_post_reuse") {
            GetPostReuse();
        } else if (test_case == "client_request_mixed_reuse") {
            ClientRequestMixedReuse();
        } else if (test_case == "lease_ownership") {
            LeaseOwnership();
        } else if (test_case == "pool_queue_timeout") {
            PoolQueueTimeout();
        } else if (test_case == "close_cancel_race") {
            CloseCancelRace();
        } else if (test_case == "client_close_reason") {
            ClientCloseReason();
        } else if (test_case == "client_shutdown_drain") {
            ClientShutdownDrain();
        } else if (test_case == "client_shutdown_interrupted_by_close") {
            ClientShutdownInterruptedByClose();
        } else if (test_case == "close_options_co") {
            ShutdownFromCoroutine();
        } else if (test_case == "immediate_during_dial") {
            ImmediateDuringDial();
        } else if (test_case == "bad_stream_retire") {
            BadStreamRetire();
        } else if (test_case == "keepalive_expiry") {
            KeepaliveExpiry();
        } else if (test_case == "omitted_call_options") {
            OmittedCallOptionsDeadline();
        } else if (test_case == "omitted_send_read_timeout") {
            OmittedSendReadTimeout();
        } else if (test_case == "send_total_across_pool_and_read") {
            SendTotalAcrossPoolAndRead();
        } else if (test_case == "duplicate_request_headers") {
            DuplicateRequestHeaders();
        } else {
            CHECK(false);
        }
    } catch (const std::exception& error) {
        std::cerr << "http_net_test exception: " << error.what() << '\n';
        return 1;
    }
    std::cout << "http_net_test case=" << argv[1] << " PASS\n";
    return 0;
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    return bbt_net_test::RunTestProcessExit([&] { return Run(argc, argv); });
}
