#include "TestSupport.hpp"
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/http/detail/ServerTestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>
#include <boost/beast/http.hpp>
#include "../net/ProcessRuntimeTestMain.hpp"

using namespace http_net_test;
namespace http = bbt::infra::http;
namespace wire = boost::beast::http;

namespace {
struct ServerFixture {
    EngineHost& native;
    const std::shared_ptr<net::Engine>& engine;
    const net::Address& address;
    std::shared_ptr<http::Server> server;

    ServerFixture(
        EngineHosts& hosts,
        http::ServerHandler handler,
        http::ServerOptions options = {},
        bool start = true,
        std::int64_t outbound = 1024 * 1024,
        unsigned loops = 1,
        std::size_t handoff_capacity = 16) :
        native(*hosts.emplace_back(std::make_unique<EngineHost>(handoff_capacity))),
        engine(native.engine),
        address(native.address)
    {
        auto made = http::Server::Create(native.acceptor, std::move(handler), options);
        CHECK(made);
        server = std::move(made).value();
        net::EngineConfig config;
        config.runtime_progress = net::RuntimeProgress::Independent;
        config.options.num_event_loop = loops;
        config.options.max_outbound_bytes = outbound;
        config.options.socket_send_buffer = 4096;
        std::error_code error;
        config.listen_addresses = {net::Address::Ip("127.0.0.1", 0, error)};
        CHECK(!error);
        native.Start(std::move(config));
        if (start) {
            CHECK(server->Start());
        }
    }

    std::string Url() const { return "http://127.0.0.1:" + std::to_string(address.Port()); }

    bbt_co_async void Finish()
    {
        CHECK(bbt_co_await server->Shutdown(std::chrono::steady_clock::now() + 3s));
        CHECK(server->Close());
        auto stats = server->Stats();
        CHECK(stats.tasks == 0 && stats.sessions == 0 && stats.inflight == 0);
        CHECK(engine->Phase() == net::EnginePhase::Running);
        server.reset();
        native.RequestClose();
        CHECK(WaitUntil([&] { return native.Returned(); }));
        std::cout << "server receipt http_tasks=0 sessions=0 inflight=0\n";
    }
};

struct Peer {
    int fd{-1};
    std::string pending;

    explicit Peer(const net::Address& address, bool small_receive = false)
    {
        fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        CHECK(fd >= 0);
        timeval timeout{5, 0};
        CHECK(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
        CHECK(::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0);
        if (small_receive) {
            int size = 4096;
            CHECK(::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &size, sizeof(size)) == 0);
        }
        sockaddr_in target{};
        target.sin_family = AF_INET;
        target.sin_port = htons(address.Port());
        target.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&target), sizeof(target)) == 0);
    }

    ~Peer()
    {
        if (fd >= 0) {
            ::close(fd);
        }
    }

    void Send(const std::string& bytes) { CHECK(HttpPeer::SendForHook(fd, bytes)); }

    http::Response Read(bool head = false)
    {
        wire::response_parser<wire::string_body> parser;
        parser.body_limit(16 * 1024 * 1024);
        parser.eager(true);
        parser.skip(head);
        while (!parser.is_done()) {
            if (!pending.empty()) {
                boost::system::error_code error;
                const auto consumed = parser.put(boost::asio::buffer(pending), error);
                pending.erase(0, consumed);
                CHECK(!error || error == wire::error::need_more);
                if (parser.is_done()) {
                    break;
                }
                if (consumed) {
                    continue;
                }
            }
            char bytes[32768];
            CHECK(PollPeer(fd, POLLIN, 5s) == 1);
            auto size = ::recv(fd, bytes, sizeof(bytes), MSG_DONTWAIT);
            CHECK(size > 0);
            pending.append(bytes, static_cast<std::size_t>(size));
        }
        const auto& message = parser.get();
        http::Response out{static_cast<int>(message.result_int()), {}, message.body()};
        for (auto& field : message) {
            out.headers.emplace_back(std::string(field.name_string()), std::string(field.value()));
        }
        return out;
    }

    std::string ReadToClose()
    {
        std::string response;
        char buffer[1024];
        for (;;) {
            CHECK(PollPeer(fd, POLLIN, 3s) == 1);
            const auto n = ::recv(fd, buffer, sizeof(buffer), MSG_DONTWAIT);
            if (n == 0 || (n < 0 && errno == ECONNRESET)) {
                return response;
            }
            CHECK(n > 0);
            response.append(buffer, static_cast<std::size_t>(n));
        }
    }

    bool Eof()
    {
        char bytes[64];
        CHECK(PollPeer(fd, POLLIN, 5s) == 1);
        const auto n = ::recv(fd, bytes, sizeof(bytes), MSG_DONTWAIT);
        return n == 0 || (n < 0 && errno == ECONNRESET);
    }

    /**
     * 在 patience 内既无数据也未 EOF（用于证明背压期间连接保持打开）。
     */
    bool Quiet(std::chrono::milliseconds patience) { return PollPeer(fd, POLLIN, patience) == 0; }
};

struct NativeGate {
    std::promise<void> ready;
    std::future<void> arrival{ready.get_future()};
    std::promise<void> release;
    std::shared_future<void> released{release.get_future().share()};
    std::atomic<bool> claimed{false};
    std::atomic<bool> opened{false};

    void PauseOnce()
    {
        if (claimed.exchange(true)) {
            return;
        }
        ready.set_value();
        released.wait();
    }

    void Open()
    {
        if (!opened.exchange(true)) {
            release.set_value();
        }
    }
};

struct OpenOnExit {
    NativeGate& gate;

    ~OpenOnExit() { gate.Open(); }
};

http::ServerHandler Echo()
{
    return [](IncomingCallContext ctx, http::IncomingRequest request) {
        CHECK(ctx.peer_principal.empty());
        CHECK(ctx.deadline > std::chrono::steady_clock::now());
        return result<http::Response>::ok(
            {request.target == "/missing" ? 404 : 200, {}, request.method == "POST" ? request.body : request.target});
    };
}

void WireCases(EngineHosts& hosts)
{
    std::atomic<unsigned> calls{0};
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest request) {
        ++calls;
        int status = request.target == "/204" ? 204 : request.target == "/304" ? 304 : 200;
        return result<http::Response>::ok({status, {}, request.method == "POST" ? request.body : request.target});
    });
    Peer peer(host.address);
    peer.Send("POST /echo HTTP/1.1\r\nHo");
    CHECK(WaitUntil([&] { return host.server->Stats().sessions == 1; }));
    CHECK(calls == 0);
    peer.Send("st: localhost\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nab");
    CHECK(calls == 0);
    peer.Send(
        "c\r\n2\r\nde\r\n0\r\n\r\nGET /next HTTP/1.1\r\nHost: localhost\r\n\r\n"
        "HEAD /head HTTP/1.1\r\nHost: localhost\r\n\r\n"
        "GET /204 HTTP/1.1\r\nHost: localhost\r\n\r\n"
        "GET /304 HTTP/1.1\r\nHost: localhost\r\n\r\n");

    /**
     * FIN 后完整合法请求仍须回复
     */
    CHECK(::shutdown(peer.fd, SHUT_WR) == 0);
    CHECK(peer.Read().body == "abcde");
    CHECK(peer.Read().body == "/next");
    auto head = peer.Read(true);
    CHECK(head.status_code == 200 && head.body.empty());
    CHECK(peer.Read().status_code == 204);
    CHECK(peer.Read().status_code == 304);

    /**
     * 无 HEAD/204/304 幽灵 body 污染下一响应
     */
    CHECK(peer.Eof() && peer.pending.empty());
    CHECK(calls == 5 && host.server->Stats().accepted == 1);
    bbt_co_await host.Finish();
}

void StopAuthorization(EngineHosts& hosts)
{
    Gate gate;
    std::atomic<unsigned> calls{0};
    http::Server* server = nullptr;
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest) {
        ++calls;
        ExpectCode(bbt_co_await server->Shutdown(std::chrono::steady_clock::now() + 1s), ErrorCode::InvalidContext);
        gate.Pause();
        return result<http::Response>::ok({200, {}, "authorized-reply"});
    });
    server = host.server.get();
    Peer peer(host.address);
    peer.Send("GET /one HTTP/1.1\r\nHost: localhost\r\n\r\n");
    CHECK(WaitUntil([&] { return gate.entered.load(); }));
    CHECK(server->Stats().inflight == 1 && !server->CloseReason());
    Peer idle(host.address);
    Peer partial(host.address);
    partial.Send("POST /partial HTTP/1.1\r\nHost: a\r\nContent-Length: 9\r\n\r\npart");
    CHECK(WaitUntil([&] { return server->Stats().sessions == 3; }));
    server->StopAccepting();

    /**
     * 封口后到达的 pipeline 请求不得再授权；读取侧停下，已授权回复仍须写完。
     */
    peer.Send("GET /two HTTP/1.1\r\nHost: localhost\r\n\r\n");
    CHECK(idle.Eof() && partial.Eof());
    ExpectCode(bbt_co_await server->Shutdown(std::chrono::steady_clock::now() + 20ms), ErrorCode::TimedOut);
    CHECK(calls == 1);
    gate.Release();
    CHECK(peer.Read().body == "authorized-reply");
    CHECK(peer.Eof());

    /**
     * 同连接第二请求在停止门后不得授权
     */
    CHECK(calls == 1);
    bbt_co_await host.Finish();
}

void ReplyDrain(EngineHosts& hosts)
{
    const std::string large(2 * 1024 * 1024, 'R');
    std::atomic<bool> returned{false};
    NativeGate gate;

    /**
     * 大响应显式超过 net 单次接纳上限，必须分块
     */
    ServerFixture host(
        hosts,
        [&](IncomingCallContext, http::IncomingRequest) {
            returned = true;
            return result<http::Response>::ok({200, {}, large});
        },
        {},
        true,
        8192);
    OpenOnExit cleanup{gate};
    Access::SetWriteReadyBarrierOnce(*host.engine, [&] { gate.PauseOnce(); });
    Peer peer(host.address);
    peer.Send("GET /large HTTP/1.1\r\nHost: localhost\r\n\r\n");
    CHECK(Ready(gate.arrival, 3s));
    CHECK(returned && host.server->Stats().inflight == 1);
    host.server->StopAccepting();
    auto drain = bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 20ms);
    const bool held = !drain && drain.error().code == ErrorCode::TimedOut;

    /**
     * 即使断言失败也先释放 owner，避免测试自身死锁
     */
    gate.Open();
    CHECK(held);
    CHECK(peer.Read().body == large);
    CHECK(peer.Eof());
    bbt_co_await host.Finish();
}

void CloseTimeout(EngineHosts& hosts)
{
    Gate gate;
    std::atomic<bool> handler_done{false};
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest) {
        gate.Pause();
        handler_done = true;
        return result<http::Response>::ok({200, {}, "must-not-write"});
    });
    Peer peer(host.address);
    peer.Send("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
    CHECK(WaitUntil([&] { return gate.entered.load(); }));
    (void)host.server->Close();
    (void)host.server->Close();

    /**
     * handler 仍阻塞时 Shutdown 不得谎报排空：到期如实 TimedOut，封口与首因
     * 保持 Close 已发布的 Closed，不隐式升级、不把在途责任清零。
     */
    ExpectCode(bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 20ms), ErrorCode::TimedOut);
    auto reason = host.server->CloseReason();
    CHECK(reason.has_value() && reason->code == ErrorCode::Closed);

    /**
     * Immediate 已让在途序号失败，但 handler 协程仍阻塞：inflight 名额保留到
     * 协程退出，不能提前把容量还给新请求；任务责任同样保留。
     */
    CHECK(host.server->Stats().inflight == 1 && host.server->Stats().tasks >= 1);
    CHECK(!handler_done.load());
    CHECK(peer.Eof());
    gate.Release();
    bbt_co_await host.Finish();
}

/**
 * Shutdown：封口 + 等已授权 handler/reply 真实排空。有限预算内 inflight>0
 * 诚实 TimedOut 且保持封口（首因已发布为 Closed、到期不回滚、不隐式转 Close）；
 * handler 放行后再等待即成功。
 */
void ShutdownDrain(EngineHosts& hosts)
{
    Gate gate;
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest) {
        gate.Pause();
        return result<http::Response>::ok({200, {}, "drained"});
    });
    Peer peer(host.address);
    peer.Send("GET /drain HTTP/1.1\r\nHost: localhost\r\n\r\n");
    CHECK(WaitUntil([&] { return gate.entered.load(); }));
    CHECK(host.server->Stats().inflight == 1);

    ExpectCode(bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 50ms), ErrorCode::TimedOut);
    auto first = host.server->CloseReason();

    /**
     * 封口即发布首因，到期不回滚
     */
    CHECK(first.has_value() && first->code == ErrorCode::Closed);

    gate.Release();
    CHECK(peer.Read().body == "drained");
    CHECK(peer.Eof());
    CHECK(bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 2s));
    (void)host.server->Close(MakeError(ErrorCode::Unavailable, "owner shutdown complete"));
    auto reason = host.server->CloseReason();

    /**
     * 首因固定，升级不覆盖
     */
    CHECK(reason.has_value() && reason->code == ErrorCode::Closed);
    bbt_co_await host.Finish();
}

/**
 * Shutdown 超时后仍拒新：同连接后续请求不再授权，且服务保持封口直到显式 Close。
 */
void ShutdownTimeout(EngineHosts& hosts)
{
    Gate gate;
    std::atomic<unsigned> calls{0};
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest) {
        ++calls;
        gate.Pause();
        return result<http::Response>::ok({200, {}, "late"});
    });
    Peer peer(host.address);
    peer.Send("GET /first HTTP/1.1\r\nHost: localhost\r\n\r\n");
    CHECK(WaitUntil([&] { return gate.entered.load(); }));
    ExpectCode(bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 50ms), ErrorCode::TimedOut);
    CHECK(host.server->CloseReason().has_value());
    CHECK(calls == 1);
    gate.Release();
    CHECK(peer.Read().body == "late");

    /**
     * 封口后回复 keep_alive=false
     */
    CHECK(peer.Eof());
    bbt_co_await host.Finish();
}

/**
 * Close 打断正在等待的 Shutdown，返回首次发布的原因，不等仍在运行的 handler。
 */
void ShutdownInterruptedByClose(EngineHosts& hosts)
{
    Gate gate;
    std::atomic<bool> handler_done{false};
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest) {
        gate.Pause();
        handler_done = true;
        return result<http::Response>::ok({200, {}, "must-not-write"});
    });
    Peer peer(host.address);
    peer.Send("GET /hold HTTP/1.1\r\nHost: localhost\r\n\r\n");
    CHECK(WaitUntil([&] { return gate.entered.load(); }));

    auto waiter = SubmitCo(
        [server = host.server.get()] { return bbt_co_await server->Shutdown(std::chrono::steady_clock::now() + 5s); });

    /**
     * 屏障：优雅关闭已封口并发布首因（只读观察，不重复触发封口）。
     */
    CHECK(WaitUntil([&] { return host.server->CloseReason().has_value(); }));

    /**
     * 仍在排空
     */
    CHECK(waiter.wait_for(0ms) == std::future_status::timeout);
    (void)host.server->Close(MakeError(ErrorCode::Unavailable, "owner abort"));
    CHECK(Ready(waiter, 2s));
    const auto interrupted = waiter.get();
    CHECK(!interrupted && interrupted.error().code == ErrorCode::Closed);
    CHECK(interrupted.error().message == "http server: closed by owner");

    /**
     * 首因固定：Shutdown 封口时已发布默认 Closed，随后显式 Close(Unavailable)
     * 只补不覆盖。
     */
    CHECK(host.server->CloseReason().has_value());
    CHECK(host.server->CloseReason()->code == ErrorCode::Closed);
    CHECK(host.server->CloseReason()->message == "http server: closed by owner");

    /**
     * handler 协程仍运行，放弃后额度未归还
     */
    CHECK(host.server->Stats().inflight == 1);

    /**
     * handler 仍阻塞：确为 Close 打断
     */
    CHECK(!handler_done.load());
    const auto settling = bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 30ms);
    CHECK(!settling && settling.error().code == ErrorCode::TimedOut);
    gate.Release();
    bbt_co_await host.Finish();
}

void Security(EngineHosts& hosts)
{
    std::atomic<unsigned> calls{0};
    http::ServerOptions options;
    options.limits.max_header_bytes = 512;
    options.max_target_bytes = 64;
    options.limits.max_body_bytes = 32;
    options.limits.incoming_timeout = 300ms;
    ServerFixture host(
        hosts,
        [&](IncomingCallContext, http::IncomingRequest request) -> result<http::Response> {
            ++calls;
            unsigned hosts = 0;
            for (const auto& field : request.headers) {
                if (boost::beast::iequals(field.first, "Host")) {
                    ++hosts;
                    CHECK(field.second == "a");
                }
            }
            CHECK(hosts == 1);
            if (request.target == "/throw") {
                throw std::runtime_error("isolated");
            }
            if (request.target == "/bad-status") {
                return result<http::Response>::ok({101, {}, {}});
            }
            if (request.target == "/bad-header") {
                return result<http::Response>::ok({200, {{"X", "a\r\nb"}}, {}});
            }
            if (request.target == "/bad-frame") {
                return result<http::Response>::ok({200, {{"Content-Length", "1"}}, "x"});
            }
            return result<http::Response>::ok({200, {}, "ok"});
        },
        options);
    const std::vector<std::string> invalid{
        "GET / HTTP/1.1\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: a:invalid\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: .\r\n\r\n",
        "GET /bad%Q0 HTTP/1.1\r\nHost: a\r\n\r\n",
        "GET /bad\\path HTTP/1.1\r\nHost: a\r\n\r\n",
        "POST / HTTP/1.1\r\nHost: a\r\nExpect: 100-continue\r\nContent-Length: 4\r\n\r\n",
        "CONNECT a:80 HTTP/1.1\r\nHost: a\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: a\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n",
        "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 33\r\n\r\n",
        "GET /" + std::string(65, 'a') + " HTTP/1.1\r\nHost: a\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: a\r\nX: " + std::string(513, 'h') + "\r\n\r\n",
        "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n"};
    for (const auto& request : invalid) {
        Peer peer(host.address);
        peer.Send(request);
        const bool rejected = peer.Eof();
        if (!rejected) {
            std::cerr << "unexpected acceptance: " << request << '\n';
        }
        CHECK(rejected);
    }
    CHECK(calls == 0);
    for (const std::string target : {"/bad-status", "/bad-header", "/bad-frame"}) {
        Peer peer(host.address);
        peer.Send("GET " + target + " HTTP/1.1\r\nHost: a\r\n\r\n");
        CHECK(peer.Eof());
    }
    {
        Peer peer(host.address);
        peer.Send("GET /throw HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
        CHECK(peer.Read().status_code == 500);
        CHECK(peer.Eof());
    }
    {

        /**
         * Boost 1.90 parser::on_trailer_field_impl 丢弃 forbidden trailer；断言其
         * 不进入 owning headers/不覆盖 Host，而不是误要求合法消息必须断开。
         */
        Peer peer(host.address);
        peer.Send(
            "POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n"
            "1\r\nx\r\n0\r\nHost: b\r\n\r\n");
        CHECK(peer.Read().body == "ok");
        CHECK(peer.Eof());
    }
    CHECK(calls == 5);
    bbt_co_await host.Finish();
}

http::ServerHandler CountingEcho(std::shared_ptr<std::atomic<unsigned>> hits)
{
    return [hits = std::move(hits)](IncomingCallContext, http::IncomingRequest request) {
        ++*hits;
        return result<http::Response>::ok({200, {}, std::move(request.body)});
    };
}

void HostPorts(EngineHosts& hosts)
{
    auto hits = std::make_shared<std::atomic<unsigned>>(0);
    ServerFixture host(hosts, CountingEcho(hits));
    for (const std::string authority :
         {"example.com:0",
          "example.com:00",
          "example.com:080",
          "example.com:",
          "[::1]:0",
          "[::1]:",
          "example.com:65536"}) {
        Peer peer(host.address);
        peer.Send("GET / HTTP/1.1\r\nHost: " + authority + "\r\nConnection: close\r\n\r\n");
        CHECK(peer.ReadToClose().empty());
        CHECK(hits->load() == 0u);
    }
    unsigned valid = 0;
    for (const std::string authority : {"example.com:80", "[::1]:8080", "example.com:65535", "example.com", "[::1]"}) {
        Peer peer(host.address);
        peer.Send("GET / HTTP/1.1\r\nHost: " + authority + "\r\nConnection: close\r\n\r\n");
        CHECK(peer.ReadToClose().find("HTTP/1.1 200") == 0u);
        ++valid;
        CHECK(hits->load() == valid);
    }
    bbt_co_await host.Finish();
}

void ObsFoldAndBodyBoundary(EngineHosts& hosts)
{
    auto hits = std::make_shared<std::atomic<unsigned>>(0);
    http::ServerOptions options;
    options.limits.max_header_bytes = 128;
    options.max_target_bytes = 64;
    ServerFixture host(hosts, CountingEcho(hits), options);
    const std::string head = "GET / HTTP/1.1\r\nHost: example.com\r\nX-Test: first";
    {
        Peer peer(host.address);
        peer.Send(head + "\r\n second\r\n\r\n");
        CHECK(peer.ReadToClose().find("HTTP/1.1 400") == 0u);
    }
    for (const auto& prefix : {std::string("\r\n"), std::string("\r")}) {
        auto waits = std::make_shared<std::atomic<unsigned>>(0);
        Access::ArmHook(*host.engine, net::HookPoint::BeforeDataWaiter, [waits] { ++*waits; });
        Peer peer(host.address);
        CHECK(WaitUntil([&] { return waits->load() != 0; }, 2s));
        const auto before = waits->load();
        peer.Send(head + prefix);

        /**
         * 后缀要等 reader 耗尽前缀并重新等待读，避免 TCP 合并两次发送。
         */
        CHECK(WaitUntil([&] { return waits->load() > before; }, 2s));
        peer.Send(prefix.size() == 2 ? "\tsecond\r\n\r\n" : "\n second\r\n\r\n");
        CHECK(peer.ReadToClose().find("HTTP/1.1 400") == 0u);
    }
    CHECK(hits->load() == 0u);
    {
        Peer peer(host.address);
        const std::string body = "\r\n text\r\n\tmore";
        peer.Send(
            "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body
            + head + "\r\n second\r\n\r\n");
        const auto response = peer.ReadToClose();
        CHECK(response.find("HTTP/1.1 200") == 0u);
        const auto head_end = response.find("\r\n\r\n");
        CHECK(head_end != std::string::npos);
        CHECK(response.substr(head_end + 4, body.size()) == body);
        CHECK(response.find("HTTP/1.1 400", head_end + 4) == head_end + 4 + body.size());
        CHECK(hits->load() == 1u);
    }

    const std::string prefix = "GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\nX-Pad: ";
    const std::string terminator = "\r\n\r\n";
    const auto padded = prefix + std::string(options.limits.max_header_bytes - prefix.size() - terminator.size(), 'x');
    {
        Peer peer(host.address);
        peer.Send(padded + terminator);
        CHECK(peer.ReadToClose().find("HTTP/1.1 200") == 0u);
        CHECK(hits->load() == 2u);
    }
    {
        Peer peer(host.address);
        peer.Send(padded + 'x' + terminator);
        CHECK(peer.ReadToClose().empty());
        CHECK(hits->load() == 2u);
    }
    {
        auto waits = std::make_shared<std::atomic<unsigned>>(0);
        Access::ArmHook(*host.engine, net::HookPoint::BeforeDataWaiter, [waits] { ++*waits; });
        Peer peer(host.address);
        CHECK(WaitUntil([&] { return waits->load() != 0; }, 2s));
        const auto before = waits->load();
        peer.Send(padded + "\r\n\r");
        CHECK(WaitUntil([&] { return waits->load() > before; }, 2s));
        CHECK(hits->load() == 2u);
        peer.Send("\n");
        CHECK(peer.ReadToClose().find("HTTP/1.1 200") == 0u);
        CHECK(hits->load() == 3u);
    }
    bbt_co_await host.Finish();
}

void IncomingDeadline(EngineHosts& hosts)
{
    Gate gate;
    std::promise<bbt::co::Deadline> deadline;
    auto future = deadline.get_future();
    http::ServerOptions options;
    options.limits.incoming_timeout = 80ms;
    ServerFixture host(
        hosts,
        [&](IncomingCallContext ctx, http::IncomingRequest) {
            deadline.set_value(ctx.deadline);
            gate.Pause();
            return result<http::Response>::ok({200, {}, "late"});
        },
        options);
    {
        Peer partial(host.address);
        partial.Send("POST /slow HTTP/1.1\r\nHost: a\r\nContent-Length: 8\r\n\r\npart");
        CHECK(partial.Eof());
        CHECK(host.server->Stats().requests == 0);
    }
    Peer peer(host.address);
    peer.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto end = Get(future);
    CHECK(WaitUntil([&] { return gate.entered.load(); }));
    CHECK(WaitUntil([&] { return std::chrono::steady_clock::now() >= end + 5ms; }));
    gate.Release();
    CHECK(peer.Eof());
    CHECK(host.server->Stats().requests == 1);
    bbt_co_await host.Finish();
}

void StartWithoutAcceptHandoff(EngineHosts& hosts)
{
    ServerFixture host(hosts, Echo(), {}, false, 1024 * 1024, 1, 0);
    CHECK(host.address.Port() != 0);
    CHECK(host.server->Start());
    CHECK(WaitUntil([&] { return host.server->Stats().tasks == 0; }));
    bbt_co_await host.Finish();
}

void StartAndCapacity(EngineHosts& hosts)
{
    {
        auto engine = net::Engine::Create(std::shared_ptr<net::RawHandler>{});
        auto made = http::Server::Create(MakeTcpAcceptor(engine), Echo());
        CHECK(made && engine->Phase() == net::EnginePhase::Idle);
        ExpectCode(made.value()->Start(), ErrorCode::InvalidContext);
        CHECK(made.value()->Stats().tasks == 0);
        (void)made.value()->Close();
        CHECK(bbt_co_await made.value()->Shutdown(std::chrono::steady_clock::now() + 1s));
    }
    http::ServerOptions options;
    options.limits.max_connections = 1;
    options.limits.incoming_timeout = 200ms;
    ServerFixture host(hosts, Echo(), options, false, 1024 * 1024, 1, 1);

    /**
     * 原生反例只借用指针，不接管协议对象；探针结束后协程仍能操作未封口的 Server。
     */
    auto native_probe = std::async(std::launch::async, [acceptor = host.native.acceptor, server = host.server.get()] {
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        ExpectCode(http::Server::Create(acceptor, Echo()), ErrorCode::InvalidContext);
        ExpectCode(server->Start(), ErrorCode::InvalidContext);
        ExpectCode(server->Close(), ErrorCode::InvalidContext);
        ExpectCode(bbt_co_await server->Shutdown(deadline), ErrorCode::InvalidContext);
        ExpectCode(bbt_co_await server->Shutdown(bbt::co::Deadline::max()), ErrorCode::InvalidArgument);
    });
    Get(native_probe);
    CHECK(!host.server->CloseReason() && host.server->Stats().tasks == 0);

    http::ServerTestAccess::FailNextTask(*host.server);
    ExpectCode(host.server->Start(), ErrorCode::RuntimeUnavailable);
    CHECK(host.server->Stats().tasks == 0);

    /**
     * 未 Start 的 Shutdown 没有在途责任：封口即完成（不再要求先 StopAccepting）。
     */
    CHECK(bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 1s));
    CHECK(host.server->CloseReason().has_value());
    ExpectCode(host.server->Start(), ErrorCode::Closed);
    bbt_co_await host.Finish();
    {
        ServerFixture next(hosts, Echo(), options, true, 1024 * 1024, 1, 1);
        ExpectCode(next.server->Start(), ErrorCode::Closed);
        http::ServerTestAccess::FailNextTask(*next.server);
        Peer first(next.address);
        first.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n");
        CHECK(first.Eof());
        CHECK(WaitUntil([&] { return next.server->Stats().sessions == 0; }));
        Peer second(next.address);
        second.Send("GET /good HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
        CHECK(second.Read().body == "/good");
        CHECK(second.Eof());
        CHECK(next.server->Stats().accepted == 2 && next.server->Stats().requests == 1);
        bbt_co_await next.Finish();
    }
}

void LogicalCapacity(EngineHosts& hosts)
{
    NativeGate gate;
    http::ServerOptions options;
    options.limits.max_connections = 1;
    options.limits.incoming_timeout = 3s;
    ServerFixture host(hosts, Echo(), options, true, 1024 * 1024, 2, 1);
    OpenOnExit cleanup{gate};
    Access::SetShutdownBarrierOnce(*host.engine, [&] { gate.PauseOnce(); });
    Peer first(host.address);
    first.Send("GET /first HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
    CHECK(first.Read().body == "/first");
    CHECK(Ready(gate.arrival, 3s));
    CHECK(WaitUntil([&] { return host.server->Stats().tasks == 1; }));
    const auto held = host.server->Stats();
    CHECK(held.sessions == 0 && held.retiring == 0 && held.inflight == 0);
    Peer second(host.address);
    second.Send("GET /second HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");

    /**
     * 第二连接进入另一真实 sub owner/handoff，第一 fd 仍被屏障扣留。
     */
    CHECK(WaitUntil([&] { return Access::ConnectionCount(*host.engine) == 2; }));
    CHECK(second.Read().body == "/second");
    gate.Open();
    CHECK(first.Eof() && second.Eof());
    CHECK(host.server->Stats().accepted == 2 && host.server->Stats().requests == 2);
    bbt_co_await host.Finish();
}

/**
 * 全局 inflight 是硬背压：额度满时 reader 暂停读/解析，连接保持打开、已读字节
 * 不丢；名额释放后继续按请求顺序服务。不是「超限即断开」。
 */
void InflightLimit(EngineHosts& hosts)
{
    Gate gate;
    std::atomic<unsigned> calls{0};
    http::ServerOptions options;
    options.limits.max_inflight = 1;
    ServerFixture host(
        hosts,
        [&](IncomingCallContext, http::IncomingRequest request) {
            if (calls.fetch_add(1) == 0) {
                gate.Pause();
            }
            return result<http::Response>::ok({200, {}, request.target});
        },
        options);
    Peer first(host.address);
    first.Send("GET /active HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
    CHECK(WaitUntil([&] { return gate.entered.load(); }));
    Peer second(host.address);
    second.Send("GET /overload HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");

    /**
     * 名额满：第二连接既不回包也不断开，reader 停在接纳门前。
     */
    CHECK(second.Quiet(150ms));
    CHECK(calls == 1 && host.server->Stats().inflight == 1 && host.server->Stats().accepted == 2);
    gate.Release();
    CHECK(first.Read().body == "/active" && first.Eof());
    CHECK(second.Read().body == "/overload" && second.Eof());
    CHECK(calls == 2 && host.server->Stats().requests == 2);
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 0 && host.server->Stats().sessions == 0; }));
    bbt_co_await host.Finish();
}

/**
 * 请求级派发：同连接 pipeline 中 B 的 handler 先完成，线上仍按 A→B 回复。
 * 执行顺序（副作用）与响应顺序分开断言；A 未完成时 writer 不得抢写 B。
 */
void OversizedLaterResponse(EngineHosts& hosts);

void PipelineOrder(EngineHosts& hosts)
{
    Gate gate_a;
    std::atomic<unsigned> side{0};
    std::atomic<unsigned> a_side{0};
    std::atomic<unsigned> b_side{0};
    std::atomic<bool> b_done{false};
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest request) {
        const auto current = ++side;
        if (request.target == "/a") {
            a_side = current;
            gate_a.Pause();
            return result<http::Response>::ok({200, {}, "A"});
        }
        if (request.target == "/b") {
            b_side = current;
            b_done = true;
            return result<http::Response>::ok({200, {}, "B"});
        }
        return result<http::Response>::ok({200, {}, request.target});
    });
    Peer peer(host.address);
    peer.Send(
        "GET /a HTTP/1.1\r\nHost: a\r\n\r\nGET /b HTTP/1.1\r\nHost: a\r\n\r\n"
        "GET /c HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
    CHECK(WaitUntil([&] { return gate_a.entered.load(); }));
    CHECK(WaitUntil([&] { return b_done.load(); }, 2s));

    /**
     * A 先执行，B 在 A 仍挂起时完成
     */
    CHECK(a_side == 1 && b_side > a_side);
    CHECK(host.server->Stats().inflight >= 2);

    /**
     * 前序未完成：B 的响应不得抢写
     */
    CHECK(peer.Quiet(150ms));
    auto draining = bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 30ms);
    CHECK(!draining && draining.error().code == ErrorCode::TimedOut);

    /**
     * 超时保留责任，不谎报排空
     */
    CHECK(host.server->Stats().inflight >= 2);
    gate_a.Release();
    CHECK(peer.Read().body == "A");
    CHECK(peer.Read().body == "B");
    CHECK(peer.Read().body == "/c");
    CHECK(bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 2s));
    bbt_co_await host.Finish();
    OversizedLaterResponse(hosts);
}

/**
 * 后序超大响应在发布入队前被拒绝——结果不进入队列，整条连接按协议放弃。
 * 前序已接纳但在飞的请求随连接明确失败（inflight 结算归零），线上不出现超大
 * 响应；A 的迟到结果只释放自身，不复活连接。
 *
 * 后半段用真实收口握手而不是固定 sleep：A 的 handler 返回后置 a_produced，
 * 受管任务数落到只剩 accept（1）才说明 A 的 handler 任务已退出——发布点
 * Publish 在该任务体内同步执行，任务退出即证明迟到结果确实到达并被丢弃。
 */
void OversizedLaterResponse(EngineHosts& hosts)
{
    Gate gate_a;
    std::atomic<bool> a_produced{false};
    std::atomic<bool> b_produced{false};
    http::ServerOptions options;
    options.limits.max_body_bytes = 64;
    ServerFixture host(
        hosts,
        [&](IncomingCallContext, http::IncomingRequest request) {
            if (request.target == "/a") {
                gate_a.Pause();
                a_produced = true;
                return result<http::Response>::ok({200, {}, "A"});
            }
            b_produced = true;
            return result<http::Response>::ok({200, {}, std::string(4096, 'x')});
        },
        options);
    Peer peer(host.address);
    peer.Send("GET /a HTTP/1.1\r\nHost: a\r\n\r\nGET /big HTTP/1.1\r\nHost: a\r\n\r\n");
    CHECK(WaitUntil([&] { return gate_a.entered.load(); }));
    CHECK(WaitUntil([&] { return b_produced.load(); }, 2s));

    /**
     * 前半段：B 的结果已产生、A 仍挂起时超限结果被丢弃，连接放弃后 B 的额度归还，
     * 但 A 的 handler 协程仍在执行，其 inflight 名额保留；线上无响应字节，只有该
     * 连接被放弃，Server 本身不封口。受管任务只剩 accept 与挂起的 A handler。
     */
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 1; }, 2s));
    CHECK(peer.Eof());
    CHECK(!host.server->CloseReason().has_value());
    CHECK(WaitUntil([&] { return host.server->Stats().tasks == 2; }, 2s));

    /**
     * 后半段：释放 A → 等 handler 返回 + 其任务退出（tasks==1）。Publish 在
     * handler 任务体内、任务退出之前执行，因此该握手证明迟到结果实际到达发布点
     * 并被丢弃，而不是只凭固定等待后的 inflight==0。
     */
    gate_a.Release();
    CHECK(WaitUntil([&] { return a_produced.load() && host.server->Stats().tasks == 1; }, 2s));
    CHECK(host.server->Stats().inflight == 0);
    CHECK(peer.Eof());
    CHECK(!host.server->CloseReason().has_value());
    bbt_co_await host.Finish();
    std::cout
        << "server oversized later response rejected before enqueue; late result reached publish and was dropped\n";
}

/**
 * Immediate：封口时 A 仍挂起、B 已完成；两条都明确放弃且 inflight 只结算一次。
 * A 的迟到结果不得复活连接或补写响应。
 */
void PipelineCloseImmediate(EngineHosts& hosts)
{
    Gate gate_a;
    std::atomic<bool> b_done{false};
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest request) {
        if (request.target == "/a") {
            gate_a.Pause();
            return result<http::Response>::ok({200, {}, "A"});
        }
        b_done = true;
        return result<http::Response>::ok({200, {}, "B"});
    });
    Peer peer(host.address);
    peer.Send("GET /a HTTP/1.1\r\nHost: a\r\n\r\nGET /b HTTP/1.1\r\nHost: a\r\n\r\n");
    CHECK(WaitUntil([&] { return gate_a.entered.load(); }));
    CHECK(WaitUntil([&] { return b_done.load(); }, 2s));
    CHECK(host.server->Stats().inflight == 2);
    (void)host.server->Close();

    /**
     * 未写任何回复即明确放弃
     */
    CHECK(peer.Eof());

    /**
     * A 的 handler 协程仍阻塞：放弃只归还已完成的 B 的名额，A 的名额保留到
     * 协程退出。
     */
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 1; }));

    /**
     * 迟到结果：只释放自身
     */
    gate_a.Release();
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 0; }));
    CHECK(peer.Eof());
    bbt_co_await host.Finish();
}

/**
 * 连级解析失败：A 已接纳并挂起，后序请求帧非法；整条连接明确失败，A 不补写，
 * 后续序号不永久等待。
 */
void PipelineParseFailure(EngineHosts& hosts)
{
    Gate gate_a;
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest) {
        gate_a.Pause();
        return result<http::Response>::ok({200, {}, "A"});
    });
    Peer peer(host.address);
    peer.Send("GET /a HTTP/1.1\r\nHost: a\r\n\r\nPOST /bad HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n");
    CHECK(WaitUntil([&] { return gate_a.entered.load(); }));

    /**
     * A 的 handler 协程仍阻塞：解析失败放弃整条连接，但 A 的 inflight 名额
     * 保留到协程退出。
     */
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 1; }));
    CHECK(peer.Eof());
    gate_a.Release();
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 0; }));
    CHECK(peer.Eof());
    bbt_co_await host.Finish();
}

/**
 * 对端断开（RST）：已接纳请求明确放弃并结算；writer 不再写残连接。
 */
void PipelineDisconnect(EngineHosts& hosts)
{
    Gate gate_a;
    ServerFixture host(hosts, [&](IncomingCallContext, http::IncomingRequest) {
        gate_a.Pause();
        return result<http::Response>::ok({200, {}, "A"});
    });
    Peer peer(host.address);
    peer.Send("GET /a HTTP/1.1\r\nHost: a\r\n\r\n");
    CHECK(WaitUntil([&] { return gate_a.entered.load(); }));
    CHECK(host.server->Stats().inflight == 1);
    linger reset{1, 0};
    CHECK(::setsockopt(peer.fd, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset)) == 0);
    ::close(peer.fd);
    peer.fd = -1;

    /**
     * handler 放行后 writer 的写必然失败：请求仍以写失败终态结算，不挂起。
     */
    gate_a.Release();
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 0 && host.server->Stats().sessions == 0; }));
    TestPause(50ms);
    CHECK(host.server->Stats().inflight == 0);
    bbt_co_await host.Finish();
}

int Run(int argc, char** argv)
{
    Watchdog watchdog;
    try {
        CHECK(argc == 2);
        g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
        g_bbt_coroutine_config->m_cfg_stack_size = 128 * 1024;
        g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
        g_scheduler->Start();
        const auto baseline = SocketCount();
        const std::string name = argv[1];
        EngineHosts hosts;
        RunCo([&] {
            if (name == "server_wire") {
                WireCases(hosts);
            } else if (name == "server_stop_authorization") {
                StopAuthorization(hosts);
            } else if (name == "server_reply_drain") {
                ReplyDrain(hosts);
            } else if (name == "server_close_timeout") {
                CloseTimeout(hosts);
            } else if (name == "server_shutdown_drain") {
                ShutdownDrain(hosts);
            } else if (name == "server_shutdown_timeout") {
                ShutdownTimeout(hosts);
            } else if (name == "server_shutdown_interrupted_by_close") {
                ShutdownInterruptedByClose(hosts);
            } else if (name == "server_security") {
                Security(hosts);
            } else if (name == "host_ports") {
                HostPorts(hosts);
            } else if (name == "obs_fold_and_body_boundary") {
                ObsFoldAndBodyBoundary(hosts);
            } else if (name == "server_incoming_deadline") {
                IncomingDeadline(hosts);
            } else if (name == "server_start_capacity") {
                StartAndCapacity(hosts);
            } else if (name == "server_start_without_accept_handoff") {
                StartWithoutAcceptHandoff(hosts);
            } else if (name == "server_logical_capacity") {
                LogicalCapacity(hosts);
            } else if (name == "server_inflight_limit") {
                InflightLimit(hosts);
            } else if (name == "server_pipeline_order") {
                PipelineOrder(hosts);
            } else if (name == "server_pipeline_close_immediate") {
                PipelineCloseImmediate(hosts);
            } else if (name == "server_pipeline_parse_failure") {
                PipelineParseFailure(hosts);
            } else if (name == "server_pipeline_disconnect") {
                PipelineDisconnect(hosts);
            } else {
                CHECK(false);
            }
        });
        for (const auto& host : hosts) {
            host->FinishNative();
        }
        CHECK(WaitUntil([&] { return SocketCount() == baseline; }));
        std::cout << "PASS " << name << " socket_baseline=" << baseline << " restored=1\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL " << error.what() << '\n';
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
