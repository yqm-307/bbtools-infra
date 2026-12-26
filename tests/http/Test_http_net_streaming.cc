#include "TestSupport.hpp"
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/http/detail/ServerTestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>
#include <boost/beast/http.hpp>
#include "../net/ProcessRuntimeTestMain.hpp"

#if defined(BBT_INFRA_HTTP_STREAM_SLOW_READER_RECOVERY)
#include "../net/ObserveSendmsg.hpp"
#include "../net/SocketIdentity.hpp"
#include <algorithm>
#include <cerrno>
#endif

/**
 * server 端 chunked streaming 契约（architecture §7）：
 *   - wire 字节：Transfer-Encoding: chunked + 十六进制块 + 0 终止块；
 *   - ServerReply variant：Response 直回、StreamStart::Buffered、Chunked 三路；
 *   - HEAD/204/304 拒绝 chunked；commit 前 Start 错误走 500，commit 后错误断连；
 *   - peer FIN/RST、slow reader 背压、stream lifetime、逐写 deadline；
 *   - Shutdown/Close 覆盖流终态，宿主验证物理回收；
 *   - Cancel 幂等一次性；released 凭据走既有 server receipt。
 */
using namespace http_net_test;
namespace http = bbt::infra::http;
namespace wire = boost::beast::http;

#if defined(BBT_INFRA_HTTP_STREAM_SLOW_READER_RECOVERY)
namespace {
std::atomic<int> g_observed_send_fd{-1};
std::atomic<bool> g_observed_send_eagain{false};
// clang-format off
}
// clang-format on

extern "C" ssize_t __real_sendmsg(int fd, const msghdr* message, int flags);

extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr* message, int flags)
{
    return bbt_net_test::ObserveSendmsg(
        __real_sendmsg, fd, message, flags, g_observed_send_fd, [](ssize_t, bool blocked) {
            if (blocked)
                g_observed_send_eagain.store(true);
        });
}
#endif

namespace {

struct ServerFixture {
    EngineHost& native;
    const std::shared_ptr<net::Engine>& engine;
    const net::Address& address;
    std::shared_ptr<http::Server> server;

    ServerFixture(
        EngineHosts& hosts,
        http::StreamingServerHandler handler,
        http::ServerOptions options = {},
        http::StreamingOptions streaming = {},
        bool start = true,
        std::int64_t outbound = 1024 * 1024,
        unsigned loops = 1,
        int send_buffer = 4096,
        bool ordinary = false) :
        native(*hosts.emplace_back(std::make_unique<EngineHost>())),
        engine(native.engine),
        address(native.address)
    {
        const auto& acceptor = native.acceptor;
        auto made =
            ordinary ? http::Server::Create(
                           acceptor,
                           [handler = std::move(handler)](IncomingCallContext context, http::IncomingRequest request) {
                               auto reply = handler(std::move(context), std::move(request));
                               if (!reply) {
                                   return result<http::Response>::err(reply.error());
                               }
                               return result<http::Response>::ok(std::get<http::Response>(std::move(reply).value()));
                           },
                           options)
                     : http::Server::CreateStreaming(acceptor, std::move(handler), options, streaming);
        CHECK(made);
        server = std::move(made).value();
        CHECK(engine->Phase() == net::EnginePhase::Idle);
        net::EngineConfig config;
        config.runtime_progress = net::RuntimeProgress::Independent;
        config.options.num_event_loop = loops;
        config.options.max_outbound_bytes = outbound;
        config.options.socket_send_buffer = send_buffer;
        std::error_code error;
        config.listen_addresses = {net::Address::Ip("127.0.0.1", 0, error)};
        CHECK(!error);
        native.Start(std::move(config));
        if (start) {
            CHECK(server->Start());
        }
    }

    bbt_co_async void Finish()
    {
        server->StopAccepting();

        /**
         * 逻辑收尾：Shutdown 在有限期限内等本服务任务结算（Close 之后再调用同样
         * 合法），再显式 Close 封口；物理回收只由 Engine Run 返回 + Stopped 证明。
         */
        CHECK(bbt_co_await server->Shutdown(std::chrono::steady_clock::now() + 3s));
        (void)server->Close();
        auto stats = server->Stats();
        CHECK(stats.tasks == 0 && stats.sessions == 0 && stats.inflight == 0);
        CHECK(engine->Phase() == net::EnginePhase::Running);
        server.reset();
        native.RequestClose();
        CHECK(WaitUntil([&] { return native.Returned(); }));
        std::cout << "server receipt http_tasks=0 sessions=0 inflight=0\n";
    }
};

/**
 * 拉取源骨架：脚本化 chunks（含暂停/错误注入），记录 Start/Next/Cancel 调用证据。
 * Pause 步在传入 WaitOptions 期限上等待内部 release waiter：测试经 Release()
 * 放行；到期返回 TimedOut（等价真实源遵守 deadline）。Cancel() 释放等待者，
 * 保证 Close/Cancel 后源能立即收口而不是挂到期限。
 */
class ListBody : public http::ResponseBody {
public:
    struct Step {
        enum class Kind { Chunk, Eof, Error, Pause } kind;
        std::string data;
        ErrorCode code{ErrorCode::InternalError};
    };

    http::StreamStart start;
    std::vector<Step> steps;
    std::atomic<unsigned> starts{0}, nexts{0}, cancels{0}, pauses{0};
    std::shared_ptr<bbt::co::sync::CoWaiter> release{bbt::co::sync::CoWaiter::Create()};

    static std::shared_ptr<ListBody> Make(http::StreamStart start, std::vector<Step> steps)
    {
        auto body = std::make_shared<ListBody>();
        body->start = std::move(start);
        body->steps = std::move(steps);
        return body;
    }

    void Release() { release->Notify(); }

    bbt_co_async result<http::StreamStart> Start(const bbt::co::WaitOptions&) override
    {
        ++starts;
        return result<http::StreamStart>::ok(start);
    }

    bbt_co_async result<std::optional<std::string>> Next(const bbt::co::WaitOptions& options) override
    {
        const auto index = nexts.fetch_add(1);
        if (index >= steps.size()) {
            return result<std::optional<std::string>>::ok(std::optional<std::string>{});
        }
        const auto& step = steps[index];
        switch (step.kind) {
        case Step::Kind::Chunk:
            return result<std::optional<std::string>>::ok(std::optional<std::string>{step.data});
        case Step::Kind::Eof:
            return result<std::optional<std::string>>::ok(std::optional<std::string>{});
        case Step::Kind::Error:
            return result<std::optional<std::string>>::err(MakeError(step.code, "source error"));
        case Step::Kind::Pause: {
            ++pauses;
            const auto status = release->WaitWithCallback(options, [] { return true; });
            if (status == bbt::co::WaitStatus::TimedOut || status == bbt::co::WaitStatus::Cancelled) {
                return result<std::optional<std::string>>::err(MakeError(ErrorCode::TimedOut, "source wait expired"));
            }
            return result<std::optional<std::string>>::ok(std::optional<std::string>{step.data});
        }
        }
        return result<std::optional<std::string>>::err(MakeError(ErrorCode::InternalError, "unreachable"));
    }

    void Cancel() noexcept override
    {
        ++cancels;
        release->Notify();
    }
};

using Step = ListBody::Step;

Step Chunk(std::string data)
{
    return {Step::Kind::Chunk, std::move(data), {}};
}

Step Eof()
{
    return {Step::Kind::Eof, {}, {}};
}

Step Fail(ErrorCode code)
{
    return {Step::Kind::Error, {}, code};
}

Step Pause(std::string data = {})
{
    return {Step::Kind::Pause, std::move(data), {}};
}

struct Peer {
    int fd{-1};
    std::string pending;

    explicit Peer(const net::Address& address, int recv_buffer = 0)
    {
        fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        CHECK(fd >= 0);
        timeval timeout{5, 0};
        CHECK(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
        CHECK(::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0);
        if (recv_buffer > 0) {
            CHECK(::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &recv_buffer, sizeof(recv_buffer)) == 0);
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

    /**
     * 读原始字节（含小睡等的有限尝试；不做协议解析，chunk wire 逐字节比对）。
     */
    std::string ReadRaw(std::size_t want, std::chrono::milliseconds patience = 3s)
    {
        const auto end = std::chrono::steady_clock::now() + patience;
        while (pending.size() < want) {
            const auto left = end - std::chrono::steady_clock::now();
            if (left <= 0ms) {
                break;
            }
            const auto ms = static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(left).count());
            if (PollPeer(fd, POLLIN, std::chrono::milliseconds{std::max(1, ms)}) != 1) {
                break;
            }
            char bytes[65536];
            CHECK(PollPeer(fd, POLLIN, 5s) == 1);
            const auto n = ::recv(fd, bytes, sizeof(bytes), MSG_DONTWAIT);
            if (n <= 0) {
                break;
            }
            pending.append(bytes, static_cast<std::size_t>(n));
        }
        auto out = pending.substr(0, want);
        pending.erase(0, out.size());
        return out;
    }

    /**
     * 读至 EOF 或超时，返回全部字节（诊断/断言用）。
     */
    std::string Drain(std::chrono::milliseconds patience = 3s)
    {
        const auto end = std::chrono::steady_clock::now() + patience;
        for (;;) {
            const auto left = end - std::chrono::steady_clock::now();
            if (left <= 0ms) {
                break;
            }
            const auto ms = static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(left).count());
            if (PollPeer(fd, POLLIN, std::chrono::milliseconds{std::max(1, ms)}) != 1) {
                break;
            }
            char bytes[65536];
            CHECK(PollPeer(fd, POLLIN, 5s) == 1);
            const auto n = ::recv(fd, bytes, sizeof(bytes), MSG_DONTWAIT);
            if (n <= 0) {
                break;
            }
            pending.append(bytes, static_cast<std::size_t>(n));
        }
        auto out = std::move(pending);
        pending.clear();
        return out;
    }

    http::Response Read(bool head = false, std::optional<std::chrono::steady_clock::time_point> deadline = {})
    {
        wire::response_parser<wire::string_body> parser;
        parser.body_limit(16 * 1024 * 1024);
        parser.eager(true);
        parser.skip(head);
        while (!parser.is_done()) {
            CHECK(!deadline || std::chrono::steady_clock::now() < *deadline);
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
            const auto left =
                deadline ? std::chrono::ceil<std::chrono::milliseconds>(*deadline - std::chrono::steady_clock::now())
                         : 5s;
            CHECK(left > 0ms && PollPeer(fd, POLLIN, left) == 1);
            auto size = ::recv(fd, bytes, sizeof(bytes), MSG_DONTWAIT);
            if (deadline && size < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                continue;
            }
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

    bool Eof()
    {
        char bytes[64];
        CHECK(PollPeer(fd, POLLIN, 5s) == 1);
        const auto n = ::recv(fd, bytes, sizeof(bytes), MSG_DONTWAIT);
        return n == 0 || (n < 0 && errno == ECONNRESET);
    }
};

http::StreamingServerHandler Route(
    std::function<result<http::ServerReply>(IncomingCallContext, http::IncomingRequest)> fn)
{
    return fn;
}

result<http::ServerReply> Buffered(int status, std::string body, http::Headers headers = {})
{
    return result<http::ServerReply>::ok(
        http::ServerReply{http::Response{status, std::move(headers), std::move(body)}});
}

result<http::ServerReply> Stream(std::shared_ptr<http::ResponseBody> body)
{
    return result<http::ServerReply>::ok(http::ServerReply{std::move(body)});
}

/**
 * chunked wire 字节证据：TE 头 + HEX 块边界 + 0 终止块；keep-alive 后连接复用。
 */
void ChunkedWire(EngineHosts& hosts)
{
    std::atomic<unsigned> calls{0};
    auto body = ListBody::Make(
        {http::StreamStart::Mode::Chunked, 200, {{"X-Stream", "yes"}}, "", {}},
        {Chunk("hello-"), Chunk(std::string(300, 'x')), Eof()});
    ServerFixture host(hosts, Route([&](IncomingCallContext, http::IncomingRequest request) {
                           ++calls;
                           if (request.target == "/stream") {
                               return Stream(body);
                           }
                           return Buffered(200, "plain");
                       }));
    Peer peer(host.address);
    peer.Send("GET /stream HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto wire_bytes = peer.Drain(1500ms);
    CHECK(wire_bytes.find("HTTP/1.1 200") == 0);
    CHECK(wire_bytes.find("Transfer-Encoding: chunked") != std::string::npos);
    CHECK(wire_bytes.find("X-Stream: yes") != std::string::npos);
    CHECK(wire_bytes.find("Content-Length") == std::string::npos);
    const auto body_start = wire_bytes.find("\r\n\r\n");
    CHECK(body_start != std::string::npos);
    const std::string chunks = wire_bytes.substr(body_start + 4);
    CHECK(chunks.find("6\r\nhello-\r\n") == 0);
    CHECK(chunks.find("12C\r\n" + std::string(300, 'x') + "\r\n") != std::string::npos);
    CHECK(chunks.size() >= 5 && chunks.compare(chunks.size() - 5, 5, "0\r\n\r\n") == 0);

    /**
     * 流 EOF 后 keep-alive：同连接普通 buffered 请求仍可服务（Drain 已读至暂停，
     * 连接未被服务器关闭时 poll 超时返回，pending 清空）。
     */
    peer.Send("GET /plain HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto plain = peer.Drain(1500ms);
    CHECK(plain.find("HTTP/1.1 200") == 0 && plain.find("plain") != std::string::npos);
    CHECK(body->starts == 1 && body->nexts == 3 && body->cancels == 0);
    CHECK(calls == 2);
    ::shutdown(peer.fd, SHUT_RDWR);
    CHECK(WaitUntil([&] { return host.server->Stats().sessions == 0; }));
    bbt_co_await host.Finish();
}

/**
 * ServerReply variant：Response 与 StreamStart::Buffered 均走普通 buffered 路径。
 */
void VariantBuffered(EngineHosts& hosts)
{

    /**
     * 首块即 buffered，Next 不应被调用
     */
    auto body = ListBody::Make(
        {http::StreamStart::Mode::Buffered, 201, {{"X-Mode", "buffered"}}, "body-from-start", ""},
        {Fail(ErrorCode::InternalError)});
    ServerFixture host(hosts, Route([&](IncomingCallContext, http::IncomingRequest request) {
                           if (request.target == "/buffered") {
                               return Stream(body);
                           }
                           if (request.target == "/direct") {
                               return Buffered(202, "direct-reply");
                           }
                           return Buffered(404, "missing");
                       }));
    {
        Peer peer(host.address);
        peer.Send("GET /buffered HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
        const auto bytes = peer.ReadRaw(512);
        CHECK(bytes.find("HTTP/1.1 201") == 0);
        CHECK(bytes.find("Content-Length: 15") != std::string::npos);
        CHECK(bytes.find("body-from-start") != std::string::npos);
        CHECK(bytes.find("Transfer-Encoding") == std::string::npos);
        CHECK(peer.Eof());
    }
    {
        Peer peer(host.address);
        peer.Send("GET /direct HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
        const auto bytes = peer.ReadRaw(512);
        CHECK(bytes.find("HTTP/1.1 202") == 0 && bytes.find("direct-reply") != std::string::npos);
        CHECK(peer.Eof());
    }
    CHECK(body->starts == 1 && body->nexts == 0);
    bbt_co_await host.Finish();
}

/**
 * HEAD/204/304 拒绝 chunked：Start 已调用但 commit 前协议拒绝、明确断开。
 */
void ChunkedDisallowed(EngineHosts& hosts)
{
    std::atomic<unsigned> calls{0};
    auto make_body = [&](int status) {
        return ListBody::Make({http::StreamStart::Mode::Chunked, status, {}, {}, "x"}, {Eof()});
    };
    ServerFixture host(hosts, Route([&](IncomingCallContext, http::IncomingRequest request) {
                           ++calls;
                           if (request.target == "/204") {
                               return Stream(make_body(204));
                           }
                           if (request.target == "/304") {
                               return Stream(make_body(304));
                           }
                           return Stream(make_body(200));
                       }));
    {
        Peer peer(host.address);
        peer.Send("HEAD /head HTTP/1.1\r\nHost: a\r\n\r\n");

        /**
         * chunked + HEAD：拒绝并关连接
         */
        CHECK(peer.Eof());
    }
    {
        Peer peer(host.address);
        peer.Send("GET /204 HTTP/1.1\r\nHost: a\r\n\r\n");
        CHECK(peer.Eof());
    }
    {
        Peer peer(host.address);
        peer.Send("GET /304 HTTP/1.1\r\nHost: a\r\n\r\n");
        CHECK(peer.Eof());
    }
    CHECK(calls == 3);
    bbt_co_await host.Finish();
}

/**
 * Start 失败的源包装：Start 返回 err，Next 不可达。
 */
class FailStartBody : public http::ResponseBody {
public:
    explicit FailStartBody(std::shared_ptr<ListBody> inner) :
        m_inner(std::move(inner))
    {
    }

    bbt_co_async result<http::StreamStart> Start(const bbt::co::WaitOptions&) override
    {
        ++m_inner->starts;
        return result<http::StreamStart>::err(MakeError(ErrorCode::InternalError, "start failed"));
    }

    bbt_co_async result<std::optional<std::string>> Next(const bbt::co::WaitOptions&) override
    {
        ++m_inner->nexts;
        return result<std::optional<std::string>>::err(MakeError(ErrorCode::InternalError, "must not reach"));
    }

    void Cancel() noexcept override { ++m_inner->cancels; }

private:
    std::shared_ptr<ListBody> m_inner;
};

std::shared_ptr<http::ResponseBody> BodyStartFails(std::shared_ptr<ListBody> inner)
{
    return std::make_shared<FailStartBody>(std::move(inner));
}

/**
 * commit 前后错误分界：Start err → 500；Next err（commit 后）→ 断连无终止块。
 */
void CommitBoundary(EngineHosts& hosts)
{
    ServerFixture host(hosts, Route([&](IncomingCallContext, http::IncomingRequest request) {
                           if (request.target == "/start-fail") {
                               auto body = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, "", {}}, {Eof()});
                               body->start.status_code = 200;
                               return Stream(BodyStartFails(std::move(body)));
                           }
                           if (request.target == "/mid-fail") {
                               return Stream(
                                   ListBody::Make(
                                       {http::StreamStart::Mode::Chunked, 200, {}, {}, "first"},
                                       {Chunk("second"), Fail(ErrorCode::InternalError)}));
                           }
                           return Buffered(200, "ok");
                       }));
    {
        Peer peer(host.address);
        peer.Send("GET /start-fail HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
        const auto bytes = peer.ReadRaw(256);

        /**
         * commit 前错误=正常错误响应
         */
        CHECK(bytes.find("HTTP/1.1 500") == 0);
        CHECK(peer.Eof());
    }
    {
        Peer peer(host.address);
        peer.Send("GET /mid-fail HTTP/1.1\r\nHost: a\r\n\r\n");
        const auto bytes = peer.Drain(1500ms);
        CHECK(bytes.find("HTTP/1.1 200") == 0);
        CHECK(bytes.find("5\r\nfirst\r\n") != std::string::npos);
        CHECK(bytes.find("6\r\nsecond\r\n") != std::string::npos);

        /**
         * 错误后不得伪造终止块
         */
        CHECK(bytes.find("0\r\n\r\n") == std::string::npos);
        CHECK(peer.Eof());
    }
    bbt_co_await host.Finish();
}

/**
 * peer FIN/RST：写路径失败即收口（不重发），连接关闭、源取消一次。
 */
void PeerAbort(EngineHosts& hosts)
{
    auto body = ListBody::Make(
        {http::StreamStart::Mode::Chunked, 200, {}, {}, "first"}, {Chunk("second"), Pause(), Chunk("never")});
    ServerFixture host(hosts, Route([&](IncomingCallContext, http::IncomingRequest) { return Stream(body); }));
    {
        Peer peer(host.address);
        peer.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n");
        const auto bytes = peer.Drain(800ms);

        /**
         * 头已提交
         */
        CHECK(bytes.find("HTTP/1.1 200") == 0);
        CHECK(WaitUntil([&] { return body->pauses.load() >= 1; }));

        /**
         * RST：源挂于 Pause 时断链；放行后写出必失败 → 取消源、关连接。
         */
        linger rst{1, 0};
        CHECK(::setsockopt(peer.fd, SOL_SOCKET, SO_LINGER, &rst, sizeof(rst)) == 0);
        ::close(peer.fd);
        peer.fd = -1;
        body->Release();
        CHECK(WaitUntil([&] { return body->cancels.load() >= 1; }, 5s));
    }
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 0 && host.server->Stats().sessions == 0; }, 5s));
    CHECK(body->cancels == 1);
    bbt_co_await host.Finish();
}

/**
 * slow reader 背压：小发送缓冲 + 大 chunk + 短 stream_write_timeout，写超时后
 *    断连且源取消；Drain 计数覆盖到最终写终态而非 handler 返回。
 *    阶段证据：写超时计时从请求时刻起算，取消断言 ≥ 配置 timeout 才可通过；
 *    与 B3 的 max_chunk_bytes 守卫取消区分（守卫路径 elapsed < 1ms）。
 */
void SlowReaderBackpressure(EngineHosts& hosts)
{
    const std::string big(512 * 1024, 'B');
    auto body = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, "", {}}, {Chunk(big), Chunk(big), Eof()});
    http::ServerOptions options;
    http::StreamingOptions streaming;

    /**
     * ≥ 512KiB 块通过 max_chunk 守卫，进入写超时阶段
     */
    streaming.max_chunk_bytes = 1024 * 1024;
    streaming.stream_write_timeout = 120ms;

    /**
     * 小 outbound/send buffer 放大背压
     */
    ServerFixture host(
        hosts,
        Route([&](IncomingCallContext, http::IncomingRequest) { return Stream(body); }),
        options,
        streaming,
        true,
        8 * 1024,
        1,
        2048);
    Peer peer(host.address);
    int rcvbuf = 2048;
    CHECK(::setsockopt(peer.fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf)) == 0);
    peer.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n");

    /**
     * 不读制造 slow reader；写侧在 stream_write_timeout 内失败 → 取消源、断连。
     */
    const auto started = std::chrono::steady_clock::now();
    CHECK(WaitUntil([&] { return body->cancels.load() >= 1; }, 6s));
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);

    /**
     * 阶段证据：必须实际等待 write timeout（≥120ms）；max_chunk 守卫路径 <1ms。
     */
    CHECK(elapsed >= streaming.stream_write_timeout);
    std::cout << "stage_evidence write_timeout_elapsed_ms=" << elapsed.count()
              << " configured_timeout_ms=" << streaming.stream_write_timeout.count() << "\n";
    CHECK(WaitUntil([&] { return peer.Eof(); }, 5s));
    bbt_co_await host.Finish();
}

#if defined(BBT_INFRA_HTTP_STREAM_SLOW_READER_RECOVERY)
class ObserveSendBackpressure {
public:
    explicit ObserveSendBackpressure(int fd)
    {
        g_observed_send_eagain.store(false);
        g_observed_send_fd.store(fd);
    }

    ~ObserveSendBackpressure() { g_observed_send_fd.store(-1); }
};

/**
 * 与写超时反例互补：真实 TCP 背压下仍占 inflight；撤压后完整结束流，
 * 同一会话能继续服务，而非把暂时的不可写当作取消或提前结算。
 */
void SlowReaderRecovery(EngineHosts& hosts)
{
    using Clock = std::chrono::steady_clock;
    constexpr unsigned chunk_count = 3;
    constexpr std::size_t chunk_bytes = 32 * 1024;
    std::string expected;
    std::vector<Step> steps;
    for (unsigned i = 0; i < chunk_count; ++i) {
        const auto chunk = std::string(chunk_bytes, static_cast<char>('A' + i));
        expected += chunk;
        steps.push_back(Chunk(chunk));
    }
    steps.push_back(Eof());
    auto body = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, {}, {}}, std::move(steps));
    std::atomic<unsigned> calls{0};
    http::StreamingOptions streaming;
    streaming.max_chunk_bytes = chunk_bytes;
    streaming.stream_write_timeout = 5s;
    ServerFixture host(
        hosts,
        Route([&](IncomingCallContext, http::IncomingRequest request) {
            ++calls;
            if (request.target == "/stream") {
                return Stream(body);
            }
            return request.target == "/replay" ? Buffered(200, "recovered") : Buffered(404, "unexpected");
        }),
        {},
        streaming,
        true,
        1024 * 1024,
        1,
        2048);
    Peer peer(host.address, 2048);
    int accepted_fd = -1;
    CHECK(WaitUntil([&] { return (accepted_fd = Access::FirstConnectionFd(*host.engine)) >= 0; }, 2s));
    const bbt_net_test::SocketIdentity accepted(accepted_fd), native_peer(peer.fd);
    CHECK(accepted.IsOpen() && native_peer.IsOpen());
    {
        ObserveSendBackpressure observe(accepted_fd);
        peer.Send("GET /stream HTTP/1.1\r\nHost: a\r\n\r\n");
        CHECK(WaitUntil([] { return g_observed_send_eagain.load(); }, 2s));
        const auto stats = host.server->Stats();
        CHECK(stats.inflight == 1 && stats.sessions == 1);
        const auto pulls = body->nexts.load();
        CHECK(body->starts == 1 && pulls > 0 && pulls <= chunk_count && body->cancels == 0);
    }

    const auto streamed = peer.Read(false, Clock::now() + 4s);
    CHECK(streamed.status_code == 200 && streamed.body == expected && peer.pending.empty());
    CHECK(std::any_of(streamed.headers.begin(), streamed.headers.end(), [](const auto& field) {
        return field.first == "Transfer-Encoding" && field.second == "chunked";
    }));
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 0; }, 1s));

    const auto replay_deadline = Clock::now() + 2s;
    peer.Send("GET /replay HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto replay = peer.Read(false, replay_deadline);
    CHECK(replay.status_code == 200 && replay.body == "recovered" && peer.pending.empty());
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 0; }, 1s));
    CHECK(calls == 2 && accepted.IsOpen());

    bbt_co_await host.Finish();
    CHECK(accepted.IsClosed() && native_peer.IsOpen());
    CHECK(body->starts == 1 && body->nexts == chunk_count + 1 && body->cancels == 0);
    std::cout << "stage_evidence sendmsg_eagain=1 pre_read_inflight=1 stream_bytes=" << streamed.body.size()
              << " same_socket_replay=1 cancels=0 accepted_reclaimed_while_peer_open=1\n";
}
#endif

/**
 * 生命周期收口：Shutdown(超时)→Close(取消源)→Shutdown(逻辑结算)→宿主回收。
 */
void LifecycleDrain(EngineHosts& hosts)
{
    auto body = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, {}, "head"}, {Pause("tail"), Eof()});
    ServerFixture host(hosts, Route([&](IncomingCallContext, http::IncomingRequest) { return Stream(body); }));
    Peer peer(host.address);
    peer.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n");
    CHECK(peer.ReadRaw(128).find("200") != std::string::npos);
    CHECK(WaitUntil([&] { return body->pauses.load() >= 1; }));
    CHECK(host.server->Stats().inflight == 1);
    host.server->StopAccepting();
    ExpectCode(bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 30ms), ErrorCode::TimedOut);

    /**
     * commit 后：取消源 + 关连接
     */
    CHECK(host.server->Close());
    CHECK(WaitUntil([&] { return body->cancels.load() >= 1; }));
    CHECK(peer.Eof());
    body->Release();
    CHECK(bbt_co_await host.server->Shutdown(std::chrono::steady_clock::now() + 3s));
    CHECK(host.server->Stats().tasks == 0 && host.server->Stats().sessions == 0);
    CHECK(body->cancels == 1);
    bbt_co_await host.Finish();
}

/**
 * 流总期限：max_stream_lifetime 到期 → Next 内等待按传入 deadline 到期失败，
 *    提交后错误路径取消源并关连接。
 */
void StreamLifetime(EngineHosts& hosts)
{
    auto body = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, {}, "x"}, {Chunk("y"), Pause(), Eof()});
    http::StreamingOptions streaming;
    streaming.max_stream_lifetime = 150ms;
    ServerFixture host(
        hosts, Route([&](IncomingCallContext, http::IncomingRequest) { return Stream(body); }), {}, streaming);
    Peer peer(host.address);
    peer.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto bytes = peer.ReadRaw(256);
    CHECK(bytes.find("200") != std::string::npos);

    /**
     * Pause 挂起的 Next 持 stream_deadline；到期 → 源 err → 取消 + 断连。
     */
    CHECK(WaitUntil([&] { return peer.Eof(); }, 5s));
    CHECK(WaitUntil([&] { return body->cancels.load() >= 1; }, 2s));
    CHECK(WaitUntil([&] { return host.server->Stats().sessions == 0; }, 5s));
    bbt_co_await host.Finish();
}

/**
 * Start 遵守传入期限：超 incoming 总期限返回 err；此时总期限已尽、回复写
 *    不再可行，按「超限明确断开」收口（500 路径已由 commit_boundary/start-fail 覆盖）。
 */
void StartDeadline(EngineHosts& hosts)
{
    http::ServerOptions options;
    options.limits.incoming_timeout = 100ms;

    class SlowStartBody : public http::ResponseBody {
    public:
        std::shared_ptr<bbt::co::sync::CoWaiter> release{bbt::co::sync::CoWaiter::Create()};
        std::atomic<unsigned> cancels{0};

        bbt_co_async result<http::StreamStart> Start(const bbt::co::WaitOptions& options) override
        {
            const auto status = release->WaitWithCallback(options, [] { return true; });
            if (status == bbt::co::WaitStatus::TimedOut) {
                return result<http::StreamStart>::err(MakeError(ErrorCode::TimedOut, "start expired"));
            }
            return result<http::StreamStart>::ok(
                http::StreamStart{http::StreamStart::Mode::Chunked, 200, {}, {}, "late"});
        }

        bbt_co_async result<std::optional<std::string>> Next(const bbt::co::WaitOptions&) override
        {
            return result<std::optional<std::string>>::ok(std::optional<std::string>{});
        }

        void Cancel() noexcept override
        {
            ++cancels;
            release->Notify();
        }
    };

    auto body = std::make_shared<SlowStartBody>();
    ServerFixture host(hosts, Route([&](IncomingCallContext, http::IncomingRequest) { return Stream(body); }), options);
    Peer peer(host.address);
    peer.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n");

    /**
     * 期限尽：放弃连接不写 500
     */
    CHECK(WaitUntil([&] { return peer.Eof(); }, 5s));
    CHECK(WaitUntil([&] { return host.server->Stats().sessions == 0; }, 5s));
    bbt_co_await host.Finish();
}

/**
 * EOF 终止块与普通数据块共用同一个绝对期限。
 *
 * Next 等到期限届满才返回 EOF，服务端不得续期补发终止块；
 * 对照用例在期限内返回 EOF，恰好写一次终止块且连接仍可复用。
 */
void EofDeadline(EngineHosts& hosts)
{

    /**
     * 迟 EOF 源：第一块正常发出后，Next 在传入期限上等待；
     * 期限届满（TimedOut）作为「截止时间已过」的确定性证据，然后返回 EOF。
     */
    class LateEofBody : public http::ResponseBody {
    public:
        http::StreamStart start;
        std::atomic<unsigned> starts{0}, nexts{0}, cancels{0};

        static std::shared_ptr<LateEofBody> Make()
        {
            auto body = std::make_shared<LateEofBody>();
            body->start = {http::StreamStart::Mode::Chunked, 200, {}, "", "first"};
            return body;
        }

        bbt_co_async result<http::StreamStart> Start(const bbt::co::WaitOptions&) override
        {
            ++starts;
            return result<http::StreamStart>::ok(start);
        }

        bbt_co_async result<std::optional<std::string>> Next(const bbt::co::WaitOptions& options) override
        {
            const auto index = nexts.fetch_add(1);
            if (index == 0) {
                return result<std::optional<std::string>>::ok(std::optional<std::string>{std::string("second")});
            }

            /* 等待传入期限届满再返回 EOF，不用固定 sleep 猜测时序。 */
            auto waiter = bbt::co::sync::CoWaiter::Create();
            const auto status = waiter->WaitWithCallback(options, [] { return true; });
            if (status != bbt::co::WaitStatus::TimedOut) {

                /**
                 * 未到期就被唤醒/取消：仍返回 EOF（例如关闭路径），
                 * 本用例只依赖到期路径的区分。
                 */
                return result<std::optional<std::string>>::ok(std::optional<std::string>{});
            }
            return result<std::optional<std::string>>::ok(std::optional<std::string>{});
        }

        void Cancel() noexcept override { ++cancels; }
    };

    auto body = LateEofBody::Make();
    http::StreamingOptions streaming;
    streaming.max_stream_lifetime = 250ms;
    streaming.stream_write_timeout = 3s;
    ServerFixture host(
        hosts,
        Route([&](IncomingCallContext, http::IncomingRequest request) {
            if (request.target == "/late-eof") {
                return Stream(body);
            }
            return Buffered(200, "plain");
        }),
        {},
        streaming);

    /**
     * 首块已提交（响应头与 first/second 块已发出的证据先于 EOF 迟到）。
     */
    Peer peer(host.address);
    peer.Send("GET /late-eof HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto early = peer.ReadRaw(200, 2s);
    CHECK(early.find("HTTP/1.1 200") == 0);
    CHECK(early.find("Transfer-Encoding: chunked") != std::string::npos);
    CHECK(early.find("first") != std::string::npos);

    /* 超过绝对期限才收到 EOF，服务端必须断开且不能补写终止块。 */
    const auto rest = peer.Drain(4s);
    CHECK(rest.find("0\r\n\r\n") == std::string::npos);
    CHECK(peer.Eof());
    CHECK(WaitUntil([&] { return host.server->Stats().sessions == 0; }, 5s));
    bbt_co_await host.Finish();

    /* 对照：期限内的 EOF 恰好写一次终止块，且连接仍可复用。 */
    auto normal = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, "", "first"}, {Chunk("second"), Eof()});
    ServerFixture control(
        hosts,
        Route([&](IncomingCallContext, http::IncomingRequest request) {
            if (request.target == "/normal-eof") {
                return Stream(normal);
            }
            return Buffered(200, "plain");
        }),
        {},
        streaming);
    Peer peer2(control.address);
    peer2.Send("GET /normal-eof HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto wire_bytes = peer2.Drain(1500ms);
    const auto body_start = wire_bytes.find("\r\n\r\n");
    CHECK(body_start != std::string::npos);
    const std::string chunks = wire_bytes.substr(body_start + 4);
    CHECK(chunks.size() >= 5 && chunks.compare(chunks.size() - 5, 5, "0\r\n\r\n") == 0);
    CHECK(chunks.find("second") != std::string::npos);

    /**
     * 期限未过期时终止块之后连接仍活：同连接普通请求继续被服务。
     */
    peer2.Send("GET /plain HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto plain = peer2.ReadRaw(200, 2s);
    CHECK(plain.find("HTTP/1.1 200") == 0 && plain.find("plain") != std::string::npos);
    ::shutdown(peer2.fd, SHUT_RDWR);
    CHECK(WaitUntil([&] { return control.server->Stats().sessions == 0; }));
    bbt_co_await control.Finish();
}

/**
 * Close-during-handler：handler 内 Close 后返回 ResponseBody；source 注册时
 *     closing 已置位，ServeStream 检测后取消一次、不 Start、连接关闭。
 */
void CloseDuringHandler(EngineHosts& hosts)
{

    /**
     * handler 暂停屏障：测试线程在 handler 执行期间调用 Close
     */
    Gate gate;
    auto body = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, "", "x"}, {Eof()});
    ServerFixture host(hosts, Route([&](IncomingCallContext, http::IncomingRequest) {
                           // clang-format off

        /**
         * 阻塞 handler 执行直到 Close 发生
         */
                           // clang-format on
                           gate.Pause();
                           return Stream(body);
                       }));
    Peer peer(host.address);
    peer.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n");
    CHECK(WaitUntil([&] { return gate.entered.load(); }));

    /**
     * handler 执行期间 Close；此时 session->source 尚未注册
     */
    CHECK(host.server->Close());

    /**
     * 放行 handler 返回 StreamStart
     */
    gate.Release();
    CHECK(WaitUntil([&] { return body->cancels.load() >= 1; }, 5s));
    CHECK(WaitUntil([&] { return peer.Eof(); }, 5s));
    CHECK(WaitUntil([&] { return host.server->Stats().sessions == 0; }, 5s));

    /**
     * 恰好一次
     */
    CHECK(body->cancels == 1);

    /**
     * closing 窗口：source 不应被 Start
     */
    CHECK(body->starts == 0);
    CHECK(body->nexts == 0);
    bbt_co_await host.Finish();
}

/**
 * 同表输入实际经过两种工厂与两种编码，非法头必须在任何字节提交前被拒绝；
 * X-Pad 行按 5 + 503 + 4 = 512 贴住 header 上限。
 */
void ResponseHeaderParity(EngineHosts& hosts)
{
    struct Case {
        http::Headers headers;
        bool accepted;
    };

    std::vector<Case> cases{
        {{}, true},
        {{{"X-Token!#$%&'*+-.^_`|~", "a\tb"},
          {"X-Empty", ""},
          {"X-Repeat", "first"},
          {"X-Repeat", "second"},
          {"X-Obs", std::string(1, static_cast<char>(0x80))}},
         true},
        {{{"X-Pad", std::string(503, 'x')}}, true},
        {{{"X-Pad", std::string(504, 'x')}}, false},
        {{{"X-A", std::string(249, 'x')}, {"X-B", std::string(249, 'y')}}, true},
        {{{"X-A", std::string(249, 'x')}, {"X-B", std::string(250, 'y')}}, false},
        {{{"", "value"}}, false},
        {{{"Bad Name", "value"}}, false},
        {{{"Bad:Name", "value"}}, false},
        {{{"Bad\r\nName", "value"}}, false},
        {{{std::string("Bad\0Name", 8), "value"}}, false},
        {{{std::string(1, static_cast<char>(0x80)), "value"}}, false}};
    for (const std::string name :
         {"Content-Length",
          "cOnTeNt-LeNgTh",
          "Transfer-Encoding",
          "tRaNsFeR-eNcOdInG",
          "Connection",
          "cOnNeCtIoN",
          "Upgrade",
          "uPgRaDe",
          "Trailer",
          "tRaIlEr"}) {
        cases.push_back({{{name, "x"}}, false});
    }
    for (const unsigned char c : {0, 1, 8, 10, 13, 31, 127}) {
        cases.push_back({{{"X-Value", std::string("a") + static_cast<char>(c) + "b"}}, false});
    }
    http::ServerOptions options;
    options.limits.max_header_bytes = 512;
    options.max_target_bytes = 64;

    /**
     * 普通工厂、流式工厂直接 Response、Start Buffered、Start Chunked。
     */
    for (int path = 0; path != 4; ++path) {
        std::atomic<unsigned> calls{0};
        std::vector<std::shared_ptr<ListBody>> bodies(cases.size());
        ServerFixture host(
            hosts,
            Route([&](IncomingCallContext, http::IncomingRequest request) {
                ++calls;
                const auto index = static_cast<std::size_t>(std::stoul(request.target.substr(1)));
                CHECK(index < cases.size());
                if (path < 2) {
                    return Buffered(200, "ok", cases[index].headers);
                }
                auto body = ListBody::Make(
                    {path == 2 ? http::StreamStart::Mode::Buffered : http::StreamStart::Mode::Chunked,
                     200,
                     cases[index].headers,
                     "ok",
                     "ok"},
                    {Eof()});
                bodies[index] = body;
                return Stream(body);
            }),
            options,
            {},
            true,
            1024 * 1024,
            1,
            4096,
            path == 0);
        for (std::size_t index = 0; index != cases.size(); ++index) {
            Peer peer(host.address);
            peer.Send("GET /" + std::to_string(index) + " HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
            const auto bytes = peer.Drain();
            CHECK(peer.Eof());
            if (!cases[index].accepted) {
                CHECK(bytes.empty());
            } else {
                CHECK(bytes.find("HTTP/1.1 200") == 0);
                for (const auto& field : cases[index].headers) {
                    CHECK(bytes.find(field.first + ": " + field.second + "\r\n") != std::string::npos);
                }
                const auto boundary = bytes.find("\r\n\r\n");
                CHECK(boundary != std::string::npos);
                CHECK(bytes.substr(boundary + 4) == (path == 3 ? "2\r\nok\r\n0\r\n\r\n" : "ok"));
                CHECK((bytes.find("Transfer-Encoding: chunked\r\n") != std::string::npos) == (path == 3));
                CHECK((bytes.find("Content-Length: 2\r\n") != std::string::npos) == (path != 3));
            }
        }
        CHECK(calls == cases.size());

        /**
         * Drain/WaitStopped 同时为源调用计数提供完成边界。
         */
        bbt_co_await host.Finish();
        if (path >= 2) {
            for (std::size_t index = 0; index != cases.size(); ++index) {
                CHECK(bodies[index]);
                CHECK(bodies[index]->starts == 1);
                CHECK(bodies[index]->nexts == (cases[index].accepted && path == 3 ? 1u : 0u));
                CHECK(bodies[index]->cancels == (cases[index].accepted ? 0u : 1u));
            }
        }
        std::cout << "header parity path=" << path << " cases=" << cases.size() << '\n';
    }
}

/**
 * 流式前序 + buffered 后序：stream 未结束时后序已完成也不得抢写；流终止块
 * 先于后序响应上线，inflight 只在各自写终态结算。
 */
void PipelineStreamOrder(EngineHosts& hosts)
{
    auto body =
        ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, "", {}}, {Chunk("one-"), Pause("two-"), Eof()});
    std::atomic<bool> b_done{false};
    ServerFixture host(hosts, Route([&](IncomingCallContext, http::IncomingRequest request) {
                           if (request.target == "/stream") {
                               return Stream(body);
                           }
                           b_done = true;
                           return Buffered(200, "B");
                       }));
    Peer peer(host.address);
    peer.Send("GET /stream HTTP/1.1\r\nHost: a\r\n\r\nGET /b HTTP/1.1\r\nHost: a\r\n\r\n");
    const auto first = peer.Drain(400ms);
    CHECK(first.find("HTTP/1.1 200") == 0);
    CHECK(first.find("one-") != std::string::npos);

    /**
     * 后序响应尚未上线
     */
    CHECK(first.find('B') == std::string::npos);
    CHECK(b_done.load());
    CHECK(body->pauses == 1);
    CHECK(host.server->Stats().inflight == 2);
    body->Release();
    const auto rest = peer.Drain(1500ms);
    const auto b_at = rest.find('B');
    CHECK(rest.find("two-") != std::string::npos);
    CHECK(b_at != std::string::npos);

    /**
     * 流终止块先于后序响应
     */
    CHECK(rest.find("0\r\n\r\n") < b_at);
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 0; }));
    ::shutdown(peer.fd, SHUT_RDWR);
    bbt_co_await host.Finish();
}

void StreamLifetimeAfterCommit(EngineHosts& hosts)
{
    using Clock = std::chrono::steady_clock;
    auto good = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, {}, "first"}, {Pause("second"), Eof()});
    auto expires = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, {}, "first"}, {Pause("late"), Eof()});
    auto incoming_deadline = std::make_shared<std::atomic<bbt::co::Deadline>>();
    http::ServerOptions options;
    options.limits.incoming_timeout = 300ms;
    options.limits.max_inflight = 1;
    http::StreamingOptions streaming;
    streaming.max_stream_lifetime = 1200ms;
    ServerFixture host(
        hosts,
        Route([good, expires, incoming_deadline](IncomingCallContext ctx, http::IncomingRequest request) {
            incoming_deadline->store(ctx.deadline);
            return Stream(request.target == "/finish" ? good : expires);
        }),
        options,
        streaming);

    Peer finishing(host.address);
    finishing.Send("GET /finish HTTP/1.1\r\nHost: a\r\n\r\n");
    CHECK(WaitUntil([&] { return good->pauses.load() == 1; }));
    CHECK(WaitUntil([&] { return Clock::now() >= incoming_deadline->load() + 50ms; }));
    CHECK(host.server->Stats().streaming_active == 1 && good->cancels == 0);
    good->Release();
    const auto complete = finishing.Read();
    CHECK(finishing.Eof());
    CHECK(host.server->Stats().streaming_completed_total == 1);

    Peer expiring(host.address);
    const auto sent_at = Clock::now();
    expiring.Send("GET /expire HTTP/1.1\r\nHost: a\r\n\r\n");
    CHECK(WaitUntil([&] { return expires->pauses.load() == 1; }));
    CHECK(WaitUntil([&] { return Clock::now() >= incoming_deadline->load() + 50ms; }));
    CHECK(host.server->Stats().streaming_active == 1 && expires->cancels == 0);
    const auto truncated = expiring.Drain(3s);
    CHECK(expiring.Eof());
    CHECK(WaitUntil([&] { return expires->cancels.load() == 1; }));
    const auto elapsed = Clock::now() - sent_at;
    CHECK(elapsed >= streaming.max_stream_lifetime && elapsed < streaming.max_stream_lifetime + 1s);
    bbt_co_await host.Finish();

    CHECK(complete.status_code == 200);
    CHECK(complete.body == "firstsecond");
    CHECK(truncated.find("HTTP/1.1 200") == 0u);
    CHECK(truncated.find("5\r\nfirst\r\n") != std::string::npos);
    CHECK(truncated.find("0\r\n\r\n") == std::string::npos);
}

bbt_co_async void StreamWithPartialNextRequest(EngineHosts& hosts)
{
    enum class End { Timeout, Shutdown, Close };
    const std::string partial = "GET /partial HTTP/1.1\r\nHost: a\r\n";
    http::ServerOptions options;
    options.limits.incoming_timeout = 300ms;
    options.limits.max_inflight = 2;

    for (const auto end : {End::Timeout, End::Shutdown, End::Close}) {
        auto body = ListBody::Make({http::StreamStart::Mode::Chunked, 200, {}, {}, "first"}, {Pause("second"), Eof()});
        ServerFixture host(
            hosts, Route([body](IncomingCallContext, http::IncomingRequest) { return Stream(body); }), options);
        auto waits = std::make_shared<std::atomic<unsigned>>(0);
        Access::ArmHook(*host.engine, net::HookPoint::BeforeDataWaiter, [waits] { ++*waits; });

        Peer peer(host.address);
        CHECK(WaitUntil([&] { return waits->load() >= 1; }));
        peer.Send("GET /stream HTTP/1.1\r\nHost: a\r\n\r\n");
        CHECK(WaitUntil([&] { return body->pauses.load() == 1 && waits->load() >= 2; }));

        /* 流头已提交；用读等待次数确认后续半包已被消费。 */
        const auto before_partial = waits->load();
        peer.Send(partial);
        CHECK(WaitUntil([&] { return waits->load() > before_partial; }));

        std::future<result<void>> shutdown;
        if (end == End::Shutdown) {
            shutdown = SubmitCo([server = host.server] { return bbt_co_await server->Shutdown(Until(3s).deadline); });
        }
        if (end == End::Close) {
            CHECK(host.server->Close());
            CHECK(body->cancels == 1);
        } else {

            /**
             * reader 须先退出：超时后只剩 accept 与 writer，Shutdown 后只剩 writer。
             */
            CHECK(WaitUntil(
                [&] { return body->cancels != 0 || host.server->Stats().tasks == (end == End::Timeout ? 2u : 1u); }));
            CHECK(host.server->Stats().streaming_active == 1 && body->cancels == 0);
            body->Release();
        }

        const auto response = peer.Drain();
        CHECK(peer.Eof());
        CHECK(response.find("HTTP/1.1 200") == 0u);
        const auto header_end = response.find("\r\n\r\n");
        CHECK(header_end != std::string::npos);
        CHECK(
            response.substr(header_end + 4)
            == (end == End::Close ? "5\r\nfirst\r\n" : "5\r\nfirst\r\n6\r\nsecond\r\n0\r\n\r\n"));
        if (shutdown.valid()) {
            CHECK(Get(shutdown));
        }
        if (end == End::Timeout) {
            const auto before_connect = waits->load();
            Peer slow(host.address);
            CHECK(WaitUntil([&] { return waits->load() > before_connect; }));
            const auto before_first = waits->load();
            slow.Send(partial);
            CHECK(WaitUntil([&] { return waits->load() > before_first; }));
            CHECK(slow.Drain().empty());
            CHECK(slow.Eof());
        }
        CHECK(host.server->Stats().requests == 1);
        CHECK(host.server->Stats().streaming_completed_total == (end == End::Close ? 0u : 1u));
        bbt_co_await host.Finish();
        CHECK(body->cancels == (end == End::Close ? 1u : 0u));
    }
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
            if (name == "stream_wire") {
                ChunkedWire(hosts);
            } else if (name == "response_header_parity") {
                ResponseHeaderParity(hosts);
            } else if (name == "stream_variant_buffered") {
                VariantBuffered(hosts);
            } else if (name == "stream_disallowed") {
                ChunkedDisallowed(hosts);
            } else if (name == "stream_commit_boundary") {
                CommitBoundary(hosts);
            } else if (name == "stream_peer_abort") {
                PeerAbort(hosts);
            } else if (name == "stream_slow_reader") {
                SlowReaderBackpressure(hosts);
#if defined(BBT_INFRA_HTTP_STREAM_SLOW_READER_RECOVERY)
            } else if (name == "stream_slow_reader_recovery") {
                SlowReaderRecovery(hosts);
#endif
            } else if (name == "stream_lifecycle") {
                LifecycleDrain(hosts);
            } else if (name == "stream_lifetime") {
                StreamLifetime(hosts);
            } else if (name == "stream_lifetime_after_commit") {
                StreamLifetimeAfterCommit(hosts);
            } else if (name == "stream_partial_next_request") {
                bbt_co_await StreamWithPartialNextRequest(hosts);
            } else if (name == "stream_start_deadline") {
                StartDeadline(hosts);
            } else if (name == "stream_eof_deadline") {
                EofDeadline(hosts);
            } else if (name == "stream_close_in_handler") {
                CloseDuringHandler(hosts);
            } else if (name == "stream_pipeline_order") {
                PipelineStreamOrder(hosts);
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
