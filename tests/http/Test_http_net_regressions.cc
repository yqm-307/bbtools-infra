/**
 * 审查发现的协议、输入、期限及物理预算回归；只操作真实动态端口对端。
 */
#include "TestSupport.hpp"
#include "../net/LoopbackSocketProbe.hpp"
#include "../net/ProcessRuntimeTestMain.hpp"
#include <bbt/coroutine/detail/Coroutine.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/http/detail/Http11.hpp>
#include <bbt/infra/net/TlsSource.hpp>
#include <limits>

using namespace http_net_test;
namespace http = bbt::infra::http;

namespace {

class ForwardingSource final : public net::ISource {
public:
    explicit ForwardingSource(std::shared_ptr<net::ISource> source) :
        m_source(std::move(source))
    {
    }

    net::ConnectionResult Connect(const net::Address& address, const bbt::co::WaitOptions& options) override
    {
        ++plain_connect_calls;
        return m_source->Connect(address, options);
    }

    bool IsRunning() const noexcept override { return m_source->IsRunning(); }

    bool IsStopped() const noexcept override { return m_source->IsStopped(); }

    net::RoleDomain GetDomain() const noexcept override { return m_source->GetDomain(); }

    std::atomic<unsigned> plain_connect_calls{0};

private:
    std::shared_ptr<net::ISource> m_source;
};

enum class SourcePath { Direct, Forwarded };

struct ClientHost {
    HttpPeer peer;
    std::optional<HttpPeer> other;
    bbt_net_test::SocketIdentity original;
    Host host;
};

struct Fixture {
    Host& host;
    HttpPeer& peer;
    std::shared_ptr<http::Client> client;

    explicit Fixture(
        ClientHost& native,
        http::ClientOptions options = {},
        unsigned maximum = 1,
        SourcePath path = SourcePath::Direct) :
        host(native.host),
        peer(native.peer)
    {
        options.base_url = peer.base_url();
        options.limits.max_connections = maximum;
        options.limits.max_keepalive_connections = 1;
        options.limits.keepalive_expiry = std::nullopt;
        if (path == SourcePath::Forwarded) {
            host.source = std::make_shared<ForwardingSource>(host.source);
        }
        auto made = http::Client::Create(host.source, options);
        CHECK(made);
        client = made.value();
    }

    auto GetPath(const std::string& path = "/test")
    {
        return host.Call([&] { return bbt_co_await client->Get(path, {}, Until()); });
    }

    void Close() { CHECK(client->Close()); }
};

/**
 * 能力显式声明，使用例到达来源的真实拒绝，而不是被拨号前的能力检查提前挡下。
 */
class RefusingSource final : public bbt::infra::net::ISource {
public:
    bbt::infra::net::ConnectionResult Connect(const bbt::infra::net::Address&, const bbt::co::WaitOptions&) override
    {
        ++connect_calls;
        return {std::make_error_code(std::errc::connection_refused), nullptr};
    }

    bool IsRunning() const noexcept override { return true; }

    bool IsStopped() const noexcept override { return false; }

    bbt::infra::net::RoleDomain GetDomain() const noexcept override { return {}; }

    std::atomic<unsigned> connect_calls{0};
};

class CountingSource final : public bbt::infra::net::ISource {
public:
    explicit CountingSource(std::shared_ptr<net::ISource> source) :
        m_source(std::move(source))
    {
    }

    net::ConnectionResult Connect(const net::Address& address, const bbt::co::WaitOptions& options) override
    {
        ++connect_calls;
        return m_source->Connect(address, options);
    }

    bool IsRunning() const noexcept override { return m_source->IsRunning(); }

    bool IsStopped() const noexcept override { return m_source->IsStopped(); }

    net::RoleDomain GetDomain() const noexcept override { return m_source->GetDomain(); }

    std::atomic<unsigned> connect_calls{0};

private:
    std::shared_ptr<net::ISource> m_source;
};

void SourceNeedsOnlyConnect(Host& host, bool tls)
{
    auto counted = std::make_shared<CountingSource>(host.source);
    std::shared_ptr<net::ISource> source = counted;
    if (tls) {
        net::TlsClientOptions tls_options;
        tls_options.server_name = "localhost";
        source = std::make_shared<net::TlsSource>(source, std::move(tls_options));
    }
    http::ClientOptions options;
    options.base_url = "http://127.0.0.1:1";
    options.limits.max_connections = 1;
    auto made = http::Client::Create(source, options);
    CHECK(made);
    auto client = std::move(made).value();
    auto result = host.Call([&] { return bbt_co_await client->Get("/connect", {}, Until()); });
    CHECK(!result);
    CHECK(result.error().backend_code == std::make_error_code(std::errc::connection_refused).value());
    CHECK(counted->connect_calls.load() == 1);
    CHECK(client->Stats().budget == 0 && client->Stats().dialing == 0);
    CHECK(client->Close());

    auto capable = std::make_shared<ForwardingSource>(host.source);
    auto control_made = http::Client::Create(capable, options);
    CHECK(control_made);
    auto control = std::move(control_made).value();
    auto control_result = host.Call([&] { return bbt_co_await control->Get("/control", {}, Until()); });
    CHECK(!control_result);
    CHECK(control_result.error().backend_code == result.error().backend_code);
    CHECK(capable->plain_connect_calls.load() == 1);
    CHECK(control->Stats().budget == 0 && control->Stats().dialing == 0);
    CHECK(control->Close());
}

/**
 * TLS 代理：下层已接纳真实拨号，但握手在明文对端上失败。
 * 握手失败即释放逻辑名额；原始 fd 在宿主收口时回收。
 */
void TlsProxyHandshakeFailureReleasesBudget(Host& host, HttpPeer& peer)
{
    auto forward = std::make_shared<ForwardingSource>(host.source);
    net::TlsClientOptions tls_options;
    tls_options.server_name = "localhost";
    tls_options.handshake_timeout = 500ms;
    auto tls = std::make_shared<net::TlsSource>(forward, tls_options);
    http::ClientOptions options;
    options.base_url = peer.base_url();
    options.limits.max_connections = 1;
    auto made = http::Client::Create(tls, options);
    CHECK(made);
    auto client = std::move(made).value();

    http::RequestOptions request;
    request.SetConnectTimeout(3000ms);
    auto result = host.Call([&] { return bbt_co_await client->Get("/tls", request, Until()); });
    CHECK(!result);
    CHECK(forward->plain_connect_calls.load() == 1);
    CHECK(peer.accept_total() == 1);
    CHECK(WaitUntil([&] { return client->Stats().budget == 0; }));

    CHECK(client->Stats().dialing == 0 && client->Stats().retiring == 0);
    CHECK(host.engine->Phase() == net::EnginePhase::Running);
    CHECK(client->Close());
}

void FailedDialReleasesBudget(Host& host)
{
    auto source = std::make_shared<RefusingSource>();
    http::ClientOptions options;
    options.base_url = "http://127.0.0.1:1";
    options.limits.max_connections = 1;
    options.limits.max_keepalive_connections = 1;
    options.limits.max_queue = 1;
    auto made = http::Client::Create(source, options);
    CHECK(made);
    auto client = std::move(made).value();

    auto first = host.Call([&] { return bbt_co_await client->Get("/first", {}, Until()); });
    CHECK(!first);
    CHECK(first.error().backend_code == std::make_error_code(std::errc::connection_refused).value());
    CHECK(source->connect_calls.load() == 1);
    CHECK(client->Stats().budget == 0);
    CHECK(client->Stats().dialing == 0 && client->Stats().retiring == 0);

    auto second = host.Call([&] { return bbt_co_await client->Get("/second", {}, Until()); });
    CHECK(!second);
    CHECK(client->Stats().budget == 0);
    CHECK(client->Stats().dialing == 0 && client->Stats().retiring == 0);

    CHECK(client->Close());
}

void Protocol(ClientHost& native, const std::string& mode)
{
    Fixture f(native);
    if (mode == "fragment_header" || mode == "fragment_body") {
        std::promise<void> release;
        auto ready = release.get_future().share();
        auto first_sent = std::make_shared<std::atomic<bool>>(false);
        f.peer.PushConnectionHook([first_sent, ready, header = mode == "fragment_header"](int fd) {
            CHECK(HttpPeer::ReadRequestForHook(fd));
            CHECK(
                HttpPeer::SendForHook(
                    fd, header ? "HTTP/1.1 200 O" : "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nAB"));
            first_sent->store(true);
            ready.wait();
            CHECK(HttpPeer::SendForHook(fd, header ? "K\r\nContent-Length: 4\r\n\r\nABCD" : "CD"));
        });
        auto call = f.host.Submit([client = f.client] { return bbt_co_await client->Get("/fragment", {}, Until()); });
        CHECK(WaitUntil([&] { return first_sent->load(); }));

        /**
         * 已收完整请求且首片已发；扣住后片时请求应仍待完成，而不是 need_more 错误。
         */
        CHECK(!Ready(call, 30ms));
        release.set_value();
        auto response = Get(call);
        CHECK(response);
        CHECK(response.value().status_code == 200 && response.value().body == "ABCD");
    } else if (mode == "chunked") {
        f.peer.set_canned([](const HttpPeer::Recorded&) {
            std::string bytes = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
            for (unsigned i = 0; i != 64; ++i) {
                bytes += "1\r\nx\r\n";
            }
            return bytes + "0\r\nX-Trailer: yes\r\n\r\n";
        });
        for (unsigned i = 0; i != 2; ++i) {
            auto response = f.GetPath();
            CHECK(response && response.value().body == std::string(64, 'x'));
        }
        CHECK(f.peer.accept_total() == 1);
    } else if (mode == "head_interim") {
        f.peer.set_canned([](const HttpPeer::Recorded& request) {
            if (request.method == "HEAD") {
                return std::string("HTTP/1.1 200 OK\r\nContent-Length: 123\r\n\r\n");
            }
            return "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\n\r\n"
                   + HttpPeer::HttpResponse(200, "OK", request.target);
        });
        auto head = f.host.Call([&] { return bbt_co_await f.client->Request("HEAD", "/head", {}, Until()); });
        CHECK(head && head.value().status_code == 200 && head.value().body.empty());
        for (const auto& target : {"/one", "/two"}) {
            auto response = f.GetPath(target);
            CHECK(response && response.value().status_code == 200 && response.value().body == target);
        }
        CHECK(f.peer.accept_total() == 1 && f.peer.requests_total() == 3);
    } else if (mode == "eof_truncated") {
        f.peer.PushConnectionHook([](int fd) {
            CHECK(HttpPeer::ReadRequestForHook(fd));
            CHECK(HttpPeer::SendForHook(fd, "HTTP/1.0 200 OK\r\nConnection: close\r\n\r\nEOF-BODY"));
        });
        auto eof = f.GetPath();
        CHECK(eof && eof.value().body == "EOF-BODY");
        f.peer.PushConnectionHook([](int fd) {
            CHECK(HttpPeer::ReadRequestForHook(fd));
            CHECK(HttpPeer::SendForHook(fd, "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nshort"));
        });
        auto partial = f.GetPath();
        ExpectCode(partial, ErrorCode::OutcomeUnknown);
        CHECK(partial.error().request_phase == RequestPhase::RequestCommitted);
        auto again = f.GetPath();
        CHECK(again && again.value().body == "peer-default");
        CHECK(f.peer.accept_total() == 3);
    } else if (mode == "body_limit") {
        http::ClientOptions options;
        options.base_url = f.peer.base_url();
        options.max_body_bytes = 3;
        auto small = http::Client::Create(f.host.source, options);
        CHECK(small);
        auto rejected = f.host.Call([&] { return bbt_co_await small.value()->Get("/large", {}, Until()); });
        ExpectCode(rejected, ErrorCode::ProtocolError);
        f.peer.set_canned([](const HttpPeer::Recorded&) { return HttpPeer::HttpResponse(200, "OK", "ok"); });
        auto good = f.host.Call([&] { return bbt_co_await small.value()->Get("/small", {}, Until()); });
        CHECK(good && good.value().body == "ok");
        (void)small.value()->Close();
    } else {
        CHECK(false);
    }
    f.Close();
}

void InputBoundary(ClientHost& native)
{
    http::ClientOptions defaults;
    CHECK(
        defaults.connect_timeout == 5s && defaults.read_timeout == 5s && defaults.write_timeout == 5s
        && defaults.pool_timeout == 5s);
    defaults.SetConnectTimeout(2s).SetReadTimeout(3s).SetWriteTimeout(4s).SetPoolTimeout(6s);
    Fixture f(native, defaults, 1, SourcePath::Forwarded);
    auto source = std::static_pointer_cast<ForwardingSource>(f.host.source);

    /**
     * 只覆盖读档不得重置其他 Client 档；禁用与继承必须可分别表达。
     */
    http::RequestOptions override;
    override.SetReadTimeout(30s);
    auto inherited = f.client->BuildRequest("GET", "/timeout", override);
    CHECK(inherited);
    CHECK(
        inherited.value().options.connect_timeout == 2s && inherited.value().options.read_timeout == 30s
        && inherited.value().options.write_timeout == 4s && inherited.value().options.pool_timeout == 6s);
    override.DisableReadTimeout();
    auto disabled = f.client->BuildRequest("GET", "/timeout", override);
    CHECK(disabled && disabled.value().options.read_timeout == std::chrono::milliseconds::max());
    CHECK(
        disabled.value().options.connect_timeout == 2s && disabled.value().options.write_timeout == 4s
        && disabled.value().options.pool_timeout == 6s);
    override.read_timeout.reset();
    auto restored = f.client->BuildRequest("GET", "/timeout", override);
    CHECK(restored && restored.value().options.read_timeout == 3s);

    override.SetTimeout(7s).SetConnectTimeout(8s).SetWriteTimeout(9s).SetPoolTimeout(10s);
    auto configured = f.client->BuildRequest("GET", "/timeout", override);
    CHECK(
        configured && configured.value().options.connect_timeout == 8s && configured.value().options.read_timeout == 7s
        && configured.value().options.write_timeout == 9s && configured.value().options.pool_timeout == 10s);
    override.DisableConnectTimeout().DisableWriteTimeout().DisablePoolTimeout();
    configured = f.client->BuildRequest("GET", "/timeout", override);
    CHECK(
        configured && configured.value().options.connect_timeout == std::chrono::milliseconds::max()
        && configured.value().options.read_timeout == 7s
        && configured.value().options.write_timeout == std::chrono::milliseconds::max()
        && configured.value().options.pool_timeout == std::chrono::milliseconds::max());
    override.DisableTimeout();
    configured = f.client->BuildRequest("GET", "/timeout", override);
    CHECK(configured && configured.value().options.read_timeout == std::chrono::milliseconds::max());

    auto all_disabled = defaults;
    all_disabled.DisableConnectTimeout().DisableReadTimeout().DisableWriteTimeout().DisablePoolTimeout();
    CHECK(
        all_disabled.connect_timeout == std::chrono::milliseconds::max()
        && all_disabled.read_timeout == std::chrono::milliseconds::max()
        && all_disabled.write_timeout == std::chrono::milliseconds::max()
        && all_disabled.pool_timeout == std::chrono::milliseconds::max());
    all_disabled.SetTimeout(1s).DisableTimeout();
    auto unlimited = http::Client::Create(f.host.source, all_disabled);
    CHECK(unlimited);
    auto unlimited_request = unlimited.value()->BuildRequest("GET", f.peer.base_url(), {});
    CHECK(unlimited_request && unlimited_request.value().options.read_timeout == std::chrono::milliseconds::max());
    CHECK(unlimited.value()->Close());

    for (const auto invalid : {0ms, -1ms}) {
        auto bad = defaults;
        bad.SetReadTimeout(invalid);
        auto created = http::Client::Create(f.host.source, bad);
        ExpectCode(created, ErrorCode::InvalidArgument);
        override.SetReadTimeout(invalid);
        ExpectCode(f.client->BuildRequest("GET", "/invalid", override), ErrorCode::InvalidArgument);
        auto tampered = inherited.value();
        tampered.options.read_timeout = invalid;
        ExpectCode(
            f.host.Call([&] { return bbt_co_await f.client->Send(tampered, Until()); }), ErrorCode::InvalidArgument);
    }

    /**
     * 禁用和超大时长不得溢出，也不得突破总期限；固定 now 避免墙钟误差。
     */
    const auto now = std::chrono::steady_clock::now();
    const auto total = now + 10s;
    http::RequestOptions timing;
    timing.pool_timeout = 2s;
    CHECK(http::detail::ResolveDeadlines(timing, defaults, total, now).pool == now + 2s);
    timing.pool_timeout = std::chrono::milliseconds::max();
    CHECK(http::detail::ResolveDeadlines(timing, defaults, total, now).pool == total);
    CHECK(http::detail::StageDeadline(std::chrono::milliseconds::max(), total) == total);
    CHECK(
        http::detail::StageDeadline(std::chrono::milliseconds::max(), bbt::co::Deadline::max())
        == bbt::co::Deadline::max());
    http::ClientOptions bad_defaults;
    bad_defaults.headers = {{"X-Test", "safe\r\nInjected: yes"}};
    CHECK(!http::Client::Create(f.host.source, bad_defaults));
    CHECK(!f.client->BuildRequest("BAD METHOD", "/", {}));
    CHECK(!f.client->BuildRequest("GET", "http://127.0.0.1:80garbage/", {}));
    ExpectCode(f.client->BuildRequest("GET", "http://[127.0.0.1]/", {}), ErrorCode::InvalidArgument);
    CHECK(f.client->BuildRequest("GET", "http://[::1]/", {}));
    CHECK(!f.client->BuildRequest("GET", "/with space", {}));
    CHECK(!f.client->BuildRequest("GET", "https://127.0.0.1/", {}));
    const std::vector<http::Headers> invalid{
        {{"X-Test", "safe\r\nInjected: yes"}},
        {{"Bad Name", "value"}},
        {{"X-Nul", std::string("a\0b", 3)}},
        {{"X-Huge", std::string(70000, 'x')}},
        {{"Content-Length", "100"}},
        {{"Transfer-Encoding", "chunked"}}};
    for (const auto& headers : invalid) {
        http::RequestOptions options;
        options.headers = headers;
        ExpectCode(f.client->BuildRequest("GET", "/invalid", options), ErrorCode::InvalidArgument);
        const http::ClientRequest manual{"GET", f.peer.base_url() + "/valid", std::move(options), {}};
        ExpectCode(
            f.host.Call([&] { return bbt_co_await f.client->Send(manual, Until()); }), ErrorCode::InvalidArgument);
    }
    const http::ClientRequest invalid_url{"GET", f.peer.base_url() + "/bad%Q0", {}, {}};
    ExpectCode(
        f.host.Call([&] { return bbt_co_await f.client->Send(invalid_url, Until()); }), ErrorCode::InvalidArgument);
    const auto valid = f.client->BuildRequest("GET", "/valid", {});
    CHECK(valid);
    for (const auto* target : {"/bad%Q0", "/ok?q=%2", "/bad\r\nsuffix", "/ok?q=bad|value"}) {
        const auto url = f.peer.base_url() + target;
        ExpectCode(f.client->BuildRequest("GET", url, {}), ErrorCode::InvalidArgument);
        auto changed = valid.value();
        changed.url = url;
        ExpectCode(
            f.host.Call([&] { return bbt_co_await f.client->Send(changed, Until()); }), ErrorCode::InvalidArgument);
    }

    auto bad_type =
        f.host.Call([&] { return bbt_co_await f.client->Post("/bad", {"body", "x\r\nInjected: yes"}, {}, Until()); });
    ExpectCode(bad_type, ErrorCode::InvalidArgument);
    CHECK(f.client->Stats().budget == 0);
    CHECK(source->plain_connect_calls.load() == 0);
    CHECK(f.peer.accept_total() == 0 && f.peer.requests_total() == 0);

    http::RequestOptions query;
    query.params.emplace_back("param", "/%2F");
    auto escaped = f.client->BuildRequest("GET", "/first-valid%2F?q=%2F", query);
    CHECK(escaped);
    CHECK(f.host.Call([&] { return bbt_co_await f.client->Send(escaped.value(), Until()); }));
    CHECK(f.GetPath());
    CHECK(f.client->Stats().active == 0 && f.client->Stats().idle == 1);
    CHECK(f.peer.accept_total() == 1 && f.peer.requests_total() == 2);
    const auto requests = f.peer.requests();
    CHECK(requests.size() == 2);
    CHECK(requests[0].target == "/first-valid%2F?q=%2F&param=%2F%252F");
    f.Close();
}

void Quotas(ClientHost& native)
{
    Fixture f(native);
    http::ClientOptions options;
    options.base_url = f.peer.base_url();
    options.max_request_body_bytes = 3;
    auto bounded = http::Client::Create(f.host.source, options);
    CHECK(bounded);

    /* 恰好达到上限时仍须送出完整请求；随后用同一连接池验证超限拒绝。 */
    auto prepared_n = bounded.value()->BuildRequest("POST", "/quota-exact", {});
    CHECK(prepared_n);
    prepared_n.value().body = "123";
    auto accepted_n = f.host.Call([&] { return bbt_co_await bounded.value()->Send(prepared_n.value(), Until()); });
    CHECK(accepted_n);
    CHECK(accepted_n.value().status_code == 200);
    {
        const auto recorded = f.peer.requests();
        CHECK(recorded.size() == 1);
        CHECK(recorded.back().method == "POST" && recorded.back().target == "/quota-exact");
        CHECK(recorded.back().body == "123");
    }
    const auto accepts_after_n = f.peer.accept_total();
    const auto requests_after_n = f.peer.requests_total();

    /* N 字节请求已归还连接，池中应只有一条待复用的 keep-alive 连接。 */
    const auto pool_after_n = bounded.value()->Stats();
    CHECK(pool_after_n.active == 0 && pool_after_n.idle == 1 && pool_after_n.budget == 1);

    auto prepared = bounded.value()->BuildRequest("POST", "/quota", {});
    CHECK(prepared);
    prepared.value().body = "1234";
    auto rejected = f.host.Call([&] { return bbt_co_await bounded.value()->Send(prepared.value(), Until()); });
    ExpectCode(rejected, ErrorCode::InvalidArgument);

    /**
     * 拒绝发生在连接借用之前：连接池没有为此建立新连接（accept_total 不增），
     * 既有 keep-alive 连接上也没有多出一个请求字节（requests_total 不增），
     * 池内既有连接的占用状态与在册名额（budget）都不因拒绝改变。
     */
    CHECK(f.peer.accept_total() == accepts_after_n);
    CHECK(f.peer.requests_total() == requests_after_n);
    const auto pool_after_reject = bounded.value()->Stats();
    CHECK(
        pool_after_reject.active == pool_after_n.active && pool_after_reject.idle == pool_after_n.idle
        && pool_after_reject.budget == pool_after_n.budget);

    /* 拒绝不能污染连接池；随后合法请求仍须复用原连接。 */
    auto after = f.host.Call([&] { return bbt_co_await bounded.value()->Send(prepared_n.value(), Until()); });
    CHECK(after && after.value().status_code == 200);
    CHECK(f.peer.accept_total() == accepts_after_n);
    CHECK(f.peer.requests_total() == requests_after_n + 1);

    options.max_request_body_bytes.reset();
    options.max_header_bytes = 64;
    auto header_bounded = http::Client::Create(f.host.source, options);
    CHECK(header_bounded);
    f.peer.set_canned([](const HttpPeer::Recorded&) {
        return std::string("HTTP/1.1 200 OK\r\nX-Large: ") + std::string(80, 'x') + "\r\nContent-Length: 2\r\n\r\nok";
    });
    auto header_rejected =
        f.host.Call([&] { return bbt_co_await header_bounded.value()->Get("/header-quota", {}, Until()); });
    ExpectCode(header_rejected, ErrorCode::ProtocolError);
    f.peer.set_canned([](const HttpPeer::Recorded&) { return HttpPeer::HttpResponse(200, "OK", "ok"); });
    auto healthy =
        f.host.Call([&] { return bbt_co_await header_bounded.value()->Get("/after-header-quota", {}, Until()); });
    CHECK(healthy && healthy.value().body == "ok");
    CHECK(header_bounded.value()->Stats().active == 0);

    http::ClientOptions invalid;
    invalid.max_request_body_bytes = 0;
    CHECK(!http::Client::Create(f.host.source, invalid));
    invalid.max_request_body_bytes.reset();
    invalid.max_header_bytes = 0;
    CHECK(!http::Client::Create(f.host.source, invalid));
    invalid.max_header_bytes = std::numeric_limits<std::uint64_t>::max();
    CHECK(!http::Client::Create(f.host.source, invalid));
    (void)bounded.value()->Close();
    (void)header_bounded.value()->Close();
    f.Close();
}

void PreexpiredCancelled(ClientHost& native)
{
    Fixture f(native);
    const http::ClientRequest forbidden{"POST", f.peer.base_url() + "/must-not-send", {}, "side-effect"};
    auto reject = [&](bool cancel) {
        return f.host.Call([&] {
            if (cancel) {
                g_bbt_tls_coroutine_co->RequestCancel();
            }
            const auto call = cancel ? Until() : CallOptions{std::chrono::steady_clock::now() - 1s};
            return bbt_co_await f.client->Send(forbidden, call);
        });
    };
    ExpectCode(reject(false), ErrorCode::TimedOut);
    ExpectCode(reject(true), ErrorCode::Cancelled);
    CHECK(f.peer.accept_total() == 0 && f.client->Stats().budget == 0);
    CHECK(Access::ConnectTableSize(*f.host.engine) == 0);
    CHECK(f.GetPath("/warm"));
    ExpectCode(reject(false), ErrorCode::TimedOut);
    ExpectCode(reject(true), ErrorCode::Cancelled);
    CHECK(f.GetPath("/after-rejections"));
    CHECK(f.peer.accept_total() == 1 && f.peer.requests_total() == 2);
    for (const auto& request : f.peer.requests()) {
        CHECK(request.method == "GET");
    }
    f.Close();
}

void PhaseTimeouts(ClientHost& native)
{
    Fixture f(native);
    std::promise<void> release;
    auto ready = release.get_future().share();
    auto first_seen = std::make_shared<std::atomic<bool>>(false);
    f.peer.PushConnectionHook([first_seen, ready](int fd) {
        CHECK(HttpPeer::ReadRequestForHook(fd));
        first_seen->store(true);
        ready.wait();
        CHECK(HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "first")));
        CHECK(HttpPeer::ReadRequestForHook(fd));
        CHECK(HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "queued")));
    });
    auto first = f.host.Submit([client = f.client] { return bbt_co_await client->Get("/first", {}, Until()); });
    CHECK(WaitUntil([&] { return first_seen->load(); }));
    http::RequestOptions options;
    options.SetTimeout(60ms).SetPoolTimeout(1s);
    auto queued =
        f.host.Submit([client = f.client, options] { return bbt_co_await client->Get("/queued", options, Until()); });
    CHECK(WaitUntil([&] { return f.client->Stats().waiting == 1; }));

    /**
     * 排队阶段已成立；刻意持池超过后续阶段档，后续 write/read 仍各有 60ms。
     */
    CHECK(!Ready(queued, 160ms));
    release.set_value();
    CHECK(Get(first));
    auto response = Get(queued);
    CHECK(response && response.value().body == "queued");
    CHECK(f.peer.accept_total() == 1);
    f.Close();
}

void PerReadAndTotal(ClientHost& native)
{
    Fixture f(native);
    auto request_seen = std::make_shared<std::atomic<bool>>(false);
    f.peer.PushConnectionHook([request_seen](int fd) {
        CHECK(HttpPeer::ReadRequestForHook(fd));
        request_seen->store(true);
        CHECK(HttpPeer::SendForHook(fd, "HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\n"));

        /**
         * 这里的间隔是被测输入（慢分片），不是用 sleep 冒充进入请求阶段。
         */
        for (unsigned i = 0; i != 6; ++i) {
            std::this_thread::sleep_for(60ms);
            CHECK(HttpPeer::SendForHook(fd, "x"));
        }
    });
    http::RequestOptions options;
    options.SetReadTimeout(200ms);
    auto reading = f.host.Submit(
        [client = f.client, options] { return bbt_co_await client->Get("/slow-chunks", options, Until()); });
    CHECK(WaitUntil([&] { return request_seen->load(); }));
    auto response = Get(reading);
    CHECK(response && response.value().body == "xxxxxx");

    /**
     * 总期限在真正提交后到期，必须保留 RequestCommitted/OutcomeUnknown，不能重试。
     */
    std::promise<void> release;
    auto ready = release.get_future().share();
    auto committed = std::make_shared<std::atomic<bool>>(false);
    f.peer.PushConnectionHook([committed, ready](int fd) {
        CHECK(HttpPeer::ReadRequestForHook(fd));
        committed->store(true);
        ready.wait();
    });
    options.DisableTimeout();
    auto total = f.host.Submit([client = f.client, options] {
        return bbt_co_await client->Post("/total", {"effect", ""}, options, Until(150ms));
    });
    CHECK(WaitUntil([&] { return committed->load(); }));
    auto expired = Get(total);
    ExpectCode(expired, ErrorCode::OutcomeUnknown);
    CHECK(expired.error().request_phase == RequestPhase::RequestCommitted);
    release.set_value();
    f.Close();
}

void CrossOrigin(ClientHost& native)
{
    Fixture f(native);
    auto& other = *native.other;
    CHECK(f.GetPath("/a"));
    auto b = f.GetPath(other.base_url() + "/b");
    CHECK(b && b.value().body == "peer-default");
    CHECK(f.GetPath("/a-again"));
    CHECK(f.peer.accept_total() == 2 && other.accept_total() == 1);
    CHECK(f.client->Stats().budget <= 1);
    f.Close();
}

void HandoffConcurrency(ClientHost& native)
{
    Fixture f(native);
    std::promise<void> release;
    auto ready = release.get_future().share();
    auto first_seen = std::make_shared<std::atomic<bool>>(false);
    f.peer.PushConnectionHook([first_seen, ready](int fd) {
        CHECK(HttpPeer::ReadRequestForHook(fd));
        first_seen->store(true);
        ready.wait();
        CHECK(HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "ok")));
        for (unsigned i = 0; i != 8; ++i) {
            CHECK(HttpPeer::ReadRequestForHook(fd));
            CHECK(HttpPeer::SendForHook(fd, HttpPeer::HttpResponse(200, "OK", "ok")));
        }
    });
    auto first = f.host.Submit([client = f.client] { return bbt_co_await client->Get("/first", {}, Until()); });
    CHECK(WaitUntil([&] { return first_seen->load(); }));
    std::vector<std::future<result<http::Response>>> waiting;
    for (unsigned i = 0; i != 8; ++i) {
        waiting.push_back(
            f.host.Submit([client = f.client] { return bbt_co_await client->Get("/handoff", {}, Until()); }));
    }
    CHECK(WaitUntil([&] { return f.client->Stats().waiting == waiting.size(); }));
    release.set_value();
    CHECK(Get(first));
    for (auto& future : waiting) {
        auto value = Get(future);
        CHECK(value && value.value().body == "ok");
    }
    CHECK(f.peer.accept_total() == 1);
    CHECK(f.client->Stats().active == 0 && f.client->Stats().waiting == 0);
    f.Close();
}

/**
 * 放弃连接（对端 RST）不得提前归还 inflight 额度：仍在执行的 handler 协程
 * 继续持有名额，新连接的新请求停在接纳门前，直到该 handler 真正退出。
 */
void AbandonHoldsInflight(EngineHosts& engines)
{
    Gate gate;
    Gate second_gate;
    http::ServerOptions options;

    /**
     * 2 个名额：A 的 handler 占住 1 个，reader 仍能继续 Read 并对 RST 作出反应。
     */
    options.limits.max_inflight = 2;

    struct ServerHost {
        EngineHost& host;
        const net::Address& address;
        std::shared_ptr<http::Server> server;

        ServerHost(EngineHosts& engines, http::ServerHandler handler, http::ServerOptions options) :
            host(*engines.emplace_back(std::make_unique<EngineHost>())),
            address(host.address)
        {
            auto made = http::Server::Create(host.acceptor, std::move(handler), options);
            CHECK(made);
            server = std::move(made).value();
            net::EngineConfig config;
            config.runtime_progress = net::RuntimeProgress::Independent;
            config.options.num_event_loop = 1;
            std::error_code error;
            config.listen_addresses = {net::Address::Ip("127.0.0.1", 0, error)};
            CHECK(!error);
            host.Start(std::move(config));
            CHECK(server->Start());
        }

        void Finish()
        {

            /**
             * 逻辑收尾：Shutdown 在有限期限内等本服务任务结算（Close 之后同样可用），
             * 再显式 Close 封口；物理回收只由 Engine Run 返回 + Stopped 证明。
             */
            CHECK(bbt_co_await server->Shutdown(std::chrono::steady_clock::now() + 3s));
            (void)server->Close();
            const auto stats = server->Stats();
            CHECK(stats.tasks == 0 && stats.sessions == 0 && stats.inflight == 0);
            server.reset();
            host.RequestClose();
        }
    };

    struct RawPeer {
        int fd{-1};

        explicit RawPeer(const net::Address& address)
        {
            fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
            CHECK(fd >= 0);
            sockaddr_in target{};
            target.sin_family = AF_INET;
            target.sin_port = htons(address.Port());
            target.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&target), sizeof(target)) == 0);
        }

        ~RawPeer()
        {
            if (fd >= 0) {
                ::close(fd);
            }
        }

        void Send(const std::string& bytes) { CHECK(HttpPeer::SendForHook(fd, bytes)); }

        bool Quiet(std::chrono::milliseconds patience) { return PollPeer(fd, POLLIN, patience) == 0; }

        std::string ReadUntil(const std::string& needle, std::chrono::milliseconds timeout)
        {
            std::string out;
            const auto end = std::chrono::steady_clock::now() + timeout;
            while (out.find(needle) == std::string::npos && std::chrono::steady_clock::now() < end) {
                if (PollPeer(fd, POLLIN, 50ms) <= 0) {
                    continue;
                }
                char bytes[4096];
                const auto size = ::recv(fd, bytes, sizeof(bytes), 0);
                if (size <= 0) {
                    break;
                }
                out.append(bytes, static_cast<std::size_t>(size));
            }
            return out;
        }

        void Reset()
        {
            linger reset{1, 0};
            CHECK(::setsockopt(fd, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset)) == 0);
            ::close(fd);
            fd = -1;
        }
    };

    ServerHost host(
        engines,
        [&](IncomingCallContext, http::IncomingRequest request) {
            if (request.target == "/first") {
                gate.Pause();
            } else if (request.target == "/b1") {
                second_gate.Pause();
            }
            return result<http::Response>::ok({200, {}, request.target});
        },
        options);
    RawPeer first(host.address);

    /**
     * 完整请求 + 半包请求：RST 时 reader 仍持有已开始的半包，走明确放弃路径，
     * 而不是把连接间 EOF 当干净断连交给 writer 排空。
     */
    first.Send("GET /first HTTP/1.1\r\nHost: a\r\n\r\nGET /half HTTP/1.1\r\nHost: a\r\n");
    CHECK(WaitUntil([&] { return gate.entered.load(); }));
    CHECK(host.server->Stats().inflight == 1);

    /**
     * RST 放弃连接；reader/writer 退出（tasks 只剩 accept + 阻塞的 handler），
     * 但 handler 协程仍存活，inflight 不得提前回零。
     */
    first.Reset();
    CHECK(WaitUntil([&] { return host.server->Stats().tasks == 2; }, 2s));
    CHECK(host.server->Stats().inflight == 1);

    /**
     * 新连接的 pipeline 只能消耗剩余 1 个名额：B1 占住它并阻塞，B2 停在
     * 接纳门前，直到放弃连接上的 handler 真正退出才可能被授权。
     */
    RawPeer second(host.address);
    second.Send("GET /b1 HTTP/1.1\r\nHost: a\r\n\r\nGET /b2 HTTP/1.1\r\nHost: a\r\n\r\n");
    CHECK(WaitUntil([&] { return host.server->Stats().accepted == 2; }, 2s));
    CHECK(WaitUntil([&] { return host.server->Stats().requests == 2; }, 2s));
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 2; }, 2s));
    TestPause(200ms);

    /**
     * B2 未被授权（旧行为会立刻变 3）
     */
    CHECK(host.server->Stats().requests == 2);

    /**
     * B1 仍阻塞
     */
    CHECK(second.ReadUntil("/b1", 100ms).find("/b1") == std::string::npos);

    gate.Release();
    second_gate.Release();

    /**
     * B1 先按序上线，B2 在 A 的 handler 退出后获授权；累积读到 /b2 即两者都已出现。
     */
    const auto replies = second.ReadUntil("/b2", 3s);
    CHECK(replies.find("/b1") != std::string::npos);
    CHECK(replies.find("/b2") != std::string::npos);
    CHECK(WaitUntil([&] { return host.server->Stats().inflight == 0; }, 2s));
    host.Finish();
    std::cout << "abandoned connection keeps inflight credit until handler exits\n";
}

void LogicalBudget(ClientHost& native, unsigned maximum, SourcePath path)
{
    auto& original = native.original;
    Fixture f(native, {}, maximum, path);
    const auto port = f.peer.port();
    Access::SetConnectDeliveryDelay(*f.host.engine, 2s);
    http::RequestOptions options;
    options.SetConnectTimeout(150ms).SetPoolTimeout(150ms);
    for (unsigned i = 0; i != maximum; ++i) {

        /**
         * Establish the TCP connection before the caller can leave its wait path.
         */
        net::CoTestAccess::SetDialBarrier(*f.host.engine, [&peer = f.peer, &original, i, port, path] {
            CHECK(WaitUntil([&] { return peer.accept_total() == i + 1; }, 1s));
            if (path == SourcePath::Forwarded) {
                CHECK(WaitUntil(
                    [&] { return bbt_net_test::CaptureEstablishedLoopbackClientSocket(port, original); }, 1s));
            }
        });
        const auto dialing = f.host.Call([&] { return bbt_co_await f.client->Get("/late", options, Until()); });
        net::CoTestAccess::SetDialBarrier(*f.host.engine, {});
        ExpectCode(dialing, ErrorCode::TimedOut);
        CHECK(f.client->Stats().budget == 0);
    }

    /**
     * The failed dial has returned its logical slot; the retry need not wait for physical reclaim.
     */
    f.peer.set_canned([](const HttpPeer::Recorded& request) {
        if (request.target == "/retry") {
            return HttpPeer::HttpResponse(200, "OK", "retry", {{"Connection", "close"}});
        }
        return HttpPeer::HttpResponse(200, "OK", "peer-default");
    });
    Access::SetConnectDeliveryDelay(*f.host.engine, 0ms);
    options.SetConnectTimeout(2s).SetPoolTimeout(500ms);
    const auto retry = f.host.Call([&] { return bbt_co_await f.client->Get("/retry", options, Until()); });
    CHECK(retry);

    CHECK(WaitUntil([&] { return Access::PendingConnectCount(*f.host.engine) == 0 && f.client->Stats().budget == 0; }));
    const auto accepted = f.peer.accept_total();
    const auto requests = f.peer.requests_total();
    CHECK(f.GetPath("/recovered"));
    CHECK(f.peer.accept_total() == accepted + 1);
    CHECK(f.GetPath("/reused"));
    CHECK(f.peer.accept_total() == accepted + 1 && f.peer.requests_total() == requests + 2);
    CHECK(f.host.engine->Phase() == net::EnginePhase::Running);
    f.Close();
}

void PhysicalCloseAfterUndeliveredDial(ClientHost& native)
{
    auto original = std::make_shared<bbt_net_test::SocketIdentity>();
    Fixture f(native, {}, 1, SourcePath::Forwarded);
    const auto port = f.peer.port();
    Access::SetConnectDeliveryDelay(*f.host.engine, 2s);
    net::CoTestAccess::SetDialBarrier(*f.host.engine, [original, port] {
        CHECK(WaitUntil([&] { return bbt_net_test::CaptureEstablishedLoopbackClientSocket(port, *original); }, 1s));
    });
    http::RequestOptions options;
    options.SetConnectTimeout(150ms);
    const auto dialing = f.host.Call([&] { return bbt_co_await f.client->Get("/late", options, Until()); });
    net::CoTestAccess::SetDialBarrier(*f.host.engine, {});
    ExpectCode(dialing, ErrorCode::TimedOut);

    /**
     * Close 只做非阻塞封口：不宣称物理回收。未交付拨号由拨号方在交回时退役，
     * 原始 socket 的物理关闭与 Engine 收口必须单独观察。
     */
    CHECK(f.client->Close());
    CHECK(f.client->IsClosed());

    /**
     * 未交付拨号迟到交付时按封口退役并关闭；Engine 在本代仍 Running，收口由
     * 宿主 host.Finish 证明（Run 返回 + Stopped + 连接表清空）。
     */
    CHECK(WaitUntil([&] { return original->IsClosed(); }));
    CHECK(f.client->Stats().budget == 0);
    CHECK(f.host.engine->Phase() == net::EnginePhase::Running);
    f.Close();
}

void PhysicalCancel(ClientHost& native)
{
    Fixture f(native);
    Access::SetConnectDeliveryDelay(*f.host.engine, 400ms);

    /**
     * 已提交且真实对端已 accept，才在同一协程置取消；不是入口预取消。
     */
    net::CoTestAccess::SetDialBarrier(*f.host.engine, [&peer = f.peer] {
        CHECK(WaitUntil([&] { return peer.accept_total() == 1; }));
        g_bbt_tls_coroutine_co->RequestCancel();
    });
    auto cancelled = f.host.Call([&] { return bbt_co_await f.client->Get("/cancel-dial", {}, Until()); });
    net::CoTestAccess::SetDialBarrier(*f.host.engine, {});
    ExpectCode(cancelled, ErrorCode::Cancelled);
    CHECK(f.client->Stats().budget <= 1);
    Access::SetConnectDeliveryDelay(*f.host.engine, 0ms);
    CHECK(WaitUntil([&] { return f.client->Stats().budget == 0; }));
    CHECK(f.GetPath("/after-cancel"));
    CHECK(f.peer.accept_total() == 2 && f.peer.requests_total() == 1);
    f.Close();
}

bbt_co_async void CheckPostEcho(EngineHosts& engines, std::int64_t outbound, std::size_t payload_size)
{
    auto& host = *engines.emplace_back(std::make_unique<EngineHost>());
    net::EngineConfig config;
    config.runtime_progress = net::RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    config.options.max_outbound_bytes = outbound;
    std::error_code error;
    config.listen_addresses = {net::Address::Ip("127.0.0.1", 0, error)};
    CHECK(!error);
    host.Start(std::move(config));

    std::string payload(payload_size, 'a');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>('a' + i % 23);
    }
    auto made = http::Server::Create(host.acceptor, [](IncomingCallContext, http::IncomingRequest request) {
        return result<http::Response>::ok({request.method == "POST" ? 200 : 405, {}, std::move(request.body)});
    });
    CHECK(made && made.value()->Start());
    http::ClientOptions options;
    options.base_url = "http://127.0.0.1:" + std::to_string(host.address.Port());
    options.SetTimeout(5s);
    auto client = http::Client::Create(std::make_shared<net::TcpClient>(host.engine), options);
    CHECK(client);
    const auto reply = bbt_co_await client.value()->Post("/echo", {payload, "application/octet-stream"}, {}, Until(5s));
    CHECK(bbt_co_await client.value()->Shutdown(Until(3s).deadline));
    CHECK(bbt_co_await made.value()->Shutdown(Until(3s).deadline));
    if (!reply) {
        std::cerr << reply.error().message << '\n';
    }
    CHECK(reply);
    CHECK(reply.value().status_code == 200);
    CHECK(reply.value().body.size() == payload.size());
    CHECK(reply.value().body == payload);
    host.RequestClose();
    CHECK(WaitUntil([&] { return host.Returned(); }));
}

bbt_co_async void LargePostAndBufferedResponse(EngineHosts& engines)
{
    bbt_co_await CheckPostEcho(engines, 1024 * 1024, 1200 * 1024);

    /**
     * 容量低于客户端和服务端的初始写块，两侧都必须减半重试。
     */
    bbt_co_await CheckPostEcho(engines, 8 * 1024, 40 * 1024);
}

int Run(int argc, char** argv)
{
    Watchdog watchdog;
    try {
        CHECK(argc == 2);
        g_bbt_coroutine_config->m_cfg_static_thread_num = 2;
        g_bbt_coroutine_config->m_cfg_stack_size = 128 * 1024;
        g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
        g_scheduler->Start();

        /**
         * 复用既有运行时暖机，使 fd 基线不含一次性初始化抖动。
         */
        {
            Host warm;
            CHECK(warm.Call([] { return true; }));
            warm.Finish();
        }
        const std::string mode = argv[1];
        const auto baseline = SocketCount();
        std::optional<ClientHost> native;
        if (mode != "abandon_holds_inflight" && mode != "large_post_and_buffered_response") {
            native.emplace();
            if (mode == "cross_origin") {
                native->other.emplace();
            }
        }
        EngineHosts engines;
        RunCo([&] {
            if (mode == "fragment_header" || mode == "fragment_body" || mode == "chunked" || mode == "head_interim"
                || mode == "eof_truncated" || mode == "body_limit") {
                Protocol(*native, mode);
            } else if (mode == "quotas") {
                Quotas(*native);
            } else if (mode == "input_boundary") {
                InputBoundary(*native);
            } else if (mode == "preexpired_cancelled") {
                PreexpiredCancelled(*native);
            } else if (mode == "phase_timeouts") {
                PhaseTimeouts(*native);
            } else if (mode == "per_read_total") {
                PerReadAndTotal(*native);
            } else if (mode == "cross_origin") {
                CrossOrigin(*native);
            } else if (mode == "handoff_concurrency") {
                HandoffConcurrency(*native);
            } else if (mode == "logical_budget") {
                LogicalBudget(*native, 1, SourcePath::Forwarded);
            } else if (mode == "logical_budget_two") {
                LogicalBudget(*native, 2, SourcePath::Direct);
            } else if (mode == "physical_close_undelivered_dial") {
                PhysicalCloseAfterUndeliveredDial(*native);
            } else if (mode == "physical_cancel") {
                PhysicalCancel(*native);
            } else if (mode == "abandon_holds_inflight") {
                AbandonHoldsInflight(engines);
            } else if (mode == "large_post_and_buffered_response") {
                bbt_co_await LargePostAndBufferedResponse(engines);
            } else if (mode == "failed_dial_releases_budget") {
                FailedDialReleasesBudget(native->host);
            } else if (mode == "source_connect_only") {
                SourceNeedsOnlyConnect(native->host, false);
            } else if (mode == "tls_source_connect_only") {
                SourceNeedsOnlyConnect(native->host, true);
            } else if (mode == "tls_proxy_handshake_failure") {
                TlsProxyHandshakeFailureReleasesBudget(native->host, native->peer);
            } else {
                CHECK(false);
            }
        });
        if (native) {
            native->host.Finish();
            native->peer.Stop();
            native->other.reset();
        }
        for (const auto& engine : engines) {
            engine->FinishNative();
        }
        if (mode == "logical_budget") {
            CHECK(native->original.IsClosed());
        }
        CHECK(WaitUntil([&] { return SocketCount() <= baseline; }));
        std::cout << "http regression " << mode << " PASS\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "http regression FAIL: " << error.what() << '\n';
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
