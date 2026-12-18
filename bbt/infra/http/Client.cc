#include <bbt/infra/http/Client.hpp>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <exception>
#include <limits>
#include <mutex>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/Processer.hpp>
#include <bbt/infra/common/detail/CloseWait.hpp>
#include <bbt/infra/net/Address.hpp>

#include <bbt/infra/http/detail/Http11.hpp>
#include <bbt/infra/http/detail/Pool.hpp>

namespace bbt::infra::http {
namespace {

using detail::Origin;

Error InvalidArgument(std::string message)
{
    return MakeError(ErrorCode::InvalidArgument, "http client: " + std::move(message));
}

Error Unsupported(std::string message)
{
    return MakeError(ErrorCode::UnsupportedRoute, "http client: " + std::move(message));
}

bool EqualsNoCase(std::string_view left, std::string_view right)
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

bool Token(std::string_view value)
{
    if (value.empty()) {
        return false;
    }
    for (unsigned char c : value) {
        const bool alpha = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
        if (!alpha && !(c >= '0' && c <= '9')
            && std::string_view("!#$%&'*+-.^_`|~").find(c) == std::string_view::npos) {
            return false;
        }
    }
    return true;
}

bool HasHeader(const Headers& headers, std::string_view name)
{
    return std::any_of(
        headers.begin(), headers.end(), [&](const auto& header) { return EqualsNoCase(header.first, name); });
}

result<void> ValidateHeaders(const Headers& headers, std::size_t implicit_host_bytes = 0)
{
    std::size_t bytes = 0;
    unsigned hosts = 0;
    for (const auto& header : headers) {
        if (!Token(header.first)) {
            return result<void>::err(InvalidArgument("invalid header name"));
        }
        if (header.first.size() > 8192 || header.second.size() > 32768
            || (bytes += header.first.size() + header.second.size() + 4) > 65536) {
            return result<void>::err(InvalidArgument("request headers exceed limit"));
        }
        for (unsigned char c : header.second) {
            if ((c < 32 && c != '\t') || c == 127) {
                return result<void>::err(InvalidArgument("invalid header value"));
            }
        }
        if (EqualsNoCase(header.first, "Content-Length") || EqualsNoCase(header.first, "Transfer-Encoding")) {
            return result<void>::err(InvalidArgument("request framing is managed by Client"));
        }
        if (EqualsNoCase(header.first, "Host")) {
            if (++hosts > 1 || header.second.find_first_not_of(" \t") == std::string::npos) {
                return result<void>::err(InvalidArgument("duplicate or empty Host header"));
            }
        }
    }
    if (hosts == 0 && bytes + implicit_host_bytes > 65536) {
        return result<void>::err(InvalidArgument("request headers exceed limit"));
    }
    return result<void>::ok();
}

bool IsUnreserved(unsigned char c)
{
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_'
           || c == '.' || c == '~';
}

/**
 * 最小百分号编码：保留 unreserved，其余 %XX（空格同样编码，不用 +）。
 */
std::string PercentEncode(std::string_view value)
{
    static const char* hex = "0123456789ABCDEF";
    std::string out;
    out.reserve(value.size());
    for (const char byte : value) {
        const auto c = static_cast<unsigned char>(byte);
        if (IsUnreserved(c)) {
            out.push_back(static_cast<char>(c));
        } else {
            out.push_back('%');
            out.push_back(hex[c >> 4]);
            out.push_back(hex[c & 0xF]);
        }
    }
    return out;
}

struct ParsedUrl {
    Origin origin;
    net::Address address;

    /**
     * 含起始 '/'
     */
    std::string path;

    /**
     * URL 自带 query（原样透传）
     */
    std::string query;
};

/**
 * 仅 http scheme 与数值 IP host（DNS 未交付：显式报错，不静默降级）。
 */
result<ParsedUrl> ParseUrl(const std::string& url)
{
    for (unsigned char c : url) {
        if (c <= 32 || c == 127) {
            return result<ParsedUrl>::err(InvalidArgument("invalid URL character"));
        }
    }
    const auto scheme_end = url.find("://");
    if (scheme_end == std::string::npos) {
        return result<ParsedUrl>::err(InvalidArgument("url missing scheme: " + url));
    }
    const std::string scheme = url.substr(0, scheme_end);
    if (EqualsNoCase(scheme, "https")) {
        return result<ParsedUrl>::err(Unsupported("https/TLS 未交付，本轮仅支持 http"));
    }
    if (!EqualsNoCase(scheme, "http")) {
        return result<ParsedUrl>::err(Unsupported("unsupported scheme: " + scheme));
    }
    auto rest = std::string_view(url).substr(scheme_end + 3);
    rest = rest.substr(0, rest.find('#'));
    const auto authority = rest.substr(0, rest.find_first_of("/?"));
    const auto target = rest.substr(authority.size());
    for (std::size_t i = 0; i < target.size(); ++i) {
        const unsigned char c = target[i];
        if (c == '%') {
            if (target.size() - i < 3 || !std::isxdigit(static_cast<unsigned char>(target[i + 1]))
                || !std::isxdigit(static_cast<unsigned char>(target[i + 2]))) {
                return result<ParsedUrl>::err(InvalidArgument("invalid URL escape"));
            }
            i += 2;
        } else if (!IsUnreserved(c) && std::string_view("!$&'()*+,;=:@/?").find(c) == std::string_view::npos) {
            return result<ParsedUrl>::err(InvalidArgument("invalid URL target character"));
        }
    }

    std::string host;
    int port = 80;
    auto parse_port = [&](std::string_view text) {
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), port);
        return parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size();
    };
    const bool bracketed = !authority.empty() && authority.front() == '[';
    if (bracketed) {

        /**
         * IPv6 字面量：[::1]:8080
         */
        const auto close = authority.find(']');
        if (close == std::string::npos) {
            return result<ParsedUrl>::err(InvalidArgument("ipv6 literal missing ']'"));
        }
        host = authority.substr(1, close - 1);
        if (close + 2 < authority.size() && authority[close + 1] == ':') {
            if (!parse_port(authority.substr(close + 2))) {
                return result<ParsedUrl>::err(InvalidArgument("invalid URL port"));
            }
        } else if (close + 1 < authority.size()) {
            return result<ParsedUrl>::err(InvalidArgument("ipv6 authority trailing garbage"));
        }
    } else {
        const auto colon = authority.rfind(':');

        /**
         * 仅一个冒号（IPv4/host:port）
         */
        if (colon != std::string::npos && colon + 1 < authority.size() && authority.find(':') == colon) {
            host = authority.substr(0, colon);
            if (!parse_port(authority.substr(colon + 1))) {
                return result<ParsedUrl>::err(InvalidArgument("invalid URL port"));
            }
        } else {
            host = authority;
        }
    }
    if (host.empty()) {
        return result<ParsedUrl>::err(InvalidArgument("url missing host"));
    }
    if (port <= 0 || port > 65535) {
        return result<ParsedUrl>::err(InvalidArgument("url port out of range"));
    }
    Origin origin{"http", host, static_cast<std::uint16_t>(port)};
    std::error_code error;
    auto address = net::Address::Ip(host, port, error);
    if (error) {

        /**
         * net Address 仅数值：主机名在这里被拒绝（DNS 未交付，非静默降级）。
         */
        return result<ParsedUrl>::err(InvalidArgument("host must be numeric IP (DNS 未交付): " + host));
    }
    if (bracketed != (address.Family() == net::AddressFamily::IPv6)) {
        return result<ParsedUrl>::err(InvalidArgument("URL brackets are required for IPv6 only"));
    }
    ParsedUrl out;
    out.origin = std::move(origin);
    out.address = address;
    const auto query = target.find('?');
    out.path = target.empty() || target.front() == '?' ? "/" : target.substr(0, query);
    if (query != std::string_view::npos) {
        out.query = target.substr(query + 1);
    }
    return result<ParsedUrl>::ok(std::move(out));
}

std::string HostHeader(const ParsedUrl& parsed)
{
    auto host = parsed.origin.host;
    if (host.find(':') != std::string::npos) {
        host = "[" + host + "]";
    }
    if (parsed.origin.port != 80) {
        host += ":" + std::to_string(parsed.origin.port);
    }
    return host;
}

std::string RequestTarget(const ParsedUrl& url, const QueryParams& params)
{
    std::string target = url.path;
    if (!url.query.empty()) {
        target += "?" + url.query;
    }
    char separator = url.query.empty() ? '?' : '&';
    for (const auto& param : params) {
        target += separator;
        target += PercentEncode(param.first) + "=" + PercentEncode(param.second);
        separator = '&';
    }
    return target;
}

result<ParsedUrl> ValidateRequest(const ClientRequest& request)
{
    if (!Token(request.method)) {
        return result<ParsedUrl>::err(InvalidArgument("invalid method"));
    }
    if (request.method == "CONNECT") {
        return result<ParsedUrl>::err(Unsupported("CONNECT tunnel unsupported"));
    }
    const auto& options = request.options;
    for (const auto phase :
         {options.connect_timeout, options.read_timeout, options.write_timeout, options.pool_timeout}) {
        if (phase && *phase <= std::chrono::milliseconds{0}) {
            return result<ParsedUrl>::err(InvalidArgument("timeout must be positive or disabled"));
        }
    }
    auto parsed = ParseUrl(request.url);
    if (!parsed) {
        return parsed;
    }
    const auto host_bytes = std::string_view("Host: \r\n").size() + HostHeader(parsed.value()).size();
    if (auto headers = ValidateHeaders(options.headers, host_bytes); !headers) {
        return result<ParsedUrl>::err(std::move(headers.error()));
    }
    return parsed;
}

// clang-format off
}
// clang-format on

ClientOptions& ClientOptions::SetTimeout(std::chrono::milliseconds value) noexcept
{
    connect_timeout = read_timeout = write_timeout = pool_timeout = value;
    return *this;
}

ClientOptions& ClientOptions::SetConnectTimeout(std::chrono::milliseconds value) noexcept
{
    connect_timeout = value;
    return *this;
}

ClientOptions& ClientOptions::SetReadTimeout(std::chrono::milliseconds value) noexcept
{
    read_timeout = value;
    return *this;
}

ClientOptions& ClientOptions::SetWriteTimeout(std::chrono::milliseconds value) noexcept
{
    write_timeout = value;
    return *this;
}

ClientOptions& ClientOptions::SetPoolTimeout(std::chrono::milliseconds value) noexcept
{
    pool_timeout = value;
    return *this;
}

ClientOptions& ClientOptions::DisableTimeout() noexcept
{
    return SetTimeout(std::chrono::milliseconds::max());
}

ClientOptions& ClientOptions::DisableConnectTimeout() noexcept
{
    return SetConnectTimeout(std::chrono::milliseconds::max());
}

ClientOptions& ClientOptions::DisableReadTimeout() noexcept
{
    return SetReadTimeout(std::chrono::milliseconds::max());
}

ClientOptions& ClientOptions::DisableWriteTimeout() noexcept
{
    return SetWriteTimeout(std::chrono::milliseconds::max());
}

ClientOptions& ClientOptions::DisablePoolTimeout() noexcept
{
    return SetPoolTimeout(std::chrono::milliseconds::max());
}

RequestOptions& RequestOptions::SetTimeout(std::chrono::milliseconds value) noexcept
{
    connect_timeout = read_timeout = write_timeout = pool_timeout = value;
    return *this;
}

RequestOptions& RequestOptions::SetConnectTimeout(std::chrono::milliseconds value) noexcept
{
    connect_timeout = value;
    return *this;
}

RequestOptions& RequestOptions::SetReadTimeout(std::chrono::milliseconds value) noexcept
{
    read_timeout = value;
    return *this;
}

RequestOptions& RequestOptions::SetWriteTimeout(std::chrono::milliseconds value) noexcept
{
    write_timeout = value;
    return *this;
}

RequestOptions& RequestOptions::SetPoolTimeout(std::chrono::milliseconds value) noexcept
{
    pool_timeout = value;
    return *this;
}

RequestOptions& RequestOptions::DisableTimeout() noexcept
{
    return SetTimeout(std::chrono::milliseconds::max());
}

RequestOptions& RequestOptions::DisableConnectTimeout() noexcept
{
    return SetConnectTimeout(std::chrono::milliseconds::max());
}

RequestOptions& RequestOptions::DisableReadTimeout() noexcept
{
    return SetReadTimeout(std::chrono::milliseconds::max());
}

RequestOptions& RequestOptions::DisableWriteTimeout() noexcept
{
    return SetWriteTimeout(std::chrono::milliseconds::max());
}

RequestOptions& RequestOptions::DisablePoolTimeout() noexcept
{
    return SetPoolTimeout(std::chrono::milliseconds::max());
}

/**
 * State：公开句柄复制 state 后挂起，恢复后不再访问公开对象（仓内同范式）。
 */
class Client::State {
    friend class Client;

public:
    State(std::shared_ptr<net::ISource> source, ClientOptions options_arg) :
        options(std::move(options_arg)),
        pool(std::move(source), options.limits, options.max_body_bytes, options.max_header_bytes)
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        ,
        m_diag_flag(0)
#endif
    {
    }

    bbt_co_async static result<Response> Send(std::shared_ptr<State> state, ClientRequest request, CallOptions call);

    /**
     * 记录一次发送终态并原样透传结果；分类按对外错误码（Close 封口替换后）。
     */
    result<Response> RecordOutcome(result<Response> outcome) noexcept
    {
        std::lock_guard<std::mutex> lock(outcome_mu);
        if (outcome) {
            ++requests_succeeded_total;
            return outcome;
        }
        ++requests_failed_total;
        if (outcome.error().code == ErrorCode::TimedOut) {
            ++requests_timed_out_total;
        } else if (outcome.error().code == ErrorCode::Cancelled) {
            ++requests_cancelled_total;
        }
        return outcome;
    }

    State(const State&) = delete;
    State& operator=(const State&) = delete;

private:
    const ClientOptions options;
    detail::ConnectionPool pool;

    /* 请求终态一起更新和采样，不与连接池锁嵌套。 */
    std::mutex outcome_mu;
    std::size_t requests_succeeded_total{0};
    std::size_t requests_failed_total{0};
    std::size_t requests_timed_out_total{0};
    std::size_t requests_cancelled_total{0};
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    [[maybe_unused]] std::uint8_t m_diag_flag : 1;
#endif
};

result<std::shared_ptr<Client>> Client::Create(std::shared_ptr<net::ISource> source, ClientOptions options)
{
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return result<std::shared_ptr<Client>>::err(
            MakeError(ErrorCode::InvalidContext, "http client: Create requires coroutine context"));
    }
    if (!source || source->IsStopped()) {
        return result<std::shared_ptr<Client>>::err(InvalidArgument("a non-stopped connection source is required"));
    }
    if (options.limits.max_connections == 0) {
        return result<std::shared_ptr<Client>>::err(
            InvalidArgument("limits.max_connections must be greater than zero"));
    }
    if (options.max_body_bytes == 0) {
        return result<std::shared_ptr<Client>>::err(InvalidArgument("max_body_bytes must be greater than zero"));
    }
    if (options.max_request_body_bytes && *options.max_request_body_bytes == 0) {
        return result<std::shared_ptr<Client>>::err(
            InvalidArgument("max_request_body_bytes must be greater than zero"));
    }
    if (options.max_header_bytes && *options.max_header_bytes == 0) {
        return result<std::shared_ptr<Client>>::err(InvalidArgument("max_header_bytes must be greater than zero"));
    }
    if (options.max_header_bytes && *options.max_header_bytes > std::numeric_limits<std::uint32_t>::max()) {
        return result<std::shared_ptr<Client>>::err(InvalidArgument("max_header_bytes exceeds HTTP parser limit"));
    }
    if (auto headers = ValidateHeaders(options.headers); !headers) {
        return result<std::shared_ptr<Client>>::err(std::move(headers.error()));
    }
    if (options.limits.keepalive_expiry && *options.limits.keepalive_expiry < std::chrono::milliseconds{0}) {
        return result<std::shared_ptr<Client>>::err(InvalidArgument("negative keepalive expiry"));
    }

    /**
     * base_url 允许为空（每请求给绝对 URL）；非空则必须能解析。
     */
    if (!options.base_url.empty()) {
        auto parsed = ParseUrl(options.base_url);
        if (!parsed) {
            return result<std::shared_ptr<Client>>::err(std::move(parsed.error()));
        }
    }
    for (const auto phase :
         {options.connect_timeout, options.read_timeout, options.write_timeout, options.pool_timeout}) {
        if (phase <= std::chrono::milliseconds{0}) {
            return result<std::shared_ptr<Client>>::err(InvalidArgument("timeout must be positive or disabled"));
        }
    }
    return result<std::shared_ptr<Client>>::ok(
        std::shared_ptr<Client>(new Client(std::make_shared<State>(std::move(source), std::move(options)))));
}

Client::Client(std::shared_ptr<State> state) noexcept :
    m_state(std::move(state))
{
}

Client::~Client() noexcept
{
    _BeginClose();
}

result<ClientRequest> Client::BuildRequest(
    std::string_view method,
    std::string_view url,
    const RequestOptions& options) const
{
    const auto& defaults = m_state->options;
    ClientRequest request;
    request.method.assign(method);
    auto& absolute = request.url;
    absolute.assign(url);
    if (absolute.find("://") == std::string::npos) {
        if (defaults.base_url.empty()) {
            return result<ClientRequest>::err(InvalidArgument("relative url requires client base_url"));
        }
        if (!absolute.empty() && absolute.front() != '/') {
            absolute.insert(absolute.begin(), '/');
        }
        auto base = defaults.base_url;
        if (base.back() == '/' && !absolute.empty()) {
            base.pop_back();
        }
        absolute = base + absolute;
    }

    auto& merged = request.options;
    merged.headers.reserve(defaults.headers.size() + options.headers.size());
    for (const auto& header : defaults.headers) {
        if (!HasHeader(options.headers, header.first)) {
            merged.headers.push_back(header);
        }
    }
    merged.headers.insert(merged.headers.end(), options.headers.begin(), options.headers.end());
    merged.params = defaults.params;
    merged.params.insert(merged.params.end(), options.params.begin(), options.params.end());
    merged.connect_timeout = options.connect_timeout.value_or(defaults.connect_timeout);
    merged.read_timeout = options.read_timeout.value_or(defaults.read_timeout);
    merged.write_timeout = options.write_timeout.value_or(defaults.write_timeout);
    merged.pool_timeout = options.pool_timeout.value_or(defaults.pool_timeout);
    if (auto valid = ValidateRequest(request); !valid) {
        return result<ClientRequest>::err(std::move(valid.error()));
    }
    return result<ClientRequest>::ok(std::move(request));
}

bbt_co_async result<Response> Client::Get(std::string_view url, const RequestOptions& options, const CallOptions& call)
{
    return bbt_co_await Request("GET", url, options, call);
}

bbt_co_async result<Response> Client::Post(
    std::string_view url,
    RequestBody body,
    const RequestOptions& options,
    const CallOptions& call)
{
    if (bbt::coroutine::GetLocalCoroutineId() == 0) {
        return result<Response>::err(MakeError(ErrorCode::InvalidContext, "http client: coroutine context required"));
    }
    auto request = BuildRequest("POST", url, options);
    if (!request) {
        return m_state->RecordOutcome(result<Response>::err(std::move(request.error())));
    }

    auto& headers = request.value().options.headers;
    if (!body.content_type.empty() && !HasHeader(headers, "Content-Type")) {
        headers.emplace_back("Content-Type", std::move(body.content_type));
    }
    request.value().body = std::move(body.content);
    return bbt_co_await State::Send(m_state, std::move(request).value(), call);
}

bbt_co_async result<Response> Client::Request(
    std::string_view method,
    std::string_view url,
    const RequestOptions& options,
    const CallOptions& call)
{
    if (bbt::coroutine::GetLocalCoroutineId() == 0) {
        return result<Response>::err(MakeError(ErrorCode::InvalidContext, "http client: coroutine context required"));
    }
    auto request = BuildRequest(method, url, options);
    if (!request) {
        return m_state->RecordOutcome(result<Response>::err(std::move(request.error())));
    }
    return bbt_co_await State::Send(m_state, std::move(request).value(), call);
}

bbt_co_async result<Response> Client::Send(const ClientRequest& request, const CallOptions& call)
{
    return bbt_co_await State::Send(m_state, request, call);
}

bbt_co_async result<Response> Client::State::Send(std::shared_ptr<State> state, ClientRequest request, CallOptions call)
{
    if (bbt::coroutine::GetLocalCoroutineId() == 0) {
        return result<Response>::err(MakeError(ErrorCode::InvalidContext, "http client: coroutine context required"));
    }
    if (state->pool.IsClosed()) {
        if (const auto reason = state->pool.CloseReason()) {
            return state->RecordOutcome(result<Response>::err(*reason));
        }
        return state->RecordOutcome(result<Response>::err(MakeError(ErrorCode::Closed, "http client: closed")));
    }

    /**
     * 封口引起的失败以关闭原因对外；已提交（请求可能已生效）的 OutcomeUnknown
     * 事实不追改，只附加关闭原因供排障。
     */
    const auto fail = [&state](Error error) {
        const auto reason = state->pool.CloseReason();
        if (!reason) {
            return result<Response>::err(std::move(error));
        }
        if (error.request_phase && *error.request_phase == RequestPhase::RequestCommitted) {
            error.details.emplace_back("close_reason", reason->message);
            return result<Response>::err(std::move(error));
        }
        return result<Response>::err(*reason);
    };
    try {
        auto valid = ValidateRequest(request);
        if (!valid) {
            return state->RecordOutcome(result<Response>::err(std::move(valid.error())));
        }
        if (const auto gate = detail::CheckCall(call.deadline)) {
            return state->RecordOutcome(
                result<Response>::err(MakeError(
                    gate == std::errc::operation_canceled ? ErrorCode::Cancelled : ErrorCode::TimedOut,
                    "http client: call ended before submission")));
        }
        if (state->options.max_request_body_bytes && request.body.size() > *state->options.max_request_body_bytes) {
            return state->RecordOutcome(
                result<Response>::err(InvalidArgument("request body exceeds max_request_body_bytes")));
        }
        const auto& url = valid.value();
        if (!HasHeader(request.options.headers, "Host")) {
            request.options.headers.emplace_back("Host", HostHeader(url));
        }
        auto serialized = detail::SerializeRequest(request, RequestTarget(url, request.options.params));
        if (!serialized) {
            return state->RecordOutcome(result<Response>::err(std::move(serialized.error())));
        }
        const auto deadlines =
            detail::ResolveDeadlines(request.options, state->options, call.deadline, std::chrono::steady_clock::now());
        auto leased = bbt_co_await state->pool.Acquire(url.origin, url.address, deadlines);
        if (!leased) {
            return state->RecordOutcome(fail(std::move(leased.error())));
        }
        auto exchanged = bbt_co_await leased.value().connection->Exchange(request, serialized.value(), deadlines);
        if (!exchanged) {
            return state->RecordOutcome(fail(std::move(exchanged.error())));
        }
        leased.value().Release(exchanged.value().keep_alive);
        return state->RecordOutcome(result<Response>::ok(std::move(exchanged.value().response)));
    } catch (const std::exception& error) {
        return state->RecordOutcome(
            result<Response>::err(MakeError(ErrorCode::InternalError, "http client: " + std::string(error.what()))));
    }
}

void Client::_BeginClose(Error reason) noexcept
{
    const auto state = m_state;
    if (!state) {
        return;
    }
    try {
        state->pool.RequestClose(std::move(reason));
    } catch (...) {

        /**
         * noexcept 契约：封口本身已生效（布尔位先写），原因复制失败不放大。
         */
    }
}

result<void> Client::Close(std::optional<Error> reason)
{
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "http client: Close requires coroutine context"));
    }
    _BeginClose(bbt::infra::detail::SettleCloseError(reason, "http client: closed by owner"));
    return result<void>::ok();
}

bool Client::IsClosed() const noexcept
{
    const auto state = m_state;
    return state && state->pool.IsClosed();
}

std::optional<Error> Client::CloseReason() const noexcept
{
    const auto state = m_state;
    return state ? state->pool.CloseReason() : std::nullopt;
}

bbt_co_async result<void> Client::Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason)
{
    if (deadline == bbt::coroutine::Deadline::max()) {
        return result<void>::err(InvalidArgument("Shutdown requires a finite deadline"));
    }
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "http client: Shutdown requires coroutine context"));
    }
    const auto state = m_state;
    if (!state) {
        return result<void>::err(MakeError(ErrorCode::Closed, "http client: closed"));
    }
    return bbt_co_await state->pool.Shutdown(deadline, reason);
}

PoolStats Client::Stats() const noexcept
{
    const auto state = m_state;
    if (!state) {
        return PoolStats{};
    }
    PoolStats stats = state->pool.Stats();
    std::lock_guard<std::mutex> lock(state->outcome_mu);
    stats.requests_succeeded_total = state->requests_succeeded_total;
    stats.requests_failed_total = state->requests_failed_total;
    stats.requests_timed_out_total = state->requests_timed_out_total;
    stats.requests_cancelled_total = state->requests_cancelled_total;
    stats.requests_total = stats.requests_succeeded_total + stats.requests_failed_total;
    return stats;
}

// clang-format off
}
// clang-format on

namespace bbt::infra::http {

}
