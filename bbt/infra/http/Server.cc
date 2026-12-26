#include <bbt/infra/http/Server.hpp>

#include <algorithm>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <boost/beast/http.hpp>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/Processer.hpp>
#include <bbt/infra/common/detail/CloseWait.hpp>
#include <bbt/infra/http/detail/Http11.hpp>
#include <bbt/infra/http/detail/ServerTestAccess.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/interface/IConnection.hpp>
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
#include <bbt/infra/diagnostic/detail/RelationScope.hpp>
#endif

namespace bbt::infra::http {
namespace {
namespace wire = boost::beast::http;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

result<void> Failure(ErrorCode code, const char* message)
{
    return result<void>::err(MakeError(code, message));
}

bool Token(std::string_view text)
{
    if (text.empty()) {
        return false;
    }
    for (const unsigned char c : text) {
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
              || std::string_view("!#$%&'*+-.^_`|~").find(c) != std::string_view::npos)) {
            return false;
        }
    }
    return true;
}

bool FieldValue(std::string_view text)
{
    for (const unsigned char c : text) {
        if ((c < 32 && c != '\t') || c == 127) {
            return false;
        }
    }
    return true;
}

bool ValidHost(boost::beast::string_view host)
{
    if (host.empty()) {
        return false;
    }
    boost::beast::string_view port;
    if (host.front() == '[') {
        const auto end = host.find(']');
        if (end == boost::beast::string_view::npos || end <= 1 || host.find('%') != boost::beast::string_view::npos) {
            return false;
        }
        std::error_code error;
        const auto address = net::Address::Ip(std::string(host.substr(1, end - 1)), 0, error);
        if (error || address.Family() != net::AddressFamily::IPv6) {
            return false;
        }
        if (end + 1 < host.size()) {
            if (host[end + 1] != ':') {
                return false;
            }
            port = host.substr(end + 2);
            if (port.empty()) {
                return false;
            }
        }
    } else {
        const auto colon = host.find(':');
        if (colon != boost::beast::string_view::npos) {
            port = host.substr(colon + 1);
            host = host.substr(0, colon);
            if (port.empty()) {
                return false;
            }
        }
        if (host.empty()) {
            return false;
        }

        /**
         * 明确采用 ASCII DNS/数值 host 子集，不接受 userinfo、路径或转义 authority。
         */
        if (host.back() == '.') {
            host.remove_suffix(1);
        }
        if (host.empty()) {
            return false;
        }
        while (!host.empty()) {
            const auto dot = host.find('.');
            const auto label = host.substr(0, dot);
            if (label.empty() || label.size() > 63 || label.front() == '-' || label.back() == '-') {
                return false;
            }
            for (const unsigned char c : label) {
                if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-')) {
                    return false;
                }
            }
            if (dot == boost::beast::string_view::npos) {
                break;
            }
            host.remove_prefix(dot + 1);
            if (host.empty()) {
                return false;
            }
        }
    }
    if (!port.empty() && port.front() == '0') {
        return false;
    }
    unsigned number = 0;
    for (const unsigned char c : port) {
        if (c < '0' || c > '9') {
            return false;
        }
        number = number * 10 + (c - '0');
        if (number > 65535) {
            return false;
        }
    }
    return true;
}

enum class HeadScan { Incomplete, Complete, ObsFold, TooLarge };

/**
 * Beast 会展开 obs-fold。先扫原始头，游标随 pending 增长而推进，遇到头尾即停。
 */
HeadScan ScanRequestHead(std::string_view pending, std::size_t limit, std::size_t& cursor)
{
    const auto head = pending.substr(0, limit);
    for (; cursor < head.size(); ++cursor) {
        const auto c = head[cursor];
        if (c == '\n' && cursor >= 3 && head.substr(cursor - 3, 4) == "\r\n\r\n") {
            return HeadScan::Complete;
        }
        if ((c == ' ' || c == '\t') && cursor >= 2 && head.substr(cursor - 2, 2) == "\r\n") {
            return HeadScan::ObsFold;
        }
    }
    return head.size() == limit ? HeadScan::TooLarge : HeadScan::Incomplete;
}

bool ValidRequestHead(const wire::request<wire::string_body>& request, std::size_t max_target)
{
    const auto target = request.target();
    if (request.version() != 11 || target.empty() || target.front() != '/' || target.size() > max_target
        || request.method() == wire::verb::connect || request.count(wire::field::host) != 1
        || !ValidHost(request[wire::field::host]) || request.count(wire::field::expect)
        || request.count(wire::field::upgrade)
        || wire::token_list(request[wire::field::connection]).exists("upgrade")) {
        return false;
    }
    const auto hex = [](unsigned char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
    };
    for (std::size_t i = 0; i < target.size(); ++i) {
        const unsigned char c = target[i];
        if (c == '%') {
            if (i + 2 >= target.size() || !hex(target[i + 1]) || !hex(target[i + 2])) {
                return false;
            }
            i += 2;
            continue;
        }
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
              || std::string_view("-._~!$&'()*+,;=:@/?").find(c) != std::string_view::npos)) {
            return false;
        }
    }
    return true;
}

result<void> ValidateResponseHeaders(const Headers& headers, std::size_t max_header_bytes)
{
    std::size_t header_bytes = 0;
    for (const auto& field : headers) {
        header_bytes += field.first.size() + field.second.size() + 4;
        if (header_bytes > max_header_bytes || !Token(field.first) || !FieldValue(field.second)
            || boost::beast::iequals(field.first, "Content-Length")
            || boost::beast::iequals(field.first, "Transfer-Encoding")
            || boost::beast::iequals(field.first, "Connection") || boost::beast::iequals(field.first, "Upgrade")
            || boost::beast::iequals(field.first, "Trailer")) {
            return Failure(ErrorCode::InvalidArgument, "invalid server response header");
        }
    }
    return result<void>::ok();
}

/**
 * 已完成响应是否突破本连接的形态/字节上限。发布入队前与写出前用同一判据：
 * 入队前拒绝保证后序超大响应不占队列、不突破内存界；写出前的检查保留为
 * 防御（例如流式头在 Start 时才成形）。
 */
bool ResponseExceedsLimits(const Response& response, const ServerOptions& options)
{
    if (response.status_code < 200 || response.status_code > 599
        || response.body.size() > options.limits.max_body_bytes) {
        return true;
    }
    return !ValidateResponseHeaders(response.headers, options.limits.max_header_bytes);
}

result<std::string> SerializeResponse(Response response, bool head, bool keep_alive, const ServerOptions& options)
{
    if (response.status_code < 200 || response.status_code > 599
        || response.body.size() > options.limits.max_body_bytes) {
        return result<std::string>::err(MakeError(ErrorCode::InvalidArgument, "invalid server response"));
    }
    wire::response<wire::string_body> message{static_cast<wire::status>(response.status_code), 11};
    const auto valid = ValidateResponseHeaders(response.headers, options.limits.max_header_bytes);
    if (!valid) {
        return result<std::string>::err(valid.error());
    }
    for (const auto& field : response.headers) {
        message.insert(field.first, field.second);
    }
    message.keep_alive(keep_alive);
    const bool no_content = response.status_code == 204 || response.status_code == 304;
    if (!no_content) {
        message.content_length(response.body.size());
        if (!head) {
            message.body() = std::move(response.body);
        }
    }
    {
        std::string bytes;
        detail::StringSink sink(bytes);
        boost::system::error_code error;
        wire::write(sink, message, error);
        if (error) {
            return result<std::string>::err(MakeError(ErrorCode::ProtocolError, error.message()));
        }
        return result<std::string>::ok(std::move(bytes));
    }
}

result<std::string> SerializeResponseHead(
    int status_code,
    const Headers& headers,
    bool head,
    bool chunked,
    bool keep_alive,
    const ServerOptions& options)
{
    if (status_code < 200 || status_code > 599) {
        return result<std::string>::err(MakeError(ErrorCode::InvalidArgument, "invalid server response"));
    }
    if (chunked && (head || status_code == 204 || status_code == 304)) {
        return result<std::string>::err(MakeError(ErrorCode::InvalidArgument, "chunked reply disallowed"));
    }
    wire::response<wire::empty_body> message{static_cast<wire::status>(status_code), 11};
    const auto valid = ValidateResponseHeaders(headers, options.limits.max_header_bytes);
    if (!valid) {
        return result<std::string>::err(valid.error());
    }
    for (const auto& field : headers) {
        message.insert(field.first, field.second);
    }
    message.keep_alive(keep_alive);
    if (chunked) {
        message.chunked(true);
    } else if (status_code != 204 && status_code != 304) {
        message.content_length(0);
    }
    std::string bytes;
    detail::StringSink sink(bytes);
    wire::response_serializer<wire::empty_body> serializer{message};
    boost::system::error_code error;
    wire::write_header(sink, serializer, error);
    if (error) {
        return result<std::string>::err(MakeError(ErrorCode::ProtocolError, error.message()));
    }
    return result<std::string>::ok(std::move(bytes));
}

/**
 * chunked wire 块手工编码（十六进制长度 + CRLF + 数据 + CRLF）；Boost
 * write_chunk 需要 serializer 状态，手工编码同等正确且不持有 serializer。
 */
std::string EncodeChunk(std::string_view data)
{
    static constexpr char kHex[] = "0123456789ABCDEF";
    char head[24];
    std::size_t size = data.size();
    int digits = 0;
    for (std::size_t v = size; v; v >>= 4) {
        ++digits;
    }
    if (digits == 0) {
        digits = 1;
    }
    for (int i = digits - 1; i >= 0; --i) {
        head[i] = kHex[size & 0xF];
        size >>= 4;
    }
    std::string out(head, head + digits);
    out += "\r\n";
    out += data;
    out += "\r\n";
    return out;
}

// clang-format off
}
// clang-format on

class Server::State : public std::enable_shared_from_this<Server::State> {
public:
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    State() :
        m_diag_flag(0)
    {
    }
#endif
    bbt_co_domain_only static result<std::shared_ptr<Server>> Create(
        std::shared_ptr<net::IAcceptor> acceptor,
        ServerHandler handler,
        ServerOptions options);
    bbt_co_domain_only static result<std::shared_ptr<Server>> CreateStreaming(
        std::shared_ptr<net::IAcceptor> acceptor,
        StreamingServerHandler handler,
        ServerOptions options,
        StreamingOptions streaming);

    result<void> Start();
    void StopAccepting() noexcept;
    bbt_co_async result<void> Shutdown(bbt::co::Deadline deadline, const std::optional<Error>& reason);
    void BeginClose(Error reason) noexcept;
    std::optional<Error> CloseReason() const noexcept;
    ServerStats Stats() noexcept;

private:
    friend class ServerTestAccess;

    /**
     * 已接纳请求的拥有型状态：handler 发布结果，writer 按序消费。
     */
    struct RequestRecord {
        std::uint64_t seq{0};
        bbt::co::Deadline deadline{};
        bool head{false};
        bool keep_alive{false};

        bool complete{false};

        bool abandoned{false};
        bool settled{false};

        /* 放弃后仍占 inflight，直到 HandlerExit。 */
        bool handler_active{false};
        bool source_cancelled{false};

        /* chunked 头已提交、流写进行中；Stats 快照用队列扫描统计活跃流。 */
        bool streaming{false};

        Response response;
        std::shared_ptr<ResponseBody> source;
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS

        /* 由 mutex 串行化 handler、writer 与放弃路径。 */
        diagnostic_detail::RelationScope diag;
#endif
    };

    struct Session {
        std::shared_ptr<net::IConnection> connection;

        /**
         * 序号升序；front 是 writer 当前负责的序号。记录只在写终态或连接放弃时
         * 移除，保证「最早未写序号」始终能发布且不会因后续满载而饿死。
         */
        std::deque<std::shared_ptr<RequestRecord>> queue;
        std::uint64_t next_seq{0};

        /* 非法折行只交给 writer 收尾，不进入请求队列或 handler。 */
        std::optional<bbt::co::Deadline> bad_request_deadline;

        bool reader_done{false};
        bool writer_done{false};
        bool task_done{false};

        std::size_t live_tasks{0};

        bool no_more_requests{false};

        bool closed{false};

        /**
         * reader 等名额/封口，writer 等队首完成。CoWaiter 单等待位，故分两个。
         */
        std::shared_ptr<bbt::co::sync::CoWaiter> reader_wait = bbt::co::sync::CoWaiter::Create();
        std::shared_ptr<bbt::co::sync::CoWaiter> writer_wait = bbt::co::sync::CoWaiter::Create();
    };

    /**
     * 任务数随最后一个 callback 捕获销毁；登记失败也走同一回滚路径。
     */
    class TaskLease {
    public:
        TaskLease() = default;
        ~TaskLease();
        TaskLease(const TaskLease&) = delete;
        TaskLease& operator=(const TaskLease&) = delete;

        void CountLocked(std::shared_ptr<State> state, std::shared_ptr<Session> session, bool session_life);

    private:
        std::shared_ptr<State> m_state;
        std::shared_ptr<Session> m_session;
        bool m_session_life{false};
    };

    /**
     * 任务执行期间登记协程 id，跨 worker 恢复后仍能识别自等待。
     */
    class TaskMark {
    public:
        explicit TaskMark(std::shared_ptr<State> state);
        ~TaskMark();
        TaskMark(const TaskMark&) = delete;
        TaskMark& operator=(const TaskMark&) = delete;

    private:
        std::shared_ptr<State> m_state;
        bbt::co::detail::CoroutineId m_id{0};
    };

    void NotifyLocked() noexcept;
    void Sweep();
    void UpdateTaskDoneLocked(const std::shared_ptr<Session>& session);
    std::shared_ptr<TaskLease> AcquireTaskLease(
        std::shared_ptr<Session> session = {},
        bool session_life = false,
        bool allow_stopping = false);
    bool StartSession(const std::shared_ptr<Session>& session);
    void ReaderExit(const std::shared_ptr<Session>& session);
    void WriterExit(const std::shared_ptr<Session>& session);

    bbt_co_async void Accept();
    bbt_co_async bool WaitAdmission(const std::shared_ptr<Session>& session, bbt::co::Deadline deadline);
    void FinishUnadmittedRequest(const std::shared_ptr<Session>& session);
    bbt_co_async void ReaderLoop(const std::shared_ptr<Session>& session);

    bool Dispatch(
        const std::shared_ptr<Session>& session,
        const std::shared_ptr<RequestRecord>& record,
        IncomingRequest request);
    void Publish(
        const std::shared_ptr<Session>& session,
        const std::shared_ptr<RequestRecord>& record,
        Response response,
        std::shared_ptr<ResponseBody> source);

    bbt_co_async bool WaitSession(
        const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter,
        bbt::co::Deadline deadline,
        const std::function<bool()>& ready_locked);
    bbt_co_async void WriterLoop(const std::shared_ptr<Session>& session);
    bbt_co_async bool WriteRecord(
        const std::shared_ptr<Session>& session,
        const std::shared_ptr<RequestRecord>& record);
    bbt_co_async bool Write(
        const std::shared_ptr<Session>& session,
        const std::string& bytes,
        bbt::co::Deadline deadline,
        std::chrono::milliseconds per_write);
    bbt_co_async bool WriteStream(
        const std::shared_ptr<Session>& session,
        const std::shared_ptr<RequestRecord>& record,
        bool keep_alive);
    bbt_co_async bool WriteStreamChunk(
        const std::shared_ptr<Session>& session,
        std::string_view data,
        bbt::co::Deadline deadline);
    void CancelSource(const std::shared_ptr<RequestRecord>& record);

    void SettleLocked(const std::shared_ptr<RequestRecord>& record);
    void HandlerExit(const std::shared_ptr<Session>& session, const std::shared_ptr<RequestRecord>& record);
    void AbandonSession(const std::shared_ptr<Session>& session);
    void AbandonSessionLocked(
        const std::shared_ptr<Session>& session,
        std::vector<std::shared_ptr<ResponseBody>>& cancels);
    void CloseSessionLocked(const std::shared_ptr<Session>& session);
    bool Stop(bool force, const Error* reason = nullptr);

private:
    /* 装配后只读；streaming_handler 非空时由它处理请求。 */
    std::shared_ptr<net::IAcceptor> acceptor;
    ServerHandler handler;
    StreamingServerHandler streaming_handler;
    ServerOptions options;
    StreamingOptions streaming{};

    mutable std::mutex mutex;
    std::shared_ptr<bbt::co::sync::CoWaiter> close_signal = bbt::co::sync::CoWaiter::Create();

    /* 按协程 id 拒绝自等待，不依赖任务恢复在哪个 worker。 */
    std::unordered_set<bbt::co::detail::CoroutineId> admitted_tasks;
    bool started{false};
    bool stopping{false};
    bool closing{false};

    std::optional<Error> close_reason;

    std::size_t accepted{0}, requests{0}, inflight{0}, tasks{0};

    /* 已接纳请求的终态分类与流式写入的累计；与上方计数同受 mutex 保护。 */
    std::size_t requests_completed_total{0};
    std::size_t requests_failed_total{0};
    std::size_t requests_rejected_total{0};
    std::size_t requests_abandoned_total{0};
    std::size_t streaming_completed_total{0};

    std::vector<std::shared_ptr<Session>> sessions;

    bool fail_next_task{false};
    std::function<void()> register_barrier;
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    [[maybe_unused]] std::uint8_t m_diag_flag : 1;
#endif
};

Server::Server(std::shared_ptr<State> state) noexcept :
    m_state(std::move(state))
{
}

Server::~Server() noexcept
{
    auto state = m_state;
    state->BeginClose(MakeError(ErrorCode::Closed, "http server: closed by owner"));
}

result<std::shared_ptr<Server>> Server::Create(
    std::shared_ptr<net::IAcceptor> acceptor,
    ServerHandler handler,
    ServerOptions options)
{
    if (!bbt::co::IsInCoroutineContext()) {
        return result<std::shared_ptr<Server>>::err(
            MakeError(ErrorCode::InvalidContext, "Server::Create requires coroutine context"));
    }
    return State::Create(std::move(acceptor), std::move(handler), options);
}

result<std::shared_ptr<Server>> Server::CreateStreaming(
    std::shared_ptr<net::IAcceptor> acceptor,
    StreamingServerHandler handler,
    ServerOptions options,
    StreamingOptions streaming)
{
    if (!bbt::co::IsInCoroutineContext()) {
        return result<std::shared_ptr<Server>>::err(
            MakeError(ErrorCode::InvalidContext, "Server::CreateStreaming requires coroutine context"));
    }
    return State::CreateStreaming(std::move(acceptor), std::move(handler), options, streaming);
}

result<void> Server::Start()
{
    if (!bbt::co::IsInCoroutineContext()) {
        return Failure(ErrorCode::InvalidContext, "Server::Start requires coroutine context");
    }
    return m_state->Start();
}

void Server::StopAccepting() noexcept
{
    m_state->StopAccepting();
}

result<void> Server::Close(std::optional<Error> reason)
{
    if (!bbt::co::IsInCoroutineContext()) {
        return Failure(ErrorCode::InvalidContext, "Server::Close requires coroutine context");
    }
    auto state = m_state;
    state->BeginClose(bbt::infra::detail::SettleCloseError(reason, "http server: closed by owner"));
    return result<void>::ok();
}

bbt_co_async result<void> Server::Shutdown(bbt::co::Deadline deadline, std::optional<Error> reason)
{
    auto state = m_state;
    return bbt_co_await state->Shutdown(deadline, reason);
}

std::optional<Error> Server::CloseReason() const noexcept
{
    return m_state->CloseReason();
}

ServerStats Server::Stats() const noexcept
{
    return m_state->Stats();
}

bbt_co_domain_only result<std::shared_ptr<Server>> Server::State::Create(
    std::shared_ptr<net::IAcceptor> acceptor,
    ServerHandler handler,
    ServerOptions options)
{
    using R = result<std::shared_ptr<Server>>;
    const auto valid = ValidateNetworkLimits(options.limits);
    if (!acceptor || !handler || !valid || options.max_target_bytes == 0
        || options.max_target_bytes > options.limits.max_header_bytes || options.write_timeout <= 0ms
        || options.write_timeout > kNetworkLimitsMaxIncomingTimeout) {
        return R::err(MakeError(ErrorCode::InvalidArgument, "invalid HTTP Server options"));
    }
    auto state = std::make_shared<State>();
    state->acceptor = std::move(acceptor);
    state->handler = std::move(handler);
    state->options = options;
    state->sessions.reserve(options.limits.max_connections);
    auto server = std::shared_ptr<Server>(new Server(state));
    return R::ok(std::move(server));
}

bbt_co_domain_only result<std::shared_ptr<Server>> Server::State::CreateStreaming(
    std::shared_ptr<net::IAcceptor> acceptor,
    StreamingServerHandler handler,
    ServerOptions options,
    StreamingOptions streaming)
{
    using R = result<std::shared_ptr<Server>>;
    const auto valid = ValidateNetworkLimits(options.limits);
    if (!acceptor || !handler || !valid || options.max_target_bytes == 0
        || options.max_target_bytes > options.limits.max_header_bytes || options.write_timeout <= 0ms
        || options.write_timeout > kNetworkLimitsMaxIncomingTimeout || streaming.max_chunk_bytes == 0
        || streaming.max_chunk_bytes > kNetworkLimitsMaxBodyBytes || streaming.max_stream_lifetime <= 0ms
        || streaming.max_stream_lifetime > kNetworkLimitsMaxIncomingTimeout || streaming.stream_write_timeout <= 0ms
        || streaming.stream_write_timeout > kNetworkLimitsMaxIncomingTimeout) {
        return R::err(MakeError(ErrorCode::InvalidArgument, "invalid HTTP Server streaming options"));
    }
    auto state = std::make_shared<State>();
    state->acceptor = std::move(acceptor);
    state->streaming_handler = std::move(handler);
    state->options = options;
    state->streaming = streaming;
    state->sessions.reserve(options.limits.max_connections);
    auto server = std::shared_ptr<Server>(new Server(state));
    return R::ok(std::move(server));
}

result<void> Server::State::Start()
{
    auto state = shared_from_this();
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->stopping || state->started) {
            return Failure(ErrorCode::Closed, "Server already started or sealed");
        }
        std::vector<net::Address> addresses;
        if (!g_scheduler->IsInitialized() || state->acceptor->LocalAddresses(addresses) || addresses.empty()) {
            return Failure(
                ErrorCode::InvalidContext, "Server::Start requires a bound acceptor and initialized scheduler");
        }
        state->started = true;
    }
    try {
        if (auto lease = state->AcquireTaskLease()) {
            bool registered = false;
            // NOLINTNEXTLINE(coroutine-sugar) -- 请求任务需显式 128 KiB 栈；公开宏无指定栈大小的形态
            g_scheduler->RegistCoroutineTask(
                128 * 1024,
                [lease = std::move(lease), state] {
                    [[maybe_unused]] TaskMark mark{state};
                    try {
                        bbt_co_await state->Accept();
                    } catch (...) {
                        state->Stop(false);
                    }
                },
                registered);
            if (registered) {
                return result<void>::ok();
            }
        }
    } catch (...) {
    }
    state->Stop(false);
    return Failure(ErrorCode::RuntimeUnavailable, "accept task registration failed");
}

void Server::State::StopAccepting() noexcept
{
    Stop(false);
}

bbt_co_async result<void> Server::State::Shutdown(bbt::co::Deadline deadline, const std::optional<Error>& reason)
{
    if (deadline == bbt::co::Deadline::max()) {
        return Failure(ErrorCode::InvalidArgument, "Server::Shutdown requires a finite deadline");
    }
    if (!bbt::co::IsInCoroutineContext()) {
        return Failure(ErrorCode::InvalidContext, "Server::Shutdown requires coroutine context");
    }
    const auto self = bbt::co::GetLocalCoroutineId();
    {
        std::lock_guard<std::mutex> lock(mutex);

        /**
         * 自等待拒绝先于任何封口副作用：handler/session 任务不能等自己结算。
         */
        if (self != 0 && admitted_tasks.count(self) != 0) {
            return Failure(
                ErrorCode::InvalidContext, "Server::Shutdown rejected from an admitted handler/session task");
        }
    }
    const auto cause = bbt::infra::detail::SettleCloseError(reason, "http server: closed by owner");
    const bool already_closing = Stop(false, &cause);
    std::unique_lock<std::mutex> lock(mutex);
    for (;;) {

        /**
         * A new Shutdown after Close still waits for outstanding tasks to settle.
         */
        if (closing && !already_closing) {
            return result<void>::err(*close_reason);
        }
        if (tasks == 0 && inflight == 0) {
            break;
        }
        if (Clock::now() >= deadline) {
            return Failure(ErrorCode::TimedOut, "Server::Shutdown deadline expired");
        }
        lock.unlock();
        auto waited = bbt::infra::detail::WaitCloseSlice(close_signal, bbt::infra::detail::NextCloseSlice(deadline));
        if (!waited) {
            return result<void>::err(waited.error());
        }
        lock.lock();
    }
    Sweep();
    return result<void>::ok();
}

void Server::State::BeginClose(Error reason) noexcept
{
    try {
        Stop(true, &reason);
    } catch (...) {

        /**
         * noexcept 契约：closing/close_reason 已在 Stop 的锁内先行写定，
         * 取消源时的分配失败不放大为 terminate。
         */
    }
}

std::optional<Error> Server::State::CloseReason() const noexcept
{
    std::lock_guard<std::mutex> lock(mutex);
    return close_reason;
}

ServerStats Server::State::Stats() noexcept
{
    std::lock_guard<std::mutex> lock(mutex);
    Sweep();
    ServerStats stats;
    stats.accepted = accepted;
    stats.requests = requests;
    stats.sessions = sessions.size();
    stats.inflight = inflight;
    stats.tasks = tasks;
    stats.max_connections = options.limits.max_connections;
    stats.max_inflight = options.limits.max_inflight;
    stats.requests_completed_total = requests_completed_total;
    stats.requests_failed_total = requests_failed_total;
    stats.requests_rejected_total = requests_rejected_total;
    stats.requests_abandoned_total = requests_abandoned_total;
    stats.streaming_completed_total = streaming_completed_total;
    for (const auto& session : sessions) {
        if (session->task_done || session->connection->IsClosed()) {
            ++stats.retiring;
        }
        for (const auto& record : session->queue) {
            if (record->streaming && !record->settled && !record->abandoned) {
                ++stats.streaming_active;
            }
        }
    }
    stats.closed = closing;
    stats.accepting = started && !stopping;
    return stats;
}

void Server::State::TaskLease::CountLocked(
    std::shared_ptr<State> state,
    std::shared_ptr<Session> session,
    bool session_life)
{
    ++state->tasks;
    m_state = std::move(state);
    m_session = std::move(session);
    m_session_life = session_life;
    if (m_session_life) {
        ++m_session->live_tasks;
    }
}

Server::State::TaskLease::~TaskLease()
{
    static_assert(!bbt::co::HasCoDomainRestriction_v<Server::State>);
    static_assert(!bbt::co::HasCoDomainRestriction_v<Server::State::TaskLease>);
    if (!m_state) {
        return;
    }
    std::lock_guard<std::mutex> lock(m_state->mutex);
    if (m_session_life && m_session) {
        if (m_session->live_tasks > 0) {
            --m_session->live_tasks;
        }
        m_state->UpdateTaskDoneLocked(m_session);
    }
    if (m_state->tasks > 0) {
        --m_state->tasks;
    }
    m_state->NotifyLocked();
}

Server::State::TaskMark::TaskMark(std::shared_ptr<State> target) :
    m_state(std::move(target))
{
    m_id = bbt::co::GetLocalCoroutineId();
    if (m_id != 0) {
        std::lock_guard<std::mutex> lock(m_state->mutex);
        m_state->admitted_tasks.insert(m_id);
    }
}

Server::State::TaskMark::~TaskMark()
{
    if (m_id != 0) {
        std::lock_guard<std::mutex> lock(m_state->mutex);
        m_state->admitted_tasks.erase(m_id);
    }
}

/**
 * 状态变化后统一唤醒 native/Co 关闭等待者，以及每个连接的 reader/writer。
 */
void Server::State::NotifyLocked() noexcept
{
    if (close_signal) {
        close_signal->Notify();
    }
    for (const auto& session : sessions) {
        if (session->reader_wait) {
            session->reader_wait->Notify();
        }
        if (session->writer_wait) {
            session->writer_wait->Notify();
        }
    }
}

void Server::State::Sweep()
{
    sessions.erase(
        std::remove_if(sessions.begin(), sessions.end(), [](const auto& session) { return session->task_done; }),
        sessions.end());
}

void Server::State::UpdateTaskDoneLocked(const std::shared_ptr<Session>& session)
{
    if (session->reader_done && session->writer_done && session->live_tasks == 0) {
        session->task_done = true;
    }
}

/**
 * 统一任务登记：Stopping 后不再预约；登记失败由 TaskLease 回滚计数，
 * 调用方负责补齐 session 的 reader_done/writer_done 责任。
 */
std::shared_ptr<Server::State::TaskLease> Server::State::AcquireTaskLease(
    std::shared_ptr<Session> session,
    bool session_life,
    bool allow_stopping)
{

    /* 统计前置窗口：测试可在锁外、计数与停止检查之前插入确定性屏障。 */
    std::function<void()> barrier;
    {
        std::lock_guard<std::mutex> lock(mutex);
        barrier = std::move(register_barrier);
        register_barrier = nullptr;
    }
    if (barrier) {
        barrier();
    }
    auto lease = std::make_shared<TaskLease>();
    {
        std::lock_guard<std::mutex> lock(mutex);

        /**
         * 已接纳的请求任务允许在 Graceful 封口后登记：它们是排空责任的一部分；
         * 新连接/新请求仍由 stopping 拒绝。
         */
        if (stopping && !allow_stopping) {
            return nullptr;
        }
        if (std::exchange(fail_next_task, false)) {

            /**
             * 未计数，lease 无回滚责任
             */
            return nullptr;
        }
        lease->CountLocked(shared_from_this(), std::move(session), session_life);
    }
    return lease;
}

/**
 * 每连接两个独立任务：reader 只读/解析/预约，writer 只按序写。
 */
bool Server::State::StartSession(const std::shared_ptr<Session>& session)
{
    bool reader_started = false;
    try {
        if (auto lease = AcquireTaskLease(session, true)) {
            // NOLINTNEXTLINE(coroutine-sugar) -- 请求任务需显式 128 KiB 栈；公开宏无指定栈大小的形态
            g_scheduler->RegistCoroutineTask(
                128 * 1024,
                [lease = std::move(lease), state = shared_from_this(), session] {
                    [[maybe_unused]] TaskMark mark{state};
                    try {
                        bbt_co_await state->ReaderLoop(session);
                    } catch (...) {
                        state->AbandonSession(session);
                    }
                    state->ReaderExit(session);
                },
                reader_started);
        }
    } catch (...) {
        reader_started = false;
    }
    if (!reader_started) {
        ReaderExit(session);
        WriterExit(session);
        AbandonSession(session);
        return false;
    }
    bool writer_started = false;
    try {
        if (auto lease = AcquireTaskLease(session, true)) {
            // NOLINTNEXTLINE(coroutine-sugar) -- 请求任务需显式 128 KiB 栈；公开宏无指定栈大小的形态
            g_scheduler->RegistCoroutineTask(
                128 * 1024,
                [lease = std::move(lease), state = shared_from_this(), session] {
                    [[maybe_unused]] TaskMark mark{state};
                    try {
                        bbt_co_await state->WriterLoop(session);
                    } catch (...) {
                        state->AbandonSession(session);
                    }
                    state->WriterExit(session);
                },
                writer_started);
        }
    } catch (...) {
        writer_started = false;
    }
    if (!writer_started) {

        /**
         * reader 已在跑：封连接让它退出；writer 责任在此显式补齐。
         */
        WriterExit(session);
        AbandonSession(session);
        return false;
    }
    return true;
}

void Server::State::ReaderExit(const std::shared_ptr<Session>& session)
{
    std::lock_guard<std::mutex> lock(mutex);
    session->reader_done = true;
    UpdateTaskDoneLocked(session);
    NotifyLocked();
}

void Server::State::WriterExit(const std::shared_ptr<Session>& session)
{
    std::lock_guard<std::mutex> lock(mutex);
    session->writer_done = true;
    UpdateTaskDoneLocked(session);
    NotifyLocked();
}

bbt_co_async void Server::State::Accept()
{
    for (;;) {
        bool full;
        {
            std::lock_guard<std::mutex> lock(mutex);
            Sweep();
            if (stopping) {
                return;
            }
            full = sessions.size() >= options.limits.max_connections;
        }
        if (full) {
            bbt_co_await bbtco_sleep(5);
            continue;
        }

        /* 在取得连接前准备物理记账槽；接纳后不再首次分配责任记录。 */
        auto session = std::make_shared<Session>();
        auto [accept_error, connection] = acceptor->Accept();
        if (accept_error) {
            if (accept_error == std::errc::protocol_error || accept_error == std::errc::timed_out) {
                continue;
            }
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (stopping)
                    return;
            }
            Stop(false);
            return;
        }
        session->connection = std::move(connection);

        {
            std::lock_guard<std::mutex> lock(mutex);
            ++accepted;

            /**
             * 唯一 accept 生产者：物理额度未回收不重用
             */
            sessions.push_back(session);
            if (stopping) {
                (void)session->connection->Close();
                session->reader_done = true;
                session->writer_done = true;
                session->task_done = true;
                return;
            }
        }
        try {
            StartSession(session);
        } catch (...) {
            AbandonSession(session);
        }
        bbtco_yield;
    }
}

/**
 * 读取/解析新请求前的接纳门：连接内待处理槽与全局 inflight 共用同一预算
 * （一个已接纳请求恰好占一个名额）。名额不足时暂停读 socket 与解析，内核
 * 缓冲形成背压，不丢已读字节、也不越过额度继续解析。
 */
bbt_co_async bool Server::State::WaitAdmission(const std::shared_ptr<Session>& session, bbt::co::Deadline deadline)
{
    for (;;) {
        if (const auto gate = detail::CheckCall(deadline)) {
            if (gate != std::errc::timed_out) {
                AbandonSession(session);
            }
            return false;
        }
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (stopping || session->closed || session->no_more_requests) {
                return false;
            }
            if (inflight < options.limits.max_inflight) {
                return true;
            }
        }
        if (!bbt_co_await WaitSession(session->reader_wait, deadline, [&] {
                return stopping || session->closed || session->no_more_requests
                       || inflight < options.limits.max_inflight;
            })) {
            AbandonSession(session);
            return false;
        }
    }
}

/**
 * 未接纳请求超时不撤销已接纳序号。reader 是唯一入队者；它退出后，
 * ReaderExit 唤醒 writer 排空队列。没有回复责任的连接立即关闭。
 */
void Server::State::FinishUnadmittedRequest(const std::shared_ptr<Session>& session)
{
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (session->closed || (!closing && (stopping || !session->queue.empty()))) {
            return;
        }
    }
    AbandonSession(session);
}

/**
 * 连接级 reader：唯一解析者、唯一序号分配者。名额不足时暂停读取；封口后
 * 停止接纳但不抢写，writer 仍负责已接纳序号。
 */
bbt_co_async void Server::State::ReaderLoop(const std::shared_ptr<Session>& session)
{
    std::string pending;
    for (;;) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (session->closed || stopping || session->no_more_requests) {
                return;
            }
        }
        const auto deadline = Clock::now() + options.limits.incoming_timeout;
        if (!bbt_co_await WaitAdmission(session, deadline)) {
            FinishUnadmittedRequest(session);
            return;
        }
        wire::request_parser<wire::string_body> parser;
        parser.header_limit(static_cast<std::uint32_t>(options.limits.max_header_bytes));
        parser.body_limit(options.limits.max_body_bytes);
        std::size_t head_cursor = 0;
        auto head_scan = HeadScan::Incomplete;
        bool checked_header = false;

        /* 已向本条请求的 parser 交付过字节 */
        bool started = false;
        for (;;) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (session->closed || stopping) {
                    return;
                }
            }
            if (const auto gate = detail::CheckCall(deadline)) {
                if (gate == std::errc::timed_out) {
                    FinishUnadmittedRequest(session);
                } else {
                    AbandonSession(session);
                }
                return;
            }
            if (!pending.empty() && head_scan == HeadScan::Incomplete) {
                head_scan = ScanRequestHead(pending, options.limits.max_header_bytes, head_cursor);
                if (head_scan == HeadScan::ObsFold) {
                    std::lock_guard<std::mutex> lock(mutex);
                    if (!stopping && !session->closed) {
                        session->bad_request_deadline = deadline;
                    }
                    return;
                }
                if (head_scan == HeadScan::TooLarge) {
                    AbandonSession(session);
                    return;
                }
            }
            if (!pending.empty() && head_scan == HeadScan::Complete) {
                boost::system::error_code error;
                const auto consumed = parser.put(boost::asio::buffer(pending), error);
                pending.erase(0, consumed);
                started = started || consumed != 0;
                if (error && error != wire::error::need_more) {
                    AbandonSession(session);
                    return;
                }
                if (parser.is_header_done() && !checked_header) {

                    /**
                     * eager=false 先停在 header：Expect 必须在等待 body 前拒绝。
                     */
                    if (!ValidRequestHead(parser.get(), options.max_target_bytes)) {
                        AbandonSession(session);
                        return;
                    }
                    checked_header = true;
                    parser.eager(true);
                }
                if (parser.is_done()) {
                    break;
                }
                if (consumed) {
                    bbtco_yield;
                    continue;
                }
            }
            auto [read_data, read_error] = session->connection->CoRead({deadline});
            if (bool(read_error)) {
                if (read_error == std::errc::timed_out) {
                    const auto status = session->connection->Status();
                    if (!status.closed && !status.read_error) {
                        FinishUnadmittedRequest(session);
                        return;
                    }
                }
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    if (session->closed) {
                        return;
                    }
                }

                /**
                 * 干净 EOF：本条请求尚未开始，已接纳序号交给 writer 排空后
                 * 关连接；半包 EOF/读错误才是帧损坏，整条连接明确放弃。
                 */
                if (read_error == net::NetErrc::Eof && !started && pending.empty()) {
                    return;
                }
                AbandonSession(session);
                return;
            }
            read_data.AppendTo(pending);
            bbtco_yield;
        }
        if (!ValidRequestHead(parser.get(), options.max_target_bytes)) {
            AbandonSession(session);
            return;
        }
        auto message = parser.release();
        IncomingRequest request;
        request.method = std::string(message.method_string());
        request.target = std::string(message.target());
        request.body = std::move(message.body());
        for (const auto& field : message) {
            request.headers.emplace_back(std::string(field.name_string()), std::string(field.value()));
        }

        /*
         * 解析完成后再占名额：已读字节留在本 reader 的 pending 里，不会因
         * 其它连接抢占额度而丢失，也不会把「正在读」误算成已授权请求。
         */
        std::shared_ptr<RequestRecord> record;
        for (;;) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (session->closed || stopping) {
                    ++requests_rejected_total;
                    return;
                }
                if (inflight < options.limits.max_inflight && Clock::now() < deadline) {
                    record = std::make_shared<RequestRecord>();
                    record->seq = session->next_seq++;
                    record->deadline = deadline;
                    record->head = message.method() == wire::verb::head;
                    record->keep_alive = message.keep_alive();
                    session->queue.push_back(record);
                    ++inflight;
                    ++requests;
                    if (!record->keep_alive) {
                        session->no_more_requests = true;
                    }
                    break;
                }
            }
            if (!bbt_co_await WaitAdmission(session, deadline)) {
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    ++requests_rejected_total;
                }
                FinishUnadmittedRequest(session);
                return;
            }
        }
        if (!Dispatch(session, record, std::move(request))) {
            AbandonSession(session);
            return;
        }

        /**
         * hot pipeline 每请求让出，不允许缓存命中无限占 worker
         */
        bbtco_yield;
    }
}

bool Server::State::Dispatch(
    const std::shared_ptr<Session>& session,
    const std::shared_ptr<RequestRecord>& record,
    IncomingRequest request)
{
    auto state = shared_from_this();
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        record->handler_active = true;
    }

    /**
     * handler 协程退出责任：放弃/关闭后由它补结算 inflight，保证额度不早于
     * 真实执行中的 handler 归还。放在任务体内而不是捕获列表里，避免
     * std::function 复制临时闭包时提前触发析构结算。
     */
    class HandlerExitGuard {
    public:
        HandlerExitGuard(
            std::shared_ptr<State> state,
            std::shared_ptr<Session> session,
            std::shared_ptr<RequestRecord> record) :
            state(std::move(state)),
            session(std::move(session)),
            record(std::move(record))
        {
        }

        HandlerExitGuard(const HandlerExitGuard&) = delete;
        HandlerExitGuard& operator=(const HandlerExitGuard&) = delete;

        ~HandlerExitGuard() { state->HandlerExit(session, record); }

    private:
        std::shared_ptr<State> state;
        std::shared_ptr<Session> session;
        std::shared_ptr<RequestRecord> record;
    };

    bool registered = false;
    try {
        if (auto lease = AcquireTaskLease(session, false, true)) {
            // NOLINTNEXTLINE(coroutine-sugar) -- 请求任务需显式 128 KiB 栈；公开宏无指定栈大小的形态
            g_scheduler->RegistCoroutineTask(
                128 * 1024,
                [lease = std::move(lease), state, session, record, request = std::move(request)]() mutable {
                    [[maybe_unused]] TaskMark mark{state};
                    try {
                        [[maybe_unused]] HandlerExitGuard exit_guard{state, session, record};
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
                        if (diagnostic_detail::CaptureEnabled()) {
                            std::lock_guard<std::mutex> lock(state->mutex);
                            if (!record->settled) {
                                record->diag = diagnostic_detail::RelationScope{
                                    diagnostic_detail::RecordRelationBegin(
                                        diagnostic_detail::RelationKind::HttpServerAttempt,
                                        diagnostic_detail::RelationPhase::Handling,
                                        0,
                                        0,
                                        diagnostic_detail::NextAttemptId(),
                                        bbt::co::GetLocalCoroutineId(),
                                        0,
                                        0,
                                        false,
                                        "attempt"),
                                    diagnostic_detail::RelationPhase::Retired};
                            }
                        }
#endif
                        Response response;
                        std::shared_ptr<ResponseBody> source;
                        bool produced = false;
                        try {
                            if (state->streaming_handler) {
                                auto reply = state->streaming_handler({record->deadline, {}}, std::move(request));
                                if (reply) {
                                    if (auto* buffered = std::get_if<Response>(&reply.value())) {
                                        response = std::move(*buffered);
                                        produced = true;
                                    } else {
                                        source = std::get<std::shared_ptr<ResponseBody>>(std::move(reply.value()));
                                        produced = source != nullptr;
                                    }
                                }
                            } else {
                                auto result = state->handler({record->deadline, {}}, std::move(request));

                                /**
                                 * handler 错误隔离为 500，仍算一个响应；异常同样落地为 500。
                                 */
                                response = result ? std::move(result.value()) : Response{500, {}, {}};
                                produced = true;
                            }
                        } catch (...) {
                            produced = false;
                        }
                        if (!produced) {
                            response = Response{500, {}, {}};
                            source.reset();
                        }
                        state->Publish(session, record, std::move(response), std::move(source));
                    } catch (...) {
                        state->AbandonSession(session);
                    }
                },
                registered);
        }
    } catch (...) {
        registered = false;
    }
    if (!registered) {

        /**
         * 任务未登记（闭包已销毁、body 不会执行）：撤销存活标记，让调用方
         * 的放弃路径按普通已结序号处理。
         */
        std::lock_guard<std::mutex> lock(state->mutex);
        record->handler_active = false;
    }
    return registered;
}

/**
 * 结果发布：只登记拥有型结果并唤醒 writer；inflight 不在这里减。
 */
void Server::State::Publish(
    const std::shared_ptr<Session>& session,
    const std::shared_ptr<RequestRecord>& record,
    Response response,
    std::shared_ptr<ResponseBody> source)
{

    /**
     * 字节界在发布入队前校验：超限结果不得进入队列（丢弃该结果并按协议放弃
     * 连接），不能只靠队首写出时的检查——后序超大响应会让队列无界增长。
     */
    if (!source && ResponseExceedsLimits(response, options)) {
        AbandonSession(session);
        return;
    }
    bool cancel_now = false;
    {
        std::lock_guard<std::mutex> lock(mutex);
        record->response = std::move(response);
        record->source = source;
        record->complete = true;
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        if (!record->abandoned && !session->closed) {
            record->diag.Update(diagnostic_detail::RelationPhase::Replying, bbt::co::GetLocalCoroutineId());
        }
#endif
        if (record->abandoned || session->closed) {
            if (source && !record->source_cancelled) {
                record->source_cancelled = true;
                cancel_now = true;
            }
        }
        NotifyLocked();
    }
    if (cancel_now) {
        source->Cancel();
    }
}

/**
 * 受管协程里的单次分片等待。判定谓词由调用方在锁内复查，分片只负责让出
 * worker 并保证 50ms 内重新观察 stopping/deadline。
 */
bbt_co_async bool Server::State::WaitSession(
    const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter,
    bbt::co::Deadline deadline,
    const std::function<bool()>& ready_locked)
{
    using bbt::co::WaitStatus;
    if (!waiter) {
        return false;
    }
    const auto status = waiter->WaitWithCallback(
        {bbt::infra::detail::NextCloseSlice(deadline)},
        [&] {
            std::lock_guard<std::mutex> lock(mutex);
            if (ready_locked()) {
                waiter->Notify();
            }
            return true;
        },
        nullptr);
    switch (status) {
    case WaitStatus::Completed:
    case WaitStatus::TimedOut:
        return true;
    case WaitStatus::AlreadyWaiting:
        bbt_co_await bbtco_sleep(5);
        return true;
    case WaitStatus::Cancelled:
    case WaitStatus::InvalidContext:
    case WaitStatus::RuntimeUnavailable:
        return false;
    }
    return false;
}

/**
 * 单顺序 writer：唯一写 socket、唯一拉取 ResponseBody 的角色。前序未完成时
 * 后续完成记录只在 queue 等待，不抢写。
 */
bbt_co_async void Server::State::WriterLoop(const std::shared_ptr<Session>& session)
{
    for (;;) {
        std::shared_ptr<RequestRecord> record;
        std::optional<bbt::co::Deadline> bad_request_deadline;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (session->closed) {
                return;
            }
            if (session->queue.empty()) {
                if (session->reader_done) {
                    bad_request_deadline = session->bad_request_deadline;
                    if (!bad_request_deadline) {
                        CloseSessionLocked(session);
                        NotifyLocked();
                        return;
                    }
                }
            } else {
                record = session->queue.front();
            }
        }
        if (bad_request_deadline) {
            (void)bbt_co_await Write(
                session,
                "HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                *bad_request_deadline,
                options.write_timeout);
            AbandonSession(session);
            return;
        }
        if (!record) {
            if (!bbt_co_await WaitSession(session->writer_wait, Clock::now() + 50ms, [&] {
                    return session->closed || !session->queue.empty() || session->reader_done;
                })) {
                AbandonSession(session);
                return;
            }
            continue;
        }
        bool ready = false;
        bool wait_more = false;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (session->closed) {
                return;
            }
            if (!record->abandoned && !closing) {
                if (record->complete) {

                    /**
                     * 已完成但已过请求总期限：迟到结果不写，整条连接明确放弃。
                     */
                    ready = Clock::now() < record->deadline;
                } else {
                    wait_more = Clock::now() < record->deadline;
                }
            }
        }
        if (!ready) {
            if (wait_more) {
                if (!bbt_co_await WaitSession(session->writer_wait, Clock::now() + 50ms, [&] {
                        return session->closed || closing || record->abandoned || record->complete;
                    })) {
                    AbandonSession(session);
                    return;
                }
                continue;
            }

            /**
             * 队首未完成且已过期限/已放弃：后续序号全部明确失败，不无限等待。
             */
            AbandonSession(session);
            return;
        }
        const bool served = bbt_co_await WriteRecord(session, record);
        std::vector<std::shared_ptr<ResponseBody>> cancels;
        bool close_after = false;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (!record->abandoned && !record->settled) {

                /**
                 * 已在放弃路径统计的序号不再计入成功/失败；这里唯一区分写终态。
                 */
                if (served) {
                    ++requests_completed_total;
                    if (record->streaming) {
                        ++streaming_completed_total;
                    }
                } else {
                    ++requests_failed_total;
                }
            }
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            record->diag.End(
                served ? diagnostic_detail::RelationPhase::Completed : diagnostic_detail::RelationPhase::Retired);
#endif
            SettleLocked(record);
            record->source.reset();
            auto it = std::find(session->queue.begin(), session->queue.end(), record);
            if (it != session->queue.end()) {
                session->queue.erase(it);
            }
            close_after = !served || !record->keep_alive || (stopping && session->queue.empty());
            if (close_after) {
                AbandonSessionLocked(session, cancels);
            }
            NotifyLocked();
        }
        for (const auto& source : cancels) {
            source->Cancel();
        }
        if (close_after) {
            return;
        }
    }
}

bbt_co_async bool Server::State::WriteRecord(
    const std::shared_ptr<Session>& session,
    const std::shared_ptr<RequestRecord>& record)
{
    bool keep_alive = false;
    {
        std::lock_guard<std::mutex> lock(mutex);
        keep_alive = record->keep_alive && !session->closed;

        /**
         * 封口后仍要把全部已接纳序号写完；只有最后一条才宣告关闭，
         * 前序响应继续 keep-alive，避免客户端把后续 pipeline 回复当成非法。
         */
        if (stopping && session->queue.size() == 1) {
            keep_alive = false;
        }
    }
    if (detail::CheckCall(record->deadline)) {
        return false;
    }
    if (!record->source) {
        auto bytes = SerializeResponse(std::move(record->response), record->head, keep_alive, options);
        if (!bytes) {
            return false;
        }
        return bbt_co_await Write(session, bytes.value(), record->deadline, options.write_timeout);
    }
    return bbt_co_await WriteStream(session, record, keep_alive);
}

bbt_co_async bool Server::State::Write(
    const std::shared_ptr<Session>& session,
    const std::string& bytes,
    bbt::co::Deadline deadline,
    std::chrono::milliseconds per_write)
{
    deadline = std::min(deadline, Clock::now() + per_write);
    std::size_t offset = 0;
    std::size_t chunk = 16 * 1024;
    while (offset < bytes.size()) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (closing || session->closed) {
                return false;
            }
        }
        if (detail::CheckCall(deadline)) {
            return false;
        }
        const auto count = std::min(chunk, bytes.size() - offset);
        const auto [sent, error] = session->connection->CoWrite(bytes.substr(offset, count), {deadline});

        /**
         * 已发字节为零时可安全重试；有界减半探到 net 可接纳上限。
         * 不在已接纳/可能发送的路径重试，也不假设传输层默认写额度。
         */
        if (error == std::errc::no_buffer_space && sent == 0 && count > 1) {
            chunk = count / 2;
            continue;
        }
        if (error || sent != count) {
            return false;
        }
        offset += count;
        bbtco_yield;
    }
    return true;
}

/**
 * commit 后改用独立的流总期限；每次写再受 stream_write_timeout 限制。
 * commit 后源错误、超时或连接关闭时取消源，不尝试补写终止块。
 */
bbt_co_async bool Server::State::WriteStream(
    const std::shared_ptr<Session>& session,
    const std::shared_ptr<RequestRecord>& record,
    bool keep_alive)
{
    bool cancel_now = false;
    {
        std::lock_guard<std::mutex> lock(mutex);

        /**
         * Close 可能已过 Stop() 的取消收集（注册前窗口）：补一次登记检查，
         * 与 Stop() 的「source 非空则取消」合起来保证恰好一次。
         */
        if ((closing || session->closed) && !record->source_cancelled) {
            record->source_cancelled = true;
            cancel_now = true;
        }
    }
    if (cancel_now) {
        record->source->Cancel();
        return false;
    }
    auto started = result<StreamStart>::err(MakeError(ErrorCode::InternalError, "stream start failed"));
    try {
        started = bbt_co_await record->source->Start({record->deadline});
    } catch (...) {
    }
    if (!started) {

        /* 头提交前失败：经正常错误响应路径（500），不当作流错误。 */
        auto bytes = SerializeResponse({500, {}, {}}, record->head, keep_alive, options);
        return bytes && bbt_co_await Write(session, bytes.value(), record->deadline, options.write_timeout);
    }
    StreamStart& start = started.value();
    if (start.mode == StreamStart::Mode::Buffered) {
        Response response{start.status_code, std::move(start.headers), std::move(start.body)};
        auto bytes = SerializeResponse(std::move(response), record->head, keep_alive, options);
        if (!bytes) {
            CancelSource(record);
            return false;
        }
        if (!bbt_co_await Write(session, bytes.value(), record->deadline, options.write_timeout)) {
            CancelSource(record);
            return false;
        }
        return true;
    }
    auto head_bytes = SerializeResponseHead(start.status_code, start.headers, record->head, true, keep_alive, options);
    if (!head_bytes) {
        CancelSource(record);
        return false;
    }

    /**
     * commit：头发出后进入 Streaming；流期限从此时起算。
     */
    if (!bbt_co_await Write(session, head_bytes.value(), record->deadline, options.write_timeout)) {
        CancelSource(record);
        return false;
    }
    {
        std::lock_guard<std::mutex> lock(mutex);
        record->streaming = true;
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        record->diag.Update(diagnostic_detail::RelationPhase::Streaming, bbt::co::GetLocalCoroutineId());
#endif
    }
    const auto stream_deadline = Clock::now() + streaming.max_stream_lifetime;
    if (!bbt_co_await WriteStreamChunk(session, start.first_chunk, stream_deadline)) {
        CancelSource(record);
        return false;
    }
    while (!detail::CheckCall(stream_deadline)) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (session->closed) {
                break;
            }
        }
        auto next = result<std::optional<std::string>>::err(MakeError(ErrorCode::InternalError, "stream next failed"));
        try {
            next = bbt_co_await record->source->Next({stream_deadline});
        } catch (...) {
        }

        /**
         * commit 后源错误：取消源、关连接
         */
        if (!next) {
            CancelSource(record);
            return false;
        }

        /**
         * EOF：0-chunk 收尾
         */
        if (!next.value()) {
            if (!bbt_co_await Write(session, "0\r\n\r\n", stream_deadline, streaming.stream_write_timeout)) {
                CancelSource(record);
                return false;
            }
            return true;
        }

        if (!bbt_co_await WriteStreamChunk(session, next.value().value(), stream_deadline)) {
            CancelSource(record);
            return false;
        }
    }
    CancelSource(record);
    return false;
}

bbt_co_async bool Server::State::WriteStreamChunk(
    const std::shared_ptr<Session>& session,
    std::string_view data,
    bbt::co::Deadline deadline)
{
    if (data.empty()) {
        bbtco_yield;
        return true;
    }
    if (data.size() > streaming.max_chunk_bytes) {
        return false;
    }
    const auto wire = EncodeChunk(data);
    return bbt_co_await Write(session, wire, deadline, streaming.stream_write_timeout);
}

void Server::State::CancelSource(const std::shared_ptr<RequestRecord>& record)
{
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (record->source_cancelled) {
            return;
        }
        record->source_cancelled = true;
    }
    record->source->Cancel();
}

/**
 * inflight 的唯一减点：回复写终态、明确放弃（handler 已退出）或
 * Close(Immediate)（handler 已退出）才结算；handler 返回与任务对象销毁
 * 都不单独减，仍在执行的 handler 继续持有额度直到 HandlerExit。
 */
void Server::State::SettleLocked(const std::shared_ptr<RequestRecord>& record)
{
    if (record->settled) {
        return;
    }
    record->settled = true;
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    record->diag.End(diagnostic_detail::RelationPhase::Retired);
#endif
    if (inflight > 0) {
        --inflight;
    }
}

/**
 * 放弃整条连接时，仍在执行的 handler 持有名额直到 HandlerExit。
 * 锁内只登记待取消的流源；调用方解锁后再执行 Cancel，以免回调重入。
 */
void Server::State::AbandonSessionLocked(
    const std::shared_ptr<Session>& session,
    std::vector<std::shared_ptr<ResponseBody>>& cancels)
{
    CloseSessionLocked(session);
    for (const auto& record : session->queue) {
        if (!record->abandoned) {
            ++requests_abandoned_total;
        }
        record->abandoned = true;
        if (record->source && !record->source_cancelled) {
            record->source_cancelled = true;
            cancels.push_back(record->source);
        }
        if (!record->handler_active) {
            SettleLocked(record);
        }
    }
    session->queue.clear();
}

/**
 * handler 任务退出：清存活标记；若序号已被放弃/连接已关闭而其额度仍在，
 * 此时补结算。迟到结果已在 Publish 中按 abandoned/closed 丢弃，不触碰连接。
 */
void Server::State::HandlerExit(const std::shared_ptr<Session>& session, const std::shared_ptr<RequestRecord>& record)
{
    std::lock_guard<std::mutex> lock(mutex);
    record->handler_active = false;
    if ((record->abandoned || session->closed) && !record->settled) {

        /**
         * 未经 AbandonSessionLocked 登记的 closed-session 结算仍计入放弃，
         * 保证 requests_*_total 覆盖全部已接纳终态。
         */
        if (!record->abandoned) {
            ++requests_abandoned_total;
        }
        SettleLocked(record);
        NotifyLocked();
    }
}

/**
 * 放弃整条连接：所有未结算序号（含已完成未写）明确失败并唤醒，流源恰好
 * Cancel 一次；迟到结果只能释放自身，不再触碰连接。handler 协程仍存活的
 * 序号继续持有 inflight 名额，由 HandlerExit 在其退出时结算。
 */
void Server::State::AbandonSession(const std::shared_ptr<Session>& session)
{
    std::vector<std::shared_ptr<ResponseBody>> cancels;
    {
        std::lock_guard<std::mutex> lock(mutex);
        AbandonSessionLocked(session, cancels);
        NotifyLocked();
    }

    /**
     * Cancel 在锁外：实现可能挂起或回调，不能持锁调用未知代码。
     */
    for (const auto& source : cancels) {
        source->Cancel();
    }
}

void Server::State::CloseSessionLocked(const std::shared_ptr<Session>& session)
{
    session->no_more_requests = true;
    if (!session->closed) {
        session->closed = true;
        (void)session->connection->Close();
    }
}

bool Server::State::Stop(bool force, const Error* reason)
{
    std::vector<std::shared_ptr<ResponseBody>> cancels;
    bool already_closing;
    {
        std::lock_guard<std::mutex> lock(mutex);
        stopping = true;
        already_closing = closing;
        closing = closing || force;
        if (reason && !close_reason) {
            close_reason = *reason;
        }
        for (const auto& session : sessions) {
            if (force) {
                AbandonSessionLocked(session, cancels);
            } else if (session->queue.empty()) {

                /**
                 * 无已接纳责任的 idle/半包会话立即关闭；有责任的连接留给
                 * writer 按序写完，reader 读到封口后自行退出。
                 */
                CloseSessionLocked(session);
            } else {
                session->no_more_requests = true;
            }
        }
        NotifyLocked();
    }

    /**
     * Cancel 在锁外：实现可能挂起或回调，不能持锁调用未知代码。
     */
    for (const auto& source : cancels) {
        source->Cancel();
    }
    acceptor->Close();
    return already_closing;
}

bbt_co_domain_only void ServerTestAccess::FailNextTask(Server& server)
{
    std::lock_guard<std::mutex> lock(server.m_state->mutex);
    server.m_state->fail_next_task = true;
}

bbt_co_domain_only void ServerTestAccess::SetRegistrationBarrierOnce(Server& server, std::function<void()> barrier)
{
    std::lock_guard<std::mutex> lock(server.m_state->mutex);
    server.m_state->register_barrier = std::move(barrier);
}

// clang-format off
}
// clang-format on
