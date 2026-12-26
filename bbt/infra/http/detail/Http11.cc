#include <bbt/infra/http/detail/Http11.hpp>

#include <algorithm>
#include <exception>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/infra/net/NetError.hpp>
#include <bbt/infra/common/detail/CloseWait.hpp>

namespace bbt::infra::http {
namespace detail {
namespace {

using R = result<Http11Connection::ExchangeResult>;

/**
 * 底层分类经公共桥 NetToError；committed 是 HTTP 自身阶段事实
 * （请求字节已完整写出、回复丢失），桥无从知晓，按契约在此结算为
 * OutcomeUnknown。Cancelled 先于 committed 判定（与重构前一致：已提交后
 * 取消仍是取消而非未知结果）；未 committed 的确定失败直接用桥的基础分类。
 */
Error CallError(std::error_code cause, const char* message, bool committed)
{
    auto error = NetToError(cause, std::string("http client: ") + message);

    /**
     * committed 是阶段事实：无论错误码如何分类（含已提交后取消），调用方
     * 都需要 request_phase 判定非幂等请求能否机械重试——始终结算。
     */
    if (committed) {
        error.request_phase = RequestPhase::RequestCommitted;
    }
    if (error.code != ErrorCode::Cancelled && committed) {

        /**
         * Cancelled 保留错误码优先级（已提交后取消仍是取消而非未知结果），
         * 但不再吞相位事实。
         */
        error.code = ErrorCode::OutcomeUnknown;
    }
    return error;
}

Error ProtocolError(const std::string& message)
{
    auto error = MakeError(ErrorCode::ProtocolError, "http client: " + message);
    error.request_phase = RequestPhase::RequestCommitted;
    return error;
}

bbt::co::Deadline DeadlineAt(
    std::chrono::milliseconds phase,
    bbt::co::Deadline total,
    std::chrono::steady_clock::time_point now)
{

    /**
     * 先夹住可表示范围，避免调用方给超长毫秒档时溢出单调时钟。
     */
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(bbt::co::Deadline::max() - now);
    return phase >= remaining ? total : std::min(total, now + phase);
}

// clang-format off
}
// clang-format on

bbt::co::Deadline StageDeadline(std::chrono::milliseconds phase, bbt::co::Deadline total)
{
    return DeadlineAt(phase, total, std::chrono::steady_clock::now());
}

std::error_code CheckCall(bbt::co::Deadline deadline)
{
    if (!bbt::co::IsInCoroutineContext()) {
        return std::make_error_code(std::errc::operation_not_permitted);
    }
    if (bbt::infra::detail::IsCurrentCoroutineCancelRequested()) {
        return std::make_error_code(std::errc::operation_canceled);
    }
    if (std::chrono::steady_clock::now() >= deadline) {
        return std::make_error_code(std::errc::timed_out);
    }
    return {};
}

PhaseDeadlines ResolveDeadlines(
    const RequestOptions& options,
    const ClientOptions& defaults,
    bbt::co::Deadline total,
    std::chrono::steady_clock::time_point now)
{
    return {
        options.connect_timeout.value_or(defaults.connect_timeout),
        options.read_timeout.value_or(defaults.read_timeout),
        options.write_timeout.value_or(defaults.write_timeout),
        total,
        DeadlineAt(options.pool_timeout.value_or(defaults.pool_timeout), total, now)};
}

result<std::string> SerializeRequest(const ClientRequest& request, const std::string& target)
{
    try {
        boost::beast::http::request<boost::beast::http::string_body> message{
            boost::beast::http::verb::unknown, target, 11u};
        message.method_string(request.method);
        for (const auto& header : request.options.headers) {
            message.insert(header.first, header.second);
        }
        message.body() = request.body;
        message.prepare_payload();
        std::string bytes;
        StringSink sink(bytes);
        boost::system::error_code error;
        boost::beast::http::write(sink, message, error);
        if (error) {
            return result<std::string>::err(MakeError(ErrorCode::InvalidArgument, "http client: " + error.message()));
        }
        return result<std::string>::ok(std::move(bytes));
    } catch (const std::exception& error) {

        /**
         * Beast 的字段/方法验证会抛异常；此时尚未借用连接、没有网络副作用。
         */
        return result<std::string>::err(
            MakeError(ErrorCode::InvalidArgument, "http client: " + std::string(error.what())));
    }
}

bbt_co_async result<void> Http11Connection::WriteRequest(const std::string& bytes, bbt::co::Deadline deadline)
{
    std::size_t total_sent = 0;
    std::size_t chunk = 256 * 1024;
    std::error_code error;
    while (total_sent < bytes.size()) {
        if (const auto gate = CheckCall(deadline)) {
            if (total_sent == 0) {
                return result<void>::err(CallError(gate, "write rejected before submission", false));
            }
            error = gate;
            break;
        }
        const auto count = std::min(chunk, bytes.size() - total_sent);
        const auto [sent, cause] = bbt_co_await m_connection->CoWrite(bytes.substr(total_sent, count), {deadline});
        total_sent += sent;

        /**
         * 单次接纳上限可低于默认值；只有本次未发出任何字节才能缩块重试。
         */
        if (cause == std::errc::no_buffer_space && sent == 0 && count > 1) {
            chunk = count / 2;
            continue;
        }
        if (cause || sent != count) {
            error = cause;
            break;
        }
    }
    const bool committed = total_sent == bytes.size();
    if (!error && committed) {
        return result<void>::ok();
    }
    auto failure = CallError(error, "write did not complete", committed);
    if (!committed) {
        failure.request_phase = RequestPhase::Writing;
        if (total_sent > 0 && failure.code != ErrorCode::Cancelled) {
            failure.code = ErrorCode::OutcomeUnknown;
        }
    }
    return result<void>::err(std::move(failure));
}

result<Http11Connection::ExchangeResult> Http11Connection::ReadResponse(
    const ClientRequest& request,
    const PhaseDeadlines& deadlines)
{
    std::string pending;

    /**
     * HTTP/1.1 中间响应不交付给用户；有界拒绝无限 1xx 流。
     */
    for (unsigned interim = 0; interim <= 16; ++interim) {
        boost::beast::http::response_parser<boost::beast::http::string_body> parser;
        parser.body_limit(m_max_body_bytes);
        if (m_max_header_bytes) {
            parser.header_limit(*m_max_header_bytes);
        }
        parser.eager(true);
        parser.skip(request.method == "HEAD");
        while (!parser.is_done()) {
            if (const auto gate = CheckCall(deadlines.total)) {
                return R::err(CallError(gate, "response wait ended", true));
            }
            if (!pending.empty()) {
                boost::system::error_code error;
                const auto consumed = parser.put(boost::asio::buffer(pending), error);
                pending.erase(0, consumed);
                if (error && error != boost::beast::http::error::need_more) {
                    return R::err(ProtocolError("malformed response: " + error.message()));
                }
                if (parser.is_done()) {
                    break;
                }

                /**
                 * 有进展就先耗尽已有字节，不因任意次数上限等待永远不会到来的新包。
                 */
                if (consumed != 0) {
                    continue;
                }
            }
            if (const auto gate = CheckCall(deadlines.total)) {
                return R::err(CallError(gate, "response read rejected", true));
            }
            auto [read_data, read_error] =
                m_connection->CoRead({StageDeadline(deadlines.read_timeout, deadlines.total)});
            if (read_error == bbt::infra::net::make_error_code(bbt::infra::net::NetErrc::Eof)) {

                /**
                 * Beast put_eof 前置 got_some()：对端一个响应字节都没发就断开
                 * 时不能喂空 parser（会 abort）。请求已完整写出，回复丢失，按
                 * 未知结果交付（请求可能已生效）。
                 */
                const auto eof_error = net::make_error_code(net::NetErrc::Eof);
                if (!parser.got_some()) {
                    return R::err(CallError(eof_error, "peer closed without response", true));
                }
                boost::system::error_code eof;
                parser.put_eof(eof);
                if (eof || !parser.is_done()) {
                    return R::err(CallError(eof_error, "peer closed with incomplete response", true));
                }
                break;
            }
            if (bool(read_error)) {
                return R::err(CallError(read_error, "response read failed", true));
            }
            read_data.AppendTo(pending);
        }
        const auto status = parser.get().result_int();
        if (status == 101) {
            return R::err(ProtocolError("protocol upgrade unsupported"));
        }
        if (status >= 100 && status < 200) {
            continue;
        }
        ExchangeResult out;
        auto& message = parser.get();
        out.response.status_code = static_cast<int>(status);
        for (const auto& header : message) {
            out.response.headers.emplace_back(std::string(header.name_string()), std::string(header.value()));
        }
        out.response.body = std::move(message.body());

        /**
         * EOF 定界/尾随未消费数据绝不能回池污染下一请求。
         */
        out.keep_alive = parser.keep_alive() && !parser.need_eof() && pending.empty();
        return R::ok(std::move(out));
    }
    return R::err(ProtocolError("too many informational responses"));
}

bbt_co_async result<Http11Connection::ExchangeResult> Http11Connection::Exchange(
    const ClientRequest& request,
    const std::string& serialized,
    const PhaseDeadlines& deadlines)
{
    if (auto written = bbt_co_await WriteRequest(serialized, StageDeadline(deadlines.write_timeout, deadlines.total));
        !written) {
        return R::err(std::move(written.error()));
    }
    return ReadResponse(request, deadlines);
}

// clang-format off
}
// clang-format on

// clang-format off
}
// clang-format on
