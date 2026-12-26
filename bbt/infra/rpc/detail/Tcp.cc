#include <bbt/infra/rpc/detail/Tcp.hpp>
#include <bbt/infra/common/detail/CloseWait.hpp>
#include <bbt/infra/net/interface/IConnection.hpp>

#include <algorithm>

namespace bbt::infra::rpc {
namespace detail {

result<void> ParseTcpEndpoint(const std::string& endpoint, std::string& out_host, std::uint16_t& out_port)
{
    const auto invalid =
        result<void>::err(MakeError(ErrorCode::InvalidArgument, "rpc tcp: endpoint must be numeric-ip:port"));
    if (endpoint.empty() || endpoint.size() > 128) {
        return invalid;
    }
    std::string port;
    if (endpoint.front() == '[') {
        const auto close = endpoint.find(']');
        if (close == std::string::npos || close <= 1) {
            return invalid;
        }
        out_host = endpoint.substr(1, close - 1);
        if (close + 1 >= endpoint.size() || endpoint[close + 1] != ':') {
            return invalid;
        }
        port = endpoint.substr(close + 2);
    } else {
        const auto colon = endpoint.rfind(':');
        if (colon == std::string::npos) {
            return invalid;
        }

        /**
         * 未 bracket 的多冒号串不是合法 authority（裸 IPv6 必须 bracket）。
         */
        if (endpoint.find(':') != colon) {
            return invalid;
        }
        out_host = endpoint.substr(0, colon);
        port = endpoint.substr(colon + 1);
    }
    if (out_host.empty() || port.empty() || port.size() > 5) {
        return invalid;
    }
    unsigned number = 0;
    for (const unsigned char c : port) {
        if (c < '0' || c > '9') {
            return invalid;
        }
        number = number * 10 + (c - '0');
        if (number > 65535) {
            return invalid;
        }
    }
    if (number == 0) {
        return invalid;
    }

    /**
     * host 必须是数值 IP：Address::Ip 是唯一权威（不 DNS、不截断端口）。
     */
    std::error_code addr_error;
    const auto address = net::Address::Ip(out_host, 0, addr_error);
    if (addr_error || !address.Valid()) {
        return invalid;
    }
    out_port = static_cast<std::uint16_t>(number);
    return result<void>::ok();
}

Error TcpCallError(std::error_code cause, const char* message, bool committed)
{
    auto error = NetToError(cause, std::string("rpc tcp: ") + message);
    if (committed) {
        error.request_phase = RequestPhase::RequestCommitted;
        if (error.code != ErrorCode::Cancelled) {
            error.code = ErrorCode::OutcomeUnknown;
        }
    }
    return error;
}

result<void> WriteFrameBytes(
    net::IConnection& connection,
    std::string bytes,
    bbt::co::Deadline deadline,
    const char* message)
{

    /* 单 writer 等本块结算后再提交下一块，避免写队列容量限制整帧大小。 */
    constexpr std::size_t kWriteChunkBytes = 64 * 1024;
    const auto total = bytes.size();
    std::size_t total_sent = 0;
    std::error_code cause;
    do {
        const auto count = std::min(total - total_sent, kWriteChunkBytes);
        auto [sent, write_error] =
            connection.CoWrite(count == total ? std::move(bytes) : bytes.substr(total_sent, count), {deadline});
        total_sent += sent;
        cause = write_error;
        if (cause || sent != count || total_sent == total)
            break;

        /**
         * CoWrite 的快路径可能不等待；未提交的新块仍须遵守本帧的期限与取消。
         */
        if (bbt::infra::detail::IsCurrentCoroutineCancelRequested()) {
            cause = std::make_error_code(std::errc::operation_canceled);
        } else if (bbt::co::Deadline::clock::now() >= deadline) {
            cause = std::make_error_code(std::errc::timed_out);
        }
    } while (!cause);
    if (!cause && total_sent == total)
        return result<void>::ok();
    auto error = TcpCallError(cause, message, total_sent == total);
    if (!error.request_phase.has_value())
        error.request_phase = RequestPhase::Writing;
    if (total_sent > 0 && total_sent < total && error.code != ErrorCode::Cancelled) {
        error.code = ErrorCode::OutcomeUnknown;
    }
    return result<void>::err(std::move(error));
}

// clang-format off
}
// clang-format on
// clang-format off
}
// clang-format on
