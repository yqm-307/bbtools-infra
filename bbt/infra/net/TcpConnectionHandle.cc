#include <bbt/infra/net/TcpConnectionHandle.hpp>

#include <string>
#include <system_error>
#include <utility>

#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>

namespace bbt::infra::net {

TcpConnectionHandle::TcpConnectionHandle(std::shared_ptr<Connection> connection) noexcept :
    m_conn(std::move(connection))
{
}

std::error_code TcpConnectionHandle::TryRead(Buffer& out)
{
    return m_conn ? m_conn->TryRead(out) : make_error_code(NetErrc::Closed);
}

std::shared_ptr<Connection> TcpConnectionHandle::Raw() const noexcept
{
    return m_conn;
}

ConnectionStatus TcpConnectionHandle::Status() const
{
    ConnectionStatus status;
    status.valid = static_cast<bool>(m_conn);
    if (!status.valid) {
        return status;
    }
    status.readable_bytes = m_conn->ReadableBytes();
    status.read_eof = m_conn->ReadEof();
    status.read_error = m_conn->ReadError();
    status.closed = m_conn->Closed();
    status.close_reason = m_conn->CloseReason();
    status.released = m_conn->Released();

    /**
     * 写接纳状态真源采样
     */
    status.write = m_conn->WriteAcceptance();
    return status;
}

std::error_code TcpConnectionHandle::CoRead(Buffer& out, const bbt::coroutine::WaitOptions& options)
{
    return CoAccess::Read(m_conn, out, options);
}

std::error_code TcpConnectionHandle::AsyncWrite(std::string data)
{
    return m_conn ? m_conn->AsyncWrite(std::move(data)) : make_error_code(NetErrc::Closed);
}

std::tuple<std::size_t, std::error_code> TcpConnectionHandle::CoWrite(
    std::string data,
    const bbt::coroutine::WaitOptions& options)
{
    return CoAccess::Write(m_conn, std::move(data), options);
}

std::error_code TcpConnectionHandle::Close(const ConnectionCloseOptions& options, std::error_code reason)
{
    if (const auto error = CheckConnectionClose(options, reason))
        return error;
    auto connection = m_conn;
    if (!connection)
        return {};
    const auto intent = options.GetIntent();
    if (intent != ConnectionCloseOptions::Intent::Observe) {
        if (const auto error = connection->Close(options.RequestOptions(), reason))
            return error;
    }
    return intent == ConnectionCloseOptions::Intent::Request
               ? std::error_code{}
               : CoAccess::WaitClosed(std::move(connection), options.LogicalWait());
}

// clang-format off
}
// clang-format on
