#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/detail/SocketSystem.hpp>

#include <climits>
#include <utility>

namespace bbt::infra::net {
namespace {

using detail::SocketOption;
constexpr auto kInvalid = std::errc::invalid_argument;
constexpr auto kUnsupported = std::errc::operation_not_supported;

bool IsIp(AddressFamily family) noexcept
{
    return family == AddressFamily::IPv4 || family == AddressFamily::IPv6;
}

// clang-format off
}
// clang-format on

NativeSocket::NativeSocket(SocketHandle handle, AddressFamily family, SocketType type) noexcept :
    m_handle(handle),
    m_family(family),
    m_type(type)
{
}

NativeSocket::~NativeSocket()
{
    (void)Close();
}

NativeSocket::NativeSocket(NativeSocket&& other) noexcept :
    NativeSocket(other.Release(), other.m_family, other.m_type)
{
}

NativeSocket& NativeSocket::operator=(NativeSocket&& other) noexcept
{
    if (this != &other) {
        (void)Close();
        m_handle = other.Release();
        m_family = other.m_family;
        m_type = other.m_type;
    }
    return *this;
}

NativeSocket NativeSocket::Open(AddressFamily family, SocketType type, std::error_code& error) noexcept
{
    if ((!IsIp(family) && family != AddressFamily::Unix)
        || (type != SocketType::Stream && type != SocketType::Datagram)) {
        error = make_error_code(kInvalid);
        return {};
    }
    const auto handle = detail::OpenSocket(family, type, error);
    return error ? NativeSocket{} : NativeSocket(handle, family, type);
}

SocketHandle NativeSocket::Release() noexcept
{
    return std::exchange(m_handle, kInvalidSocketHandle);
}

std::error_code NativeSocket::Close() noexcept
{
    return detail::CloseSocket(Release());
}

NativeSocket NativeSocket::Dup(std::error_code& error) const noexcept
{
    const auto handle = detail::DuplicateSocket(m_handle, error);
    return error ? NativeSocket{} : NativeSocket(handle, m_family, m_type);
}

std::error_code NativeSocket::Bind(const Address& address) noexcept
{
    if (!address.Valid() || address.Family() != m_family)
        return make_error_code(kInvalid);
    return detail::BindSocket(m_handle, address);
}

std::error_code NativeSocket::Listen(int backlog) noexcept
{
    if (backlog <= 0)
        return make_error_code(kInvalid);
    if (m_type != SocketType::Stream)
        return make_error_code(kUnsupported);
    return detail::ListenSocket(m_handle, backlog);
}

NativeSocket NativeSocket::Accept(Address& peer, std::error_code& error) const noexcept
{
    const auto handle = detail::AcceptSocket(m_handle, peer, error);
    return error ? NativeSocket{} : NativeSocket(handle, m_family, m_type);
}

std::error_code NativeSocket::Connect(const Address& address) noexcept
{
    if (!address.Valid() || address.Family() != m_family)
        return make_error_code(kInvalid);
    return detail::ConnectSocket(m_handle, address);
}

std::error_code NativeSocket::PendingError() const noexcept
{
    return detail::PendingSocketError(m_handle);
}

Address NativeSocket::LocalAddress(std::error_code& error) const noexcept
{
    return detail::QuerySocketAddress(m_handle, false, error);
}

Address NativeSocket::RemoteAddress(std::error_code& error) const noexcept
{
    return detail::QuerySocketAddress(m_handle, true, error);
}

std::error_code NativeSocket::Shutdown(ShutdownDirection direction) noexcept
{
    return detail::ShutdownSocket(m_handle, direction);
}

IoResult NativeSocket::Send(const void* data, std::size_t size) noexcept
{
    return detail::SendBytes(m_handle, data, size);
}

IoResult NativeSocket::Receive(void* data, std::size_t size, ReceiveMode mode) noexcept
{
    if (m_type == SocketType::Datagram) {
        Address ignored;
        return ReceiveFrom(data, size, ignored, mode);
    }
    auto result = detail::ReceiveBytes(m_handle, data, size, mode);
    result.eof = !result.error && size != 0 && result.bytes == 0;
    return result;
}

IoResult NativeSocket::Sendv(const ConstBuffer* buffers, std::size_t count)
{
    return detail::SendBuffers(m_handle, buffers, count);
}

IoResult NativeSocket::SendTo(const void* data, std::size_t size, const Address& peer) noexcept
{
    if (m_type != SocketType::Datagram)
        return {0, make_error_code(kUnsupported)};
    if (!peer.Valid() || peer.Family() != m_family)
        return {0, make_error_code(kInvalid)};
    return detail::SendBytes(m_handle, data, size, &peer);
}

IoResult NativeSocket::ReceiveFrom(void* data, std::size_t size, Address& peer, ReceiveMode mode) noexcept
{
    if (m_type != SocketType::Datagram)
        return {0, make_error_code(kUnsupported)};
    return detail::ReceiveBytes(m_handle, data, size, mode, &peer);
}

bool NativeSocket::IsTcp() const noexcept
{
    return m_type == SocketType::Stream && IsIp(m_family);
}

std::error_code NativeSocket::SetReuseAddr(bool enabled) noexcept
{
    return detail::SetIntOption(m_handle, SocketOption::ReuseAddr, enabled);
}

std::error_code NativeSocket::SetReusePort(bool enabled) noexcept
{
    return IsIp(m_family) ? detail::SetIntOption(m_handle, SocketOption::ReusePort, enabled)
                          : make_error_code(kUnsupported);
}

std::error_code NativeSocket::SetIpv6Only(bool enabled) noexcept
{
    return m_family == AddressFamily::IPv6 ? detail::SetIntOption(m_handle, SocketOption::Ipv6Only, enabled)
                                           : make_error_code(kUnsupported);
}

std::error_code NativeSocket::SetNoDelay(bool enabled) noexcept
{
    return IsTcp() ? detail::SetIntOption(m_handle, SocketOption::NoDelay, enabled) : make_error_code(kUnsupported);
}

std::error_code NativeSocket::SetReadBuffer(int size) noexcept
{
    return size > 0 ? detail::SetIntOption(m_handle, SocketOption::ReadBuffer, size) : make_error_code(kInvalid);
}

std::error_code NativeSocket::SetWriteBuffer(int size) noexcept
{
    return size > 0 ? detail::SetIntOption(m_handle, SocketOption::WriteBuffer, size) : make_error_code(kInvalid);
}

std::error_code NativeSocket::SetLinger(int seconds) noexcept
{
    return seconds > 0 ? make_error_code(kUnsupported) : detail::SetLinger(m_handle, seconds == 0);
}

std::error_code NativeSocket::SetKeepAlive(
    bool enabled,
    std::chrono::seconds idle,
    std::chrono::seconds interval,
    int count) noexcept
{
    if (!IsTcp())
        return make_error_code(kUnsupported);
    if (enabled
        && (idle.count() < 1 || idle.count() > INT_MAX || interval.count() < 1 || interval.count() > INT_MAX
            || count < 1))
        return make_error_code(kInvalid);

    /* Not transactional: an earlier successful option is retained on later failure. */
    auto error = detail::SetIntOption(m_handle, SocketOption::KeepAlive, enabled);
    if (error || !enabled)
        return error;
    error = detail::SetIntOption(m_handle, SocketOption::KeepIdle, static_cast<int>(idle.count()));
    if (error)
        return error;
    error = detail::SetIntOption(m_handle, SocketOption::KeepInterval, static_cast<int>(interval.count()));
    return error ? error : detail::SetIntOption(m_handle, SocketOption::KeepCount, count);
}

// clang-format off
}
// clang-format on
