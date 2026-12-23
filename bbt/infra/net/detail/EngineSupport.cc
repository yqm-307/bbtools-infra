#include <bbt/infra/net/detail/EngineSupport.hpp>
#include <bbt/infra/net/detail/SocketSystem.hpp>

#include <utility>

namespace bbt::infra::net {

std::error_code FromBoost(const boost::system::error_code& error)
{
    if (!error)
        return {};
#ifdef _WIN32
    return detail::MapSocketError(error.value());
#else
    return {error.value(), std::system_category()};
#endif
}

std::error_code AssignTcpWait(TcpWait& wait, SocketHandle socket)
{
    boost::system::error_code error;
#ifdef _WIN32
    const auto native = static_cast<SOCKET>(socket);
    WSAPROTOCOL_INFOW info{};
    int size = sizeof(info);
    if (::getsockopt(native, SOL_SOCKET, SO_PROTOCOL_INFOW, reinterpret_cast<char*>(&info), &size) != 0)
        return detail::MapSocketError(::WSAGetLastError());
    wait.assign(asio::generic::stream_protocol(info.iAddressFamily, info.iProtocol), native, error);
#else
    wait.assign(static_cast<int>(socket), error);
#endif
    return FromBoost(error);
}

SocketHandle ObserveTcpWait(TcpWait& wait) noexcept
{
#ifdef _WIN32
    return static_cast<SocketHandle>(static_cast<SOCKET>(wait.native_handle()));
#else
    return wait.native_handle();
#endif
}

SocketHandle ReleaseTcpWait(TcpWait& wait, std::error_code& error) noexcept
{
#ifdef _WIN32
    boost::system::error_code native_error;
    const auto socket = wait.release(native_error);
    error = FromBoost(native_error);
    return static_cast<SocketHandle>(socket);
#else
    error.clear();
    return wait.release();
#endif
}

void PrepareOrderlyTcpClose(TcpWait& wait) noexcept
{
#ifdef _WIN32

    /**
     * 在 close 取消重叠接收前先发 FIN，不等待发送排空。
     */
    (void)detail::ShutdownSocket(ObserveTcpWait(wait), ShutdownDirection::Write);
#else
    (void)wait;
#endif
}

#ifdef _WIN32
std::error_code ListenerWait::Assign(SocketHandle socket)
{
    const HANDLE event = ::CreateEventW(nullptr, TRUE, FALSE, nullptr);
    if (!event)
        return std::make_error_code(std::errc::io_error);
    boost::system::error_code error;
    m_event.assign(event, error);
    if (error) {
        ::CloseHandle(event);
        return FromBoost(error);
    }
    if (::WSAEventSelect(static_cast<SOCKET>(socket), event, FD_ACCEPT) != 0) {
        const auto failure = detail::MapSocketError(::WSAGetLastError());
        m_event.close(error);
        return failure;
    }
    m_socket = FdHandle(socket);
    return {};
}

void ListenerWait::close(boost::system::error_code& error) noexcept
{
    m_socket.Close();
    m_event.close(error);
}

boost::system::error_code ListenerWait::AcknowledgeAccept() noexcept
{
    if (!is_open())
        return asio::error::operation_aborted;
    WSANETWORKEVENTS events{};
    if (::WSAEnumNetworkEvents(static_cast<SOCKET>(m_socket.Get()), m_event.native_handle(), &events) != 0)
        return {::WSAGetLastError(), boost::system::system_category()};
    if (events.lNetworkEvents & FD_ACCEPT)
        return {events.iErrorCode[FD_ACCEPT_BIT], boost::system::system_category()};
    return {};
}

asio::generic::stream_protocol::endpoint TcpEndpoint(const Address& address)
{
    sockaddr_storage storage{};
    const auto length = detail::EncodeSocketAddress(address, &storage, sizeof(storage));
    return asio::generic::stream_protocol::endpoint(&storage, length, IPPROTO_TCP);
}
#endif

std::error_code AssignListenerWait(ListenerWait& wait, SocketHandle socket)
{
#ifdef _WIN32
    return wait.Assign(socket);
#else
    return AssignTcpWait(wait, socket);
#endif
}

FdHandle::FdHandle(SocketHandle fd) noexcept :
    m_fd(fd)
{
}

FdHandle::~FdHandle()
{
    Close();
}

FdHandle::FdHandle(FdHandle&& other) noexcept :
    m_fd(other.Release())
{
}

FdHandle& FdHandle::operator=(FdHandle&& other) noexcept
{
    if (this != &other) {
        Close();
        m_fd = other.Release();
    }
    return *this;
}

SocketHandle FdHandle::Release() noexcept
{
    return std::exchange(m_fd, kInvalidSocketHandle);
}

void FdHandle::Close() noexcept
{
    (void)detail::CloseSocket(Release());
}

// clang-format off
}
// clang-format on
