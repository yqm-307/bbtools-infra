#pragma once

#include <memory>
#include <system_error>
#include <utility>
#include <bbt/infra/net/NativeSocket.hpp>
#ifdef _WIN32
#include <boost/asio/generic/stream_protocol.hpp>
#include <boost/asio/windows/object_handle.hpp>
#else
#include <boost/asio/posix/stream_descriptor.hpp>
#endif

namespace bbt::infra::net {

namespace asio = boost::asio;
#ifdef _WIN32
using TcpWait = asio::generic::stream_protocol::socket;
#else
using TcpWait = asio::posix::stream_descriptor;
#endif

std::error_code AssignTcpWait(TcpWait& wait, SocketHandle socket);
SocketHandle ObserveTcpWait(TcpWait& wait) noexcept;
SocketHandle ReleaseTcpWait(TcpWait& wait, std::error_code& error) noexcept;
void PrepareOrderlyTcpClose(TcpWait& wait) noexcept;

/**
 * 可移动 fd RAII：post 失败/关闭竞争时兜底关闭，交接时 Release。
 */
class FdHandle {
public:
    FdHandle() = default;

    explicit FdHandle(SocketHandle fd) noexcept;

    ~FdHandle();

    FdHandle(const FdHandle&) = delete;
    FdHandle& operator=(const FdHandle&) = delete;

    FdHandle(FdHandle&& other) noexcept;

    FdHandle& operator=(FdHandle&& other) noexcept;

    SocketHandle Get() const noexcept { return m_fd; }

    SocketHandle Release() noexcept;

    /**
     * 失败收口时显式关闭，不等持有者析构。
     */
    void Close() noexcept;

private:
    SocketHandle m_fd{kInvalidSocketHandle};
};

#ifdef _WIN32

/**
 * 监听套接字不能用 Asio 的零字节流接收探测就绪。
 */
class ListenerWait {
public:
    explicit ListenerWait(asio::io_context& context) :
        m_event(context)
    {
    }

    bool is_open() const noexcept { return m_socket.Get() != kInvalidSocketHandle; }

    void cancel(boost::system::error_code& error) { m_event.cancel(error); }

    void close(boost::system::error_code& error) noexcept;
    std::error_code Assign(SocketHandle socket);

    SocketHandle Handle() const noexcept { return m_socket.Get(); }

    template <class Handler> void async_wait(TcpWait::wait_type, Handler&& handler)
    {
        m_event.async_wait([this, handler = std::forward<Handler>(handler)](boost::system::error_code error) mutable {
            handler(error ? error : AcknowledgeAccept());
        });
    }

private:
    boost::system::error_code AcknowledgeAccept() noexcept;

    /* Close the socket before destroying the event it can signal. */
    asio::windows::object_handle m_event;
    FdHandle m_socket;
};

asio::generic::stream_protocol::endpoint TcpEndpoint(const Address& address);
#else
using ListenerWait = TcpWait;
#endif

std::error_code AssignListenerWait(ListenerWait& wait, SocketHandle socket);
#ifdef _WIN32
inline SocketHandle ObserveTcpWait(ListenerWait& wait) noexcept
{
    return wait.Handle();
}
#endif

std::error_code FromBoost(const boost::system::error_code& error);

// clang-format off
}
// clang-format on
