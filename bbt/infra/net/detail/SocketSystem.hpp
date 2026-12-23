#pragma once

#include <bbt/infra/net/NativeSocket.hpp>
#include <mutex>

namespace bbt::infra::net::detail {

enum class SocketOption {
    ReuseAddr,
    ReusePort,
    Ipv6Only,
    NoDelay,
    ReadBuffer,
    WriteBuffer,
    KeepAlive,
    KeepIdle,
    KeepInterval,
    KeepCount
};

bool UnixSocketsSupported() noexcept;
std::error_code MapSocketError(int error) noexcept;
std::error_code ToEngineSocketError(std::error_code error) noexcept;
std::size_t EncodeSocketAddress(const Address& address, void* out, std::size_t capacity) noexcept;
SocketHandle OpenSocket(AddressFamily family, SocketType type, std::error_code& error) noexcept;
std::error_code CloseSocket(SocketHandle socket) noexcept;
SocketHandle DuplicateSocket(SocketHandle socket, std::error_code& error) noexcept;
std::error_code BindSocket(SocketHandle socket, const Address& address) noexcept;
std::error_code ListenSocket(SocketHandle socket, int backlog) noexcept;
SocketHandle AcceptSocket(SocketHandle socket, Address& peer, std::error_code& error) noexcept;
std::error_code ConnectSocket(SocketHandle socket, const Address& address) noexcept;
std::error_code PendingSocketError(SocketHandle socket) noexcept;
Address QuerySocketAddress(SocketHandle socket, bool remote, std::error_code& error) noexcept;
std::error_code ShutdownSocket(SocketHandle socket, ShutdownDirection direction) noexcept;
std::error_code SetIntOption(SocketHandle socket, SocketOption option, int value) noexcept;
std::error_code SetLinger(SocketHandle socket, bool enabled) noexcept;
IoResult SendBytes(SocketHandle socket, const void* data, std::size_t size, const Address* peer = nullptr) noexcept;
IoResult ReceiveBytes(
    SocketHandle socket,
    void* data,
    std::size_t size,
    ReceiveMode mode,
    Address* peer = nullptr) noexcept;
IoResult SendBuffers(SocketHandle socket, const ConstBuffer* buffers, std::size_t count) noexcept;

/**
 * 仅在真实锁竞争时挂起收发循环，唤醒依赖持锁方解锁后的通知。
 */
std::error_code TryLockContended(std::mutex& mutex) noexcept;
void PauseOwnerForTest(std::chrono::milliseconds delay);

// clang-format off
}
// clang-format on
