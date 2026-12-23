#include <bbt/infra/net/detail/SocketSystem.hpp>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <new>
#include <thread>
#include <vector>

#ifdef _WIN32
#include <winsock2.h>
#include <windows.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>
#endif

namespace bbt::infra::net::detail {
namespace {

#ifdef _WIN32
using Native = SOCKET;
using Length = int;
using ByteCount = int;
using OptionByte = char;
using Buffer = WSABUF;
constexpr auto kBadSocket = INVALID_SOCKET;
constexpr int kSendFlags = 0;
constexpr int kReceiveFlags = 0;
#else
using Native = int;
using Length = socklen_t;
using ByteCount = ssize_t;
using OptionByte = void;
using Buffer = iovec;
constexpr Native kBadSocket = -1;
constexpr int kSendFlags = MSG_DONTWAIT | MSG_NOSIGNAL;
constexpr int kReceiveFlags = MSG_DONTWAIT;
#endif

constexpr auto kMaxBytes = static_cast<std::size_t>((std::numeric_limits<ByteCount>::max)());

Native ToNative(SocketHandle socket) noexcept
{
    return static_cast<Native>(socket);
}

SocketHandle ToHandle(Native socket) noexcept
{
#ifdef _WIN32

    /**
     * 保留 Winsock 无符号句柄的全部位，包括无效值。
     */
    static_assert(sizeof(socket) == sizeof(SocketHandle));
    SocketHandle handle;
    std::memcpy(&handle, &socket, sizeof(handle));
    return handle;
#else
    return socket;
#endif
}

std::error_code SocketError(int error) noexcept
{
    if (!error)
        return {};
#ifdef _WIN32
    using std::errc;
    switch (error) {
    case WSAEINTR:
        return make_error_code(errc::interrupted);
    case WSAEACCES:
        return make_error_code(errc::permission_denied);
    case WSAEINVAL:
        return make_error_code(errc::invalid_argument);
    case WSAEBADF:
    case WSAENOTSOCK:
        return make_error_code(errc::bad_file_descriptor);
    case WSAEMFILE:
        return make_error_code(errc::too_many_files_open);
    case WSAEWOULDBLOCK:
        return make_error_code(errc::operation_would_block);
    case WSAEINPROGRESS:
        return make_error_code(errc::operation_in_progress);
    case WSAEALREADY:
        return make_error_code(errc::connection_already_in_progress);
    case WSAEDESTADDRREQ:
        return make_error_code(errc::destination_address_required);
    case WSAEMSGSIZE:
        return make_error_code(errc::message_size);
    case WSAEPROTOTYPE:
        return make_error_code(errc::wrong_protocol_type);
    case WSAENOPROTOOPT:
        return make_error_code(errc::no_protocol_option);
    case WSAEPROTONOSUPPORT:
        return make_error_code(errc::protocol_not_supported);
    case WSAESOCKTNOSUPPORT:
    case WSAEOPNOTSUPP:
        return make_error_code(errc::operation_not_supported);
    case WSAEAFNOSUPPORT:
        return make_error_code(errc::address_family_not_supported);
    case WSAEADDRINUSE:
        return make_error_code(errc::address_in_use);
    case WSAEADDRNOTAVAIL:
        return make_error_code(errc::address_not_available);
    case WSAENETDOWN:
        return make_error_code(errc::network_down);
    case WSAENETUNREACH:
        return make_error_code(errc::network_unreachable);
    case WSAENETRESET:
        return make_error_code(errc::network_reset);
    case WSAECONNABORTED:
        return make_error_code(errc::connection_aborted);
    case WSAECONNRESET:
        return make_error_code(errc::connection_reset);
    case WSAENOBUFS:
        return make_error_code(errc::no_buffer_space);
    case WSAEISCONN:
        return make_error_code(errc::already_connected);
    case WSAENOTCONN:
        return make_error_code(errc::not_connected);
    case WSAESHUTDOWN:
        return make_error_code(errc::broken_pipe);
    case WSAETIMEDOUT:
        return make_error_code(errc::timed_out);
    case WSAECONNREFUSED:
        return make_error_code(errc::connection_refused);
    case WSAEHOSTUNREACH:
        return make_error_code(errc::host_unreachable);
    case WSA_OPERATION_ABORTED:
        return make_error_code(errc::operation_canceled);
    default:
        return make_error_code(errc::io_error);
    }
#else
    return {error, std::generic_category()};
#endif
}

std::error_code LastError() noexcept
{
#ifdef _WIN32
    return SocketError(::WSAGetLastError());
#else
    return SocketError(errno);
#endif
}

std::error_code Status(int result) noexcept
{
    return result < 0 ? LastError() : std::error_code{};
}

#ifdef _WIN32
struct Winsock {
    Winsock() noexcept
    {
        WSADATA data{};
        error = SocketError(::WSAStartup(MAKEWORD(2, 2), &data));
    }

    ~Winsock()
    {
        if (!error)
            ::WSACleanup();
    }

    std::error_code error;
};

SocketHandle PrepareSocket(Native socket, std::error_code& error) noexcept
{
    if (socket == kBadSocket) {
        error = LastError();
        return kInvalidSocketHandle;
    }
    u_long non_blocking = 1;
    error = Status(::ioctlsocket(socket, FIONBIO, &non_blocking));
    if (!error && !::SetHandleInformation(reinterpret_cast<HANDLE>(socket), HANDLE_FLAG_INHERIT, 0))
        error = std::make_error_code(std::errc::io_error);
    if (error) {
        ::closesocket(socket);
        return kInvalidSocketHandle;
    }
    return ToHandle(socket);
}
#endif

bool ValidBuffer(const void* data, std::size_t size) noexcept
{
    return (data || size == 0) && size <= kMaxBytes;
}

// clang-format off
}
// clang-format on

struct SocketAddress {
    SocketAddress() = default;

    explicit SocketAddress(const Address& address) noexcept
    {
        switch (address.m_family) {
        case AddressFamily::IPv4: {
            sockaddr_in value{};
            value.sin_family = AF_INET;
            value.sin_port = htons(address.m_port);
            std::memcpy(&value.sin_addr, address.m_bytes.data(), sizeof(value.sin_addr));
            Store(value);
            break;
        }
        case AddressFamily::IPv6: {
            sockaddr_in6 value{};
            value.sin6_family = AF_INET6;
            value.sin6_port = htons(address.m_port);
            value.sin6_scope_id = address.m_scope;
            std::memcpy(&value.sin6_addr, address.m_bytes.data(), sizeof(value.sin6_addr));
            Store(value);
            break;
        }
#ifndef _WIN32
        case AddressFamily::Unix: {
            sockaddr_un value{};
            static_assert(sizeof(value.sun_path) == std::tuple_size<decltype(address.m_bytes)>::value);
            value.sun_family = AF_UNIX;
            const auto prefix = address.m_abstract ? 1u : 0u;
            std::memcpy(value.sun_path + prefix, address.m_bytes.data(), address.m_size);
            Store(value);
            const auto used =
                address.m_abstract || address.m_size ? std::min(sizeof(value.sun_path), address.m_size + 1) : 0;
            length = static_cast<Length>(offsetof(sockaddr_un, sun_path) + used);
            break;
        }
#endif
        default:
            length = 0;
            break;
        }
    }

    sockaddr* Data() noexcept { return reinterpret_cast<sockaddr*>(&storage); }

    Address Decode() const noexcept
    {
        Address result;
        if (length < static_cast<Length>(sizeof(storage.ss_family)) || length > static_cast<Length>(sizeof(storage)))
            return {};
        switch (storage.ss_family) {
        case AF_INET: {
            sockaddr_in value{};
            if (length < static_cast<Length>(sizeof(value)))
                return {};
            std::memcpy(&value, &storage, sizeof(value));
            std::memcpy(result.m_bytes.data(), &value.sin_addr, sizeof(value.sin_addr));
            result.m_family = AddressFamily::IPv4;
            result.m_port = ntohs(value.sin_port);
            break;
        }
        case AF_INET6: {
            sockaddr_in6 value{};
            if (length < static_cast<Length>(sizeof(value)))
                return {};
            std::memcpy(&value, &storage, sizeof(value));
            std::memcpy(result.m_bytes.data(), &value.sin6_addr, sizeof(value.sin6_addr));
            result.m_family = AddressFamily::IPv6;
            result.m_port = ntohs(value.sin6_port);
            result.m_scope = value.sin6_scope_id;
            break;
        }
#ifndef _WIN32
        case AF_UNIX: {
            sockaddr_un value{};
            constexpr auto offset = offsetof(sockaddr_un, sun_path);
            if (length < offset)
                return {};
            const auto used = std::min<std::size_t>(length - offset, sizeof(value.sun_path));
            std::memcpy(&value, &storage, offset + used);
            result.m_family = AddressFamily::Unix;
            result.m_abstract = used != 0 && value.sun_path[0] == '\0';
            const auto prefix = result.m_abstract ? 1u : 0u;
            result.m_size = result.m_abstract ? used - prefix : strnlen(value.sun_path, used);
            std::memcpy(result.m_bytes.data(), value.sun_path + prefix, result.m_size);
            break;
        }
#endif
        default:
            break;
        }
        return result;
    }

    template <class T> void Store(const T& value) noexcept
    {
        static_assert(sizeof(T) <= sizeof(storage));
        std::memcpy(&storage, &value, sizeof(T));
        length = static_cast<Length>(sizeof(T));
    }

    sockaddr_storage storage{};
    Length length{sizeof(storage)};
};

bool UnixSocketsSupported() noexcept
{
#ifdef _WIN32
    return false;
#else
    return true;
#endif
}

std::error_code MapSocketError(int error) noexcept
{
    return SocketError(error);
}

std::error_code ToEngineSocketError(std::error_code error) noexcept
{
#ifndef _WIN32

    /**
     * NativeSocket 用通用错误类别，Linux Engine 对外按系统类别报告 errno。
     */
    if (error && error.category() == std::generic_category())
        return {error.value(), std::system_category()};
#endif
    return error;
}

std::size_t EncodeSocketAddress(const Address& address, void* out, std::size_t capacity) noexcept
{
    SocketAddress target(address);
    if (static_cast<std::size_t>(target.length) > capacity)
        return 0;
    std::memcpy(out, target.Data(), target.length);
    return target.length;
}

SocketHandle OpenSocket(AddressFamily family, SocketType type, std::error_code& error) noexcept
{
    const int kind = type == SocketType::Stream ? SOCK_STREAM : SOCK_DGRAM;
    const int domain = family == AddressFamily::IPv4 ? AF_INET : family == AddressFamily::IPv6 ? AF_INET6 : AF_UNIX;
#ifdef _WIN32
    if (family == AddressFamily::Unix) {
        error = std::make_error_code(std::errc::operation_not_supported);
        return kInvalidSocketHandle;
    }
    static const Winsock winsock;
    error = winsock.error;
    if (error)
        return kInvalidSocketHandle;
    return PrepareSocket(
        ::WSASocketW(domain, kind, 0, nullptr, 0, WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT), error);
#else
    const auto socket = ::socket(domain, kind | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    error = Status(socket);
    return ToHandle(socket);
#endif
}

std::error_code CloseSocket(SocketHandle socket) noexcept
{
    if (socket == kInvalidSocketHandle)
        return {};
#ifdef _WIN32
    return Status(::closesocket(ToNative(socket)));
#else

    /**
     * 保留协程 close hook；描述符可能已被复用，不能重试。
     */
    return Status(::close(ToNative(socket)));
#endif
}

SocketHandle DuplicateSocket(SocketHandle socket, std::error_code& error) noexcept
{
    if (socket == kInvalidSocketHandle) {
        error = std::make_error_code(std::errc::bad_file_descriptor);
        return kInvalidSocketHandle;
    }
#ifdef _WIN32
    WSAPROTOCOL_INFOW protocol{};
    error = Status(::WSADuplicateSocketW(ToNative(socket), ::GetCurrentProcessId(), &protocol));
    if (error)
        return kInvalidSocketHandle;
    return PrepareSocket(
        ::WSASocketW(
            FROM_PROTOCOL_INFO,
            FROM_PROTOCOL_INFO,
            FROM_PROTOCOL_INFO,
            &protocol,
            0,
            WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT),
        error);
#else
    const auto duplicate = ::fcntl(ToNative(socket), F_DUPFD_CLOEXEC, 0);
    error = Status(duplicate);
    return ToHandle(duplicate);
#endif
}

std::error_code BindSocket(SocketHandle socket, const Address& address) noexcept
{
    SocketAddress target(address);
    return Status(::bind(ToNative(socket), target.Data(), target.length));
}

std::error_code ListenSocket(SocketHandle socket, int backlog) noexcept
{
    return Status(::listen(ToNative(socket), backlog));
}

SocketHandle AcceptSocket(SocketHandle socket, Address& peer, std::error_code& error) noexcept
{
    SocketAddress source;
#ifdef _WIN32
    const auto raw = ::accept(ToNative(socket), source.Data(), &source.length);

    /**
     * Winsock accept 会继承监听事件注册，新连接需交给自己的等待方。
     */
    if (raw != kBadSocket && ::WSAEventSelect(raw, nullptr, 0) != 0) {
        error = LastError();
        ::closesocket(raw);
        return kInvalidSocketHandle;
    }
    const auto accepted = PrepareSocket(raw, error);
#else

    /**
     * 即使描述符非阻塞，经过 hook 的 libc accept4 仍可能挂起协程。
     */
    const auto accepted = static_cast<int>(
        ::syscall(SYS_accept4, ToNative(socket), source.Data(), &source.length, SOCK_NONBLOCK | SOCK_CLOEXEC));
    error = Status(accepted);
#endif
    if (!error)
        peer = source.Decode();
    return accepted;
}

std::error_code ConnectSocket(SocketHandle socket, const Address& address) noexcept
{
    SocketAddress target(address);
#ifdef _WIN32
    auto error = Status(::connect(ToNative(socket), target.Data(), target.length));
    return error == std::errc::operation_would_block ? std::make_error_code(std::errc::operation_in_progress) : error;
#else

    /**
     * 绕过协程 connect hook，保留非阻塞调用的原始结果。
     */
    return Status(static_cast<int>(::syscall(SYS_connect, ToNative(socket), target.Data(), target.length)));
#endif
}

std::error_code PendingSocketError(SocketHandle socket) noexcept
{
    int error = 0;
    Length size = sizeof(error);
    if (::getsockopt(ToNative(socket), SOL_SOCKET, SO_ERROR, reinterpret_cast<OptionByte*>(&error), &size) < 0)
        return LastError();
    return SocketError(error);
}

Address QuerySocketAddress(SocketHandle socket, bool remote, std::error_code& error) noexcept
{
    SocketAddress address;
    error = Status(
        remote ? ::getpeername(ToNative(socket), address.Data(), &address.length)
               : ::getsockname(ToNative(socket), address.Data(), &address.length));
    return error ? Address{} : address.Decode();
}

std::error_code ShutdownSocket(SocketHandle socket, ShutdownDirection direction) noexcept
{
#ifdef _WIN32
    constexpr int modes[] = {SD_RECEIVE, SD_SEND, SD_BOTH};
#else
    constexpr int modes[] = {SHUT_RD, SHUT_WR, SHUT_RDWR};
#endif
    switch (direction) {
    case ShutdownDirection::Read:
    case ShutdownDirection::Write:
    case ShutdownDirection::Both:
        return Status(::shutdown(ToNative(socket), modes[static_cast<int>(direction)]));
    }
    return std::make_error_code(std::errc::invalid_argument);
}

std::error_code SetIntOption(SocketHandle socket, SocketOption option, int value) noexcept
{
    int level = SOL_SOCKET;
    int name = 0;
    switch (option) {
    case SocketOption::ReuseAddr:
        name = SO_REUSEADDR;
        break;
    case SocketOption::ReusePort:
#ifdef _WIN32
        return std::make_error_code(std::errc::operation_not_supported);
#else
        name = SO_REUSEPORT;
        break;
#endif
    case SocketOption::Ipv6Only:
        level = IPPROTO_IPV6;
        name = IPV6_V6ONLY;
        break;
    case SocketOption::NoDelay:
        level = IPPROTO_TCP;
        name = TCP_NODELAY;
        break;
    case SocketOption::ReadBuffer:
        name = SO_RCVBUF;
        break;
    case SocketOption::WriteBuffer:
        name = SO_SNDBUF;
        break;
    case SocketOption::KeepAlive:
        name = SO_KEEPALIVE;
        break;
    case SocketOption::KeepIdle:
        level = IPPROTO_TCP;
        name = TCP_KEEPIDLE;
        break;
    case SocketOption::KeepInterval:
        level = IPPROTO_TCP;
        name = TCP_KEEPINTVL;
        break;
    case SocketOption::KeepCount:
        level = IPPROTO_TCP;
        name = TCP_KEEPCNT;
        break;
    }
    return Status(
        ::setsockopt(ToNative(socket), level, name, reinterpret_cast<const OptionByte*>(&value), sizeof(value)));
}

std::error_code SetLinger(SocketHandle socket, bool enabled) noexcept
{
    const linger option{enabled, 0};
    return Status(
        ::setsockopt(
            ToNative(socket), SOL_SOCKET, SO_LINGER, reinterpret_cast<const OptionByte*>(&option), sizeof(option)));
}

IoResult SendBytes(SocketHandle socket, const void* data, std::size_t size, const Address* peer) noexcept
{
    if (!ValidBuffer(data, size))
        return {0, std::make_error_code(std::errc::invalid_argument)};

    /* 部分 Winsock 实现即使发送空数据报也拒绝空指针。 */
    const char empty = 0;
    const char* bytes = data ? static_cast<const char*>(data) : &empty;
    const auto length = static_cast<ByteCount>(size);
    ByteCount sent;
    if (peer) {
        SocketAddress destination(*peer);
        sent = ::sendto(ToNative(socket), bytes, length, kSendFlags, destination.Data(), destination.length);
    } else {
        sent = ::send(ToNative(socket), bytes, length, kSendFlags);
    }
    return sent < 0 ? IoResult{0, LastError()} : IoResult{static_cast<std::size_t>(sent), {}};
}

IoResult ReceiveBytes(SocketHandle socket, void* data, std::size_t size, ReceiveMode mode, Address* peer) noexcept
{
    if (!ValidBuffer(data, size))
        return {0, std::make_error_code(std::errc::invalid_argument)};
    if (mode != ReceiveMode::Consume && mode != ReceiveMode::Peek)
        return {0, std::make_error_code(std::errc::operation_not_supported)};
    const int flags = kReceiveFlags | (mode == ReceiveMode::Peek ? MSG_PEEK : 0);
    char empty = 0;
    auto* bytes = data ? static_cast<char*>(data) : &empty;
    if (!peer) {
        const auto received = ::recv(ToNative(socket), bytes, static_cast<ByteCount>(size), flags);
        return received < 0 ? IoResult{0, LastError()} : IoResult{static_cast<std::size_t>(received), {}};
    }

    SocketAddress source;
#ifdef _WIN32
    auto received =
        ::recvfrom(ToNative(socket), bytes, static_cast<ByteCount>(size), flags, source.Data(), &source.length);
    const auto error = received < 0 ? LastError() : std::error_code{};
    if (error && error != std::errc::message_size)
        return {0, error};
    const bool truncated = static_cast<bool>(error);
    if (truncated)
        received = static_cast<ByteCount>(size);
#else
    iovec part{bytes, size};
    msghdr message{};
    message.msg_name = source.Data();
    message.msg_namelen = source.length;
    message.msg_iov = &part;
    message.msg_iovlen = 1;
    const auto received = ::recvmsg(ToNative(socket), &message, flags);
    if (received < 0)
        return {0, LastError()};
    const bool truncated = (message.msg_flags & MSG_TRUNC) != 0;
    source.length = message.msg_namelen;
#endif
    *peer = source.Decode();
    return {static_cast<std::size_t>(received), {}, false, truncated};
}

IoResult SendBuffers(SocketHandle socket, const ConstBuffer* buffers, std::size_t count) noexcept
{
    if ((!buffers && count) || count > 1024)
        return {0, std::make_error_code(std::errc::invalid_argument)};
    std::array<Buffer, 4> local{};
    std::vector<Buffer> extra;
    if (count > local.size()) {
        try {
            extra.resize(count);
        } catch (const std::bad_alloc&) {
            return {0, std::make_error_code(std::errc::not_enough_memory)};
        }
    }
    auto* parts = extra.empty() ? local.data() : extra.data();
    std::size_t total = 0;
    char empty = 0;
    for (std::size_t i = 0; i < count; ++i) {
        const auto& item = buffers[i];
        if (!ValidBuffer(item.data, item.size) || item.size > kMaxBytes - total)
            return {0, std::make_error_code(std::errc::invalid_argument)};
        auto* data = item.data ? const_cast<char*>(static_cast<const char*>(item.data)) : &empty;
        total += item.size;
#ifdef _WIN32
        parts[i] = {static_cast<ULONG>(item.size), data};
#else
        parts[i] = {data, item.size};
#endif
    }
#ifdef _WIN32
    if (!count)
        return SendBytes(socket, nullptr, 0);
    DWORD sent = 0;
    const int result = ::WSASend(ToNative(socket), parts, static_cast<DWORD>(count), &sent, 0, nullptr, nullptr);
    if (result < 0)
        return {0, LastError()};
#else
    msghdr message{};
    message.msg_iov = parts;
    message.msg_iovlen = count;
    const auto sent = ::sendmsg(ToNative(socket), &message, kSendFlags);
    if (sent < 0)
        return {0, LastError()};
#endif
    return {static_cast<std::size_t>(sent), {}};
}

std::error_code TryLockContended(std::mutex& mutex) noexcept
{
#ifdef _WIN32

    /**
     * 依赖 MSVC v143 的 TryAcquireSRWLockExclusive 实现不会虚假失败。
     */
    return mutex.try_lock() ? std::error_code{} : std::make_error_code(std::errc::device_or_resource_busy);
#else
    const int error = ::pthread_mutex_trylock(mutex.native_handle());
    return error ? std::error_code(error, std::system_category()) : std::error_code{};
#endif
}

void PauseOwnerForTest(std::chrono::milliseconds delay)
{
#ifdef _WIN32

    // NOLINTNEXTLINE(blocking-in-coroutine) 仅测试钩子模拟 Reactor 原生 owner 停顿，不能改成协程让出。
    std::this_thread::sleep_for(delay);
#else
    const auto seconds = std::chrono::duration_cast<std::chrono::seconds>(delay);
    const auto nanos = std::chrono::duration_cast<std::chrono::nanoseconds>(delay - seconds);
    const timespec ts{static_cast<time_t>(seconds.count()), static_cast<long>(nanos.count())};
    (void)::syscall(SYS_nanosleep, &ts, nullptr);
#endif
}

// clang-format off
}
// clang-format on
