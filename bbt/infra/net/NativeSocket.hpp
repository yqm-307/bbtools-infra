#pragma once

/**
 * @file NativeSocket.hpp
 * @brief 原生 socket 的薄封装：非阻塞、唯一所有权，不隐式挂起。
 *
 * 所有 I/O 与选项调用都直接映射到系统调用，返回错误码而不抛异常。它不是 CoObject，
 * 不提供协程等待，也不承诺线程安全：同一对象同一时刻只应由一个 owner 使用。
 */
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <system_error>

#include <bbt/infra/net/Address.hpp>

namespace bbt::infra::net {

/**
 * @brief socket 类型。Stream 为 TCP 类字节流，Datagram 为 UDP 类报文。
 */
enum class SocketType { Stream, Datagram };

/**
 * @brief 可无损携带原生 socket 的不透明整数；只能在平台适配器内转回原生类型。
 */
using SocketHandle = std::intptr_t;

/* 只用相等比较判断空句柄，不依赖符号或排序。 */
inline constexpr SocketHandle kInvalidSocketHandle = -1;

/**
 * @brief 读取并消费数据，或复制可用字节而不消费。
 */
enum class ReceiveMode { Consume, Peek };

/**
 * @brief 关闭读、写或双向数据流，不转移或释放所有权。
 */
enum class ShutdownDirection { Read, Write, Both };

/**
 * @brief 一次收发系统调用的结果。
 */
struct IoResult {

    /**
     * 实际拷贝到用户缓冲的字节数
     */
    std::size_t bytes{0};

    /**
     * 系统调用错误；空表示本次调用成功
     */
    std::error_code error;

    /**
     * stream 上请求非零长度却读到 0 字节
     */
    bool eof{false};

    /**
     * 数据报被截断（内核丢弃了超出缓冲的尾部）
     */
    bool truncated{false};
};

/**
 * @brief 只读字节片段，用于 scatter/gather 发送。
 */
struct ConstBuffer {

    /**
     * 片段首地址
     */
    const void* data{nullptr};

    /**
     * 片段字节数
     */
    std::size_t size{0};
};

/**
 * @brief 唯一持有非阻塞 socket 的原语。
 *
 * @par 职责 / 不负责 / 约束
 * 负责创建、收发、选项和资源寿命；不提供协程等待，也不承诺线程安全。借用者不得关闭、
 * 改为阻塞或开启正 linger。Linux 接纳和连接绕过 coroutine Hook，不隐式挂起。
 */
class NativeSocket {
public:
    /**
     * @brief 构造空对象，不持 fd。
     */
    NativeSocket() noexcept = default;

    /**
     * @brief 析构时关闭仍持有的 fd，忽略关闭错误。
     */
    BBT_INFRA_API ~NativeSocket();

    /**
     * @brief 拷贝已删除：fd 所有权唯一。
     */
    NativeSocket(const NativeSocket&) = delete;

    /**
     * @brief 拷贝赋值已删除，原因同拷贝构造。
     */
    NativeSocket& operator=(const NativeSocket&) = delete;

    /**
     * @brief 移动构造：接管 fd，源对象变为空。
     */
    BBT_INFRA_API NativeSocket(NativeSocket&& other) noexcept;

    /**
     * @brief 移动赋值：先关闭自身 fd，再接管源对象；源对象变为空。
     */
    BBT_INFRA_API NativeSocket& operator=(NativeSocket&& other) noexcept;

    /**
     * @brief 创建非阻塞且不可继承的 socket。
     *
     * 无效 family/type 为 invalid_argument；Windows Unix 为 operation_not_supported。成功清空 error。
     */
    BBT_INFRA_API static NativeSocket Open(AddressFamily family, SocketType type, std::error_code& error) noexcept;

    /**
     * @brief 借用当前句柄，不转移所有权。空对象返回 kInvalidSocketHandle。
     */
    SocketHandle Handle() const noexcept { return m_handle; }

    /**
     * @brief 放弃所有权并返回句柄；之后对象为空，调用方负责关闭。
     */
    BBT_INFRA_API SocketHandle Release() noexcept;

    /**
     * @brief 放弃所有权，关闭句柄并返回错误。Linux 中断时不重试，避免关闭已复用的编号。
     */
    BBT_INFRA_API std::error_code Close() noexcept;

    /**
     * @brief 复制 socket 并返回独立关闭责任；两句柄共享底层 socket 状态。
     * 失败时 error 非空并返回空对象。
     */
    BBT_INFRA_API NativeSocket Dup(std::error_code& error) const noexcept;

    /**
     * @brief 绑定地址。地址无效或 family 不匹配时返回 invalid_argument，不进入系统调用。
     */
    BBT_INFRA_API std::error_code Bind(const Address& address) noexcept;

    /**
     * @brief 进入监听。backlog <= 0 返回 invalid_argument，非 Stream 返回 operation_not_supported。
     */
    BBT_INFRA_API std::error_code Listen(int backlog) noexcept;

    /**
     * @brief 立即尝试接受一个连接，不挂起。
     *
     * 没有待接纳连接时返回 operation_would_block 条件。成功时把对端地址写回 peer，失败时保持 peer。
     */
    BBT_INFRA_API NativeSocket Accept(Address& peer, std::error_code& error) const noexcept;

    /**
     * @brief 发起非阻塞连接。无效或族不匹配的地址返回 invalid_argument。
     * operation_in_progress 表示调用者须等就绪并检查 PendingError，不能视为连接完成。
     */
    BBT_INFRA_API std::error_code Connect(const Address& address) noexcept;

    /**
     * @brief 可写就绪后调用。读取 SO_ERROR 之后它会被清零。返回零不代表等待已经发生。
     */
    BBT_INFRA_API std::error_code PendingError() const noexcept;

    /**
     * @brief 查询本端地址（getsockname）；失败时 error 非空并返回空地址。
     */
    BBT_INFRA_API Address LocalAddress(std::error_code& error) const noexcept;

    /**
     * @brief 查询对端地址（getpeername）；失败时 error 非空并返回空地址。
     */
    BBT_INFRA_API Address RemoteAddress(std::error_code& error) const noexcept;

    /**
     * @brief 关闭指定方向，不释放 socket。
     */
    BBT_INFRA_API std::error_code Shutdown(ShutdownDirection direction) noexcept;

    /**
     * @brief 非阻塞发送一段数据。流可能只发送前缀；Linux 不触发 SIGPIPE。
     */
    BBT_INFRA_API IoResult Send(const void* data, std::size_t size) noexcept;

    /**
     * @brief 非阻塞接收数据。数据报 socket 委托 ReceiveFrom 并丢弃来源地址。
     *
     * stream 上请求非零长度却读到 0 字节时置 eof。无效 mode 不消费数据。
     */
    BBT_INFRA_API IoResult Receive(void* data, std::size_t size, ReceiveMode mode = ReceiveMode::Consume) noexcept;

    /**
     * @brief 一次 scatter/gather 发送；count 上限 1024，超出平台长度上限返回 invalid_argument。
     */
    BBT_INFRA_API IoResult Sendv(const ConstBuffer* buffers, std::size_t count);

    /**
     * @brief 向指定地址发送一个数据报；非 Datagram socket 返回 operation_not_supported。
     */
    BBT_INFRA_API IoResult SendTo(const void* data, std::size_t size, const Address& peer) noexcept;

    /**
     * @brief 接收一个数据报并写回来源地址。
     *
     * bytes 只统计拷贝到 buffer 的字节，truncated 反映截断；空报文不是 EOF。失败时保持 peer。
     */
    BBT_INFRA_API IoResult
    ReceiveFrom(void* data, std::size_t size, Address& peer, ReceiveMode mode = ReceiveMode::Consume) noexcept;

    /**
     * @brief 设置 SO_REUSEADDR。
     */
    BBT_INFRA_API std::error_code SetReuseAddr(bool enabled) noexcept;

    /**
     * @brief 设置端口复用。只支持 Linux IPv4/IPv6；其它返回 operation_not_supported。
     */
    BBT_INFRA_API std::error_code SetReusePort(bool enabled) noexcept;

    /**
     * @brief 设置 IPV6_V6ONLY；仅 IPv6 socket 支持，其它 family 返回 operation_not_supported。
     */
    BBT_INFRA_API std::error_code SetIpv6Only(bool enabled) noexcept;

    /**
     * @brief 设置 TCP_NODELAY；非 TCP socket 返回 operation_not_supported。
     */
    BBT_INFRA_API std::error_code SetNoDelay(bool enabled) noexcept;

    /**
     * @brief 设置 SO_RCVBUF；size <= 0 返回 invalid_argument。
     */
    BBT_INFRA_API std::error_code SetReadBuffer(int size) noexcept;

    /**
     * @brief 设置 SO_SNDBUF；size <= 0 返回 invalid_argument。
     */
    BBT_INFRA_API std::error_code SetWriteBuffer(int size) noexcept;

    /**
     * @brief 设置 SO_LINGER：0 为关闭时立即丢弃未发数据，<0 为关闭 linger；> 0 在系统调用前拒绝，避免阻塞 close。
     */
    BBT_INFRA_API std::error_code SetLinger(int seconds) noexcept;

    /**
     * @brief 设置 TCP keepalive 的空闲、间隔与探测次数；非 TCP 返回 operation_not_supported。
     */
    BBT_INFRA_API std::error_code SetKeepAlive(
        bool enabled,
        std::chrono::seconds idle,
        std::chrono::seconds interval,
        int count) noexcept;

private:
    NativeSocket(SocketHandle handle, AddressFamily family, SocketType type) noexcept;
    bool IsTcp() const noexcept;
    SocketHandle m_handle{kInvalidSocketHandle};
    AddressFamily m_family{AddressFamily::Unspecified};
    SocketType m_type{SocketType::Stream};
};

// clang-format off
}
// clang-format on
