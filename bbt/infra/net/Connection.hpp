#pragma once

#include <bbt/infra/net/PhysicalDial.hpp>

/**
 * @file Connection.hpp
 * @brief 已建 TCP 连接。调用方共享实体而不共享 socket 的回收责任。
 * owner 或同步解绑后的控制域销毁底层资源；残留引用可以继续消费已收字节。
 */
#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <tuple>
#include <bbt/infra/CloseOptions.hpp>
#include <bbt/infra/net/Buffer.hpp>
#include <bbt/infra/net/Types.hpp>

namespace bbt::infra::net {
class Reactor;
class RawHandler;
class ReceiveRing;
class WaitSet;
class TestHooks;
struct ConnectionSocket;
struct WriteResult;

class Connection final : public std::enable_shared_from_this<Connection> {
public:
    ~Connection();
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    /**
     * @brief 连接身份，仅在创建它的 Engine 内唯一。
     */
    std::uint64_t Id() const noexcept;

    /**
     * @brief 非挂起提交一次写，全量接纳或零接纳。
     *
     * 返回空错误仅表示已接纳，由 owner 后续发送，不表示本地发送完成。
     * 队列满或连接关闭等接纳错误立即返回；不等待、不返回操作票，不自动重试。
     * 后续终态经 raw OnWrite/LastWriteError 观察；需要等待时使用 TcpConnectionHandle::CoWrite。
     * 按值接管输入，move 后即使被拒绝也不保证调用方原字符串内容保留。
     */
    std::error_code AsyncWrite(std::string data);

    /**
     * @brief 复制并消费当前已发布数据到调用方自己的 Buffer；成功不移交内部存储。
     */
    std::error_code TryRead(Buffer& out);

    /**
     * @brief 非挂起读取并以 tuple 返回缓冲区和结果。
     *
     * 委托给 TryRead(Buffer&)；失败时不消费数据，返回的 Buffer 为空。
     *
     * @return 包含读取缓冲区和错误码的 tuple；成功时错误码为空。
     */
    std::tuple<Buffer, std::error_code> TryRead();

    /**
     * @brief 兼容复制入口：竞争 Busy（零消费）；空且无终态 WouldBlock。
     */
    ReadResult TryRead(std::string& out);

    /**
     * @brief 已发布、尚未交付的字节数采样。
     */
    std::size_t ReadableBytes() const;

    /**
     * @brief 持久读错误，可与尾部字节共存。
     */
    std::error_code ReadError() const;

    /**
     * @brief 读方向是否已见 EOF，可与尾部字节共存。
     */
    bool ReadEof() const;

    /**
     * @brief 最近一次写失败的原因。
     *
     * operation 非空时写入对应操作身份，无对应操作时为 0。
     */
    std::error_code LastWriteError(std::uint64_t* operation = nullptr);

    /**
     * @brief 写方向接纳状态的真源采样。
     */
    AcceptanceState WriteAcceptance() const;

    /**
     * @brief 逻辑关闭终态。
     */
    bool Closed() const;

    /**
     * @brief 第一次请求封口的关闭原因。
     */
    std::error_code CloseReason() const;

    /**
     * @brief 物理回收观察。
     *
     * 有效句柄仅在底层 fd 已物理关闭，且 owner 清理完对本连接的资源责任后才返回 true。
     * Closed() 是逻辑接纳的终态，可能早于物理收口，例如请求封口后 fd 仍由 owner 持有。
     * Released() 不替代 Closed()。
     */
    bool Released() const noexcept;

    /**
     * @brief 请求封口：立即拒绝新写并唤醒 owner。
     *
     * 物理 fd 关闭、已接收的尾部数据入库、最终读 EOF 与 OnClose，均由 owner 完成。请求之后读侧
     * 可能短暂返回 WouldBlock，在已接收字节交付之前不会返回 EOF。该操作幂等。首次请求的 reason
     * （包括默认的 {}）被固定，之后的请求不覆盖，已达到的关闭状态不会回退。
     */
    std::error_code Close(const CloseOptions& options = {}, std::error_code reason = {});

private:
    friend class Engine;
    friend class Reactor;
    friend class TlsConnectionHandle;
    friend class TcpClient;
    friend class TlsSource;
    friend struct DialAccess;
    friend struct CoAccess;
    friend class ConnectionTestAccess;
    friend class ReceiveRing;

    Connection(
        std::uint64_t id,
        std::size_t inbound,
        std::size_t outbound,
        std::size_t max_ops,
        std::shared_ptr<std::atomic<bool>> sealed,
        std::shared_ptr<TestHooks> hooks,
        std::weak_ptr<Reactor> owner,
        std::unique_ptr<ConnectionSocket> socket,
        std::shared_ptr<RawHandler> handler);

    struct WriteLedger;
    struct WriteWait;
    struct WriteEntry;
    class WriteGuard;
    std::error_code Read(Buffer&, const bbt::coroutine::WaitOptions&);
    std::tuple<std::size_t, std::error_code> Write(
        std::string_view data,
        const bbt::coroutine::WaitOptions&,
        bool tls_record = false);
    std::error_code WaitClosed(const bbt::coroutine::WaitOptions&);
    std::error_code SubmitWrite(std::string_view, std::uint64_t&, WriteWait* = nullptr, bool tls_record = false);
    bool CanAcceptWrite(std::size_t);
    std::error_code WriteAdmissionLocked(std::size_t bytes, bool tls_record) const;
    std::error_code BindTlsTransport();
    std::error_code TlsAdmission(std::size_t);
    std::error_code WaitTlsAdmission(std::size_t, const bbt::coroutine::WaitOptions&);

    std::size_t MaxOutboundBytes() const noexcept { return m_outbound_max; }

    WriteWait QueryWrite(const WriteWait&);
    std::tuple<std::size_t, std::error_code> CancelWrite(std::uint64_t, WriteWait&, std::error_code);
    bool AttributeSentLocked(std::size_t bytes);
    void CompleteLocked(WriteEntry&, std::error_code);
    void FailCurrentLocked(std::error_code);
    void RequestCloseLocked(std::error_code);
    void RequestClose(std::error_code);
    bool PublishClose(std::error_code reason, bool owner);
    bool _TryWriteLock();
    void _UnlockWrite() noexcept;
    void WakeOwner() const;
    void PumpOwner();
    void ArmReadOwner();
    void ArmWriteOwner();
    void DoReadsOwner();
    void PumpWritesOwner();
    void NotifyReadOwner();
    bool DeliverTerminalOwner();
    void ShutdownOwner(std::error_code reason);
    void CancelControl();
    PhysicalDialReservation TakeDialReservation() noexcept;
    void AdoptDialReservation(PhysicalDialReservation reservation) noexcept;
    void ReleaseDialReservationOwner() noexcept;

    int Fd() const noexcept { return m_observedFd.load(); }

    const std::uint64_t m_id;
    const std::weak_ptr<Reactor> m_owner;
    const std::shared_ptr<TestHooks> m_testHooks;
    std::atomic<bool> m_owner_released;
    const std::shared_ptr<std::atomic<bool>> m_service_sealed;
    std::unique_ptr<WaitSet> m_waiters;
    std::unique_ptr<ReceiveRing> m_receive;
    const std::size_t m_outbound_max;
    const std::size_t m_max_ops;
    std::unique_ptr<WriteLedger> m_writes;
    mutable std::mutex m_write_mutex;
    std::atomic<bool> m_writeRetry{false};
    std::atomic<bool> m_close_requested{false};
    std::atomic<AcceptanceState> m_acceptance{AcceptanceState::Open};
    bool m_tls_transport{false};
    std::error_code m_close_reason;
    std::error_code m_last_error;
    std::uint64_t m_last_error_op{0};
    std::uint64_t m_next_op{1};

    /* 发布前只由 owner 安装；归还可与外层成功交付并发。 */
    mutable std::mutex m_dial_mutex;
    std::shared_ptr<std::atomic_size_t> m_dialReservation;

    /* 仅 owner 或同步解绑后的控制域访问；在发布 Released 之前销毁。 */
    std::unique_ptr<ConnectionSocket> m_socket;
    std::atomic<int> m_observedFd;
    std::shared_ptr<RawHandler> m_handler;
    std::optional<std::error_code> m_shutdownReason;
    bool m_read_waiting{false};
    bool m_write_waiting{false};
    bool m_read_full{false};
    bool m_read_busy{false};
    bool m_read_stopped{false};
};

// clang-format off
}
// clang-format on
