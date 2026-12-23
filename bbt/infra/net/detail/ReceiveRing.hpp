#pragma once

/**
 * 有界最终存储；owner 取不到数据锁时绝不从 fd 取走字节。
 */
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/infra/net/Buffer.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <bbt/infra/net/Types.hpp>

#include <bbt/infra/net/detail/WaitSet.hpp>

namespace bbt::infra::net {

class Connection;

class ReceiveRing {
public:
    /**
     * waiters 和可选 ownerWake 均由调用者持有，必须覆盖本 ring 的整个寿命。
     */
    ReceiveRing(
        std::size_t max_bytes,
        WaitSet& waiters,
        std::shared_ptr<TestHooks> hooks = std::make_shared<TestHooks>(),
        const Connection* ownerWake = nullptr);
    ReceiveRing(const ReceiveRing&) = delete;
    ReceiveRing& operator=(const ReceiveRing&) = delete;

    std::size_t MaxBytes() const noexcept { return m_max_bytes; }

    std::size_t Size() const noexcept { return m_size.load(std::memory_order_acquire); }

    void SetNotifyFaultOnceForTest() { m_testHooks->FailOnce(FaultPoint::NotifyData); }

    /**
     * 测试接缝：在最终 out.append 前调用；测试抛出以验证 out/ring 双不变。
     */
    void SetAppendFaultForTest(std::function<void()> hook);

    /**
     * WouldBlock + no_buffer_space 表示满；Busy 表示未触碰 fd。
     */
    ReadResult Receive(SocketHandle socket, std::size_t budget);

    void MarkEof();
    void MarkError(std::error_code error);
    void MarkClosed();

    /**
     * 一次性强保证复制+消费。
     */
    ReadResult TryRead(std::string& out);
    ReadResult TryCopyConsume(Buffer& out);
    std::error_code TryRead(Buffer& out);
    std::error_code Read(Buffer& out, const bbt::co::WaitOptions& options);

    /**
     * 确定性时序测试接缝（正常为空）：分别落在 Busy/WouldBlock 分支创建 waiter
     * 之前、以及 on_registered 加入 hub 之后、复查谓词之前。
     */
    void SetBusyBeforeWaiterHookForTest(std::function<void()> hook);
    void SetWouldBlockBeforeWaiterHookForTest(std::function<void()> hook);
    void SetAfterAddHookForTest(std::function<void()> hook);
    void InvokeBusyBeforeWaiterHookForTest();
    void InvokeWouldBlockBeforeWaiterHookForTest();
    void InvokeAfterAddHookForTest();

    /**
     * raw 消费者 TryRead 遇 Busy：登记一次合并非递归的补通知责任，owner 在
     * 保护释放事件上（消费者 Release 已唤 owner）重投 OnRead；即使无新网络字节、
     * recv=EAGAIN 也能取回原 ring 字节。
     */
    void RequestRawRetry() { m_raw_retry.store(true, std::memory_order_release); }

    bool TakeRawRetry() { return m_raw_retry.exchange(false, std::memory_order_acq_rel); }

    std::shared_ptr<bbt::co::sync::CoWaiter> CreateDataWaiter();
    bool AddDataWaiter(const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter);
    std::shared_ptr<bbt::co::sync::CoWaiter> CreateReleaseWaiter();
    bool AddReleaseWaiter(const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter);

    std::uint64_t AccessGeneration() const noexcept { return m_access_generation.load(std::memory_order_acquire); }

    std::error_code ReadError() const;

    bool ReadEof() const noexcept { return m_eof.load(std::memory_order_acquire); }

    bool ReadClosed() const noexcept { return m_closed.load(std::memory_order_acquire); }

    bool HasReadError() const noexcept { return (m_error.load(std::memory_order_acquire) >> 32) != 0; }

private:
    friend class ConnectionTestAccess;
    bool ExerciseReadContentionForTest(const std::function<void()>& during);

    /**
     * 调用者持数据锁；仅在向 out 追加全部可读字节成功后才消费。
     */
    std::error_code CopyConsumeLocked(std::string& out, std::size_t& consumed);
    std::error_code CopyConsumeLocked(Buffer& out, std::size_t& consumed);

    ReadResult TerminalLocked() const;

    void WakeOwnerOnly();

    void RetryPendingNotification();

    /**
     * 必须在数据锁之外调用。
     */
    void NotifyRelease();

    /**
     * 数据/终态/容量变化：通知 data 等待者并唤醒 owner（恢复读泵）。
     */
    void NotifyDataChanged();

    std::mutex m_mutex;
    boost::beast::flat_buffer m_ring;
    const std::size_t m_max_bytes;
    std::atomic<std::size_t> m_size{0};
    std::atomic<bool> m_eof{false};
    std::atomic<bool> m_closed{false};

    /**
     * (kind<<32)|value，单次一致发布
     */
    std::atomic<std::uint64_t> m_error{0};
    std::atomic<std::uint64_t> m_access_generation{0};
    std::atomic<bool> m_raw_retry{false};
    WaitSet& m_waiters;
    const Connection* const m_ownerWake;
    std::atomic<bool> m_notify_pending{false};
    std::atomic<bool> m_wake_pending{false};
    std::shared_ptr<TestHooks> m_testHooks;
};

// clang-format off
}
// clang-format on
