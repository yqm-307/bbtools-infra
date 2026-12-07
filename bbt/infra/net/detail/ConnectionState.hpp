#pragma once
#include <bbt/infra/net/ReclaimReceipt.hpp>

/**
 * 连接共享状态（detail 私有部件，Asio-free）：接收 ring 真源 + 有界发送
 * 记账（复用 OutboundQueue 的 FIFO/部分发送）+ 持久状态 + Co 等待订阅。
 *
 * 责任划分：
 * - 任意线程：AcceptWrite（全量/零接纳）、TryRead/View、状态查询、
 * RequestClose。
 * - owner 线程：PumpWrites 推真实发送、AttributeSent 归属前缀、FailCurrent
 * 结算、DrainTerminal 兑现 OnWrite 终态。
 *
 * 写锁同时保护发送、撤销与等待结果发布。协程等待结果借用调用栈存储，
 * 返回前必须完成或撤销并解除借用；OnWrite 使用独立的有界终态队列。
 * 普通、零长和已终结未派发责任合计受 max_ops 约束。
 */
#include <algorithm>

#include <boost/circular_buffer.hpp>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <tuple>
#include <vector>

#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/Types.hpp>
#include <bbt/infra/net/detail/OutboundQueue.hpp>
#include <bbt/infra/net/detail/OwnerWake.hpp>
#include <bbt/infra/net/detail/ReclaimRecord.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>

namespace bbt::infra::net {

class ConnCore;

/**
 * 协程调用栈上的等待结果；所有访问通过 ConnectionState 在写锁内完成。
 */
struct WriteWait {
    bool terminal{false};
    std::size_t sent{0};
    std::error_code error;
};

struct WriteEntry {
    std::uint64_t id{0};
    std::size_t begin{0};
    std::size_t end{0};
    std::size_t sent{0};
    WriteWait* waiter{nullptr};
    bool tls_record{false};
};

struct CompletedWrite {
    std::uint64_t id{0};
    std::size_t sent{0};
    std::error_code error;
};

class ConnectionState {
public:
    /**
     * owner_released：本连接物理收口的共享释放记录。Engine 采用路径传入活跃
     * 记录（released=false，责任存活到 fd 真实关闭且 owner 清理）；带句柄
     * CoDial 传入本次预分配的同一记录（与 ReclaimReceipt 同终态）。缺省（如
     * detail 单测的独立 state）从无 backend fd，视为已无责任。
     */
    ConnectionState(
        std::uint64_t id,
        std::size_t inbound_max,
        std::size_t outbound_max,
        std::size_t max_ops,
        std::shared_ptr<std::atomic<bool>> service_sealed,
        std::shared_ptr<ReclaimRecord> owner_released = {},
        std::shared_ptr<TestHooks> hooks = std::make_shared<TestHooks>(),
        std::optional<std::weak_ptr<Reactor>> owner = std::nullopt);

    /**
     * ---- 物理回收观察 ----
     */
    bool OwnerReleased() const noexcept { return m_owner_released->Released(); }

    /**
     * 本连接回收责任的共享记录：ReclaimReceipt 凭它观察同一真源
     * （Released() 与 Connection::Released() 同终态）。
     */
    const std::shared_ptr<ReclaimRecord>& OwnerReleasedRecord() const noexcept { return m_owner_released; }

    /**
     * 仅 owner/控制域在 fd 真实关闭且本连接责任清理后调用；幂等。
     */
    void MarkOwnerReleased() noexcept { m_owner_released->ConfirmReleased(); }

    std::uint64_t Id() const noexcept { return m_id; }

    /**
     * @brief 仅兼容发布前装配的 detail 测试夹具；生产连接在构造时确定 owner。
     */
    void AttachOwner(std::weak_ptr<Reactor> reactor, const std::weak_ptr<ConnCore>&);

    ReadResult TryRead(std::string& out);
    std::error_code TryRead(Buffer& out);
    ReadView View();
    std::error_code Read(Buffer& out, const bbt::coroutine::WaitOptions& options);
    std::tuple<std::size_t, std::error_code> Write(
        std::string_view data,
        const bbt::coroutine::WaitOptions& options,
        bool tls_record = false);
    std::error_code WaitClosed(const bbt::coroutine::WaitOptions& options);
    void PrepareReceiveStorage(std::size_t capacity);
    ReceiveRing::AppendGrant ReserveReceive(std::size_t want);
    ReadResult AppendReceived(std::string_view data);
    bool DeferReceived(std::string_view data);
    bool PreserveCloseTail(std::string_view data);

    TestHooks* Hooks() const noexcept { return m_testHooks.get(); }

    void FinishRead(std::error_code error = {});
    bool TakeReadRetry();
    ReadResult CopyConsume(Buffer& out);
    void FinishReadForTest();
    std::shared_ptr<bbt::coroutine::sync::CoWaiter> CreateReadWaiterForTest();
    bool AddReadWaiterForTest(const std::shared_ptr<bbt::coroutine::sync::CoWaiter>& waiter);

    struct Observation {
        std::size_t readable_bytes;
        std::size_t pending_bytes;
        std::size_t max_bytes;
        std::uint64_t access_generation;
        std::error_code read_error;
        bool read_eof;
        bool read_closed;
    };

    Observation Inspect() const;

private:
    const std::uint64_t m_id;

    /**
     * ring 借用 m_waiters 与 m_ownerWake，二者均须晚于 ring 析构。
     */
    WaitSet m_waiters;
    OwnerWake m_ownerWake;
    ReceiveRing ring;

public:
    /**
     * ---- 接纳（任意线程）----
     */
    std::error_code AcceptFire(std::string_view data);
    std::error_code SubmitWrite(
        std::string_view data,
        std::uint64_t& out_id,
        WriteWait* waiter = nullptr,
        bool tls_record = false);
    std::error_code BindTlsTransport();
    std::error_code TlsAdmission(std::size_t bytes);
    std::error_code WaitTlsAdmission(std::size_t bytes, const bbt::coroutine::WaitOptions& options);
    WriteWait QueryWrite(const WriteWait& waiter);
    std::tuple<std::size_t, std::error_code> CancelWrite(std::uint64_t id, WriteWait& waiter, std::error_code error);

    /**
     * ---- owner：有界发送 ----
     */
    struct SendResult {
        std::size_t bytes{0};
        bool need_write_wait{false};
        bool terminal_changed{false};
        bool capacity_freed{false};
        bool lock_busy{false};
    };

    static constexpr std::size_t kMaxViews = 4;

    /**
     * sink(views,count) 必须非阻塞，返回实际发送字节数或 -1（errno 表达）。
     * 单次调用受 rounds 与 byte_budget 双重约束；每轮独立持锁。
     */
    template <class Sink> SendResult PumpWrites(std::size_t max_rounds, std::size_t byte_budget, Sink&& sink);
    template <class Sink> SendResult TryPumpWrites(std::size_t max_rounds, std::size_t byte_budget, Sink&& sink);

    /**
     * 无分配弹出（vector capacity 在构造时预留）；每次释放 op 额度后锁外通知
     * 容量 waiter，确保 max_ops=1 在 terminal notify 与 drain 之间复查失败后，
     * drain 仍有新事件唤醒。
     */
    bool TryPopTerminal(CompletedWrite& out);

    std::vector<CompletedWrite> DrainTerminal();

    bool HasPendingWrites();

    std::size_t ActiveOpCount();

    bool CanAcceptWrite(std::size_t bytes);

    /**
     * 任意线程：请求封口（立即拒绝新写、保留 reason、唤 owner）。读侧最终 EOF
     * 由 owner 在已 recv hold 全部转入 state 真源后调用 MarkClosed 发布。
     */
    void RequestClose(std::error_code reason);

    bool CloseRequested();

    /**
     * owner/控制域：已 recv hold 已 stage 后才发布最终读 closed 并结算写。
     */
    void MarkClosed(std::error_code reason);

    bool Closed();
    std::error_code CloseReason();
    AcceptanceState Acceptance();

    std::size_t MaxOutboundBytes() const noexcept { return m_outbound_max; }

    std::error_code LastWriteError(std::uint64_t* operation = nullptr);
    std::shared_ptr<bbt::coroutine::sync::CoWaiter> CreateWriteWaiter();
    bool AddWriteWaiter(const std::shared_ptr<bbt::coroutine::sync::CoWaiter>& waiter);

    std::shared_ptr<bbt::coroutine::sync::CoWaiter> CreateCloseWaiter();
    bool AddCloseWaiter(const std::shared_ptr<bbt::coroutine::sync::CoWaiter>& waiter);

    /**
     * 测试接缝：对应 hub Add 成功后调用（在 on_registered 内、等待者
     * 已随 runtime 登记），用于确定性制造「等待已挂起后再触发事件」的
     * 屏障，替代 sleep（正常为空）。与 ReceiveRing 的 AfterAddHook 同模式。
     */
    void ArmReadHookForTest(HookPoint point, std::function<void()> hook);
    void SetWriteAddHookForTest(std::function<void()> hook);
    void SetCloseAddHookForTest(std::function<void()> hook);
    void WakeOwner();

private:
    friend class Connection;
    friend class ConnectionTestAccess;
    std::tuple<std::uintptr_t, std::size_t, std::size_t, std::uint64_t, bool, bool> InspectForTest();
    bool ExerciseReadContentionForTest(const std::function<void()>& during);

    std::size_t PendingCountLocked() const noexcept { return m_pending_terminal.size(); }

    bool AttributeSentLocked(std::size_t bytes);
    void CompleteLocked(WriteEntry& entry, std::error_code error);

    void FailCurrentLocked(std::error_code error);
    void RequestCloseLocked(std::error_code reason);

    class WriteGuard {
    public:
        explicit WriteGuard(ConnectionState& state, bool try_lock = false);
        ~WriteGuard();
        WriteGuard(const WriteGuard&) = delete;
        WriteGuard& operator=(const WriteGuard&) = delete;

        bool OwnsLock() const noexcept { return m_ownsLock; }

        void Unlock() noexcept;

    private:
        ConnectionState& m_state;
        bool m_ownsLock{false};
    };

    template <class Sink>
    SendResult _PumpWrites(std::size_t max_rounds, std::size_t byte_budget, Sink&& sink, bool try_lock);
    bool _TryWriteLock();
    void _UnlockWrite() noexcept;

    std::mutex m_write_mutex;
    std::atomic<bool> m_writeRetry{false};
    boost::circular_buffer<WriteEntry> m_writeIntervals;
    OutboundQueue m_queue;
    std::size_t m_outbound_max;
    std::size_t m_max_ops;
    std::uint64_t m_next_op{1};
    AcceptanceState m_acceptance{AcceptanceState::Open};

    /**
     * 持久关闭 intent（RequestClose 起永久）
     */
    bool m_close_requested{false};
    bool m_tls_transport{false};

    /**
     * ring 读 EOF 是否已发布
     */
    bool m_read_closed_published{false};
    std::error_code m_last_error;
    std::uint64_t m_last_error_op{0};
    std::error_code m_close_reason;
    boost::circular_buffer<CompletedWrite> m_pending_terminal;
    std::shared_ptr<std::atomic<bool>> m_service_sealed;
    std::shared_ptr<ReclaimRecord> m_owner_released;
    std::shared_ptr<TestHooks> m_testHooks;
};

// clang-format off
}
// clang-format on

#include <bbt/infra/net/detail/__TConnectionState.hpp>
