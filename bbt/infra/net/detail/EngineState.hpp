#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>
#include <boost/asio/steady_timer.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/LoadBalancing.hpp>
#include <bbt/infra/net/detail/DriverBinder.hpp>
#include <bbt/infra/net/detail/EngineSupport.hpp>
#include <bbt/infra/net/detail/OptionsNormalize.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>

namespace bbt::infra::net {

class Reactor;
struct Listener;
class EngineImpl;
class HandoffReservation;

void DetailNoteHandlerError(EngineImpl* impl);

/**
 * Engine 拥有计数；连接句柄可在物理回收后继续报告写入拒绝，不延长 Engine 的寿命。
 */
struct EngineMetrics {

    /**
     * 以给定阶段与当前计数拼装公共快照；逐字段 relaxed 采样，不持锁。
     */
    EngineStats Snapshot(EnginePhase phase) const noexcept;

    /**
     * 拨号到达终态记账一次：按 error 分桶 succeeded/failed/cancelled 并退出 inflight。
     */
    void FinishDial(std::error_code error) noexcept;

    std::atomic<std::uint64_t> listeners_active{0};
    std::atomic<std::uint64_t> accept_total{0};
    std::atomic<std::uint64_t> accept_failed_total{0};
    std::atomic<std::uint64_t> accept_handoff_queued{0};
    std::atomic<std::uint64_t> accept_handoff_capacity{0};
    std::atomic<std::uint64_t> accept_handoff_rejected_total{0};
    std::atomic<std::uint64_t> dial_started_total{0};
    std::atomic<std::uint64_t> dial_succeeded_total{0};
    std::atomic<std::uint64_t> dial_failed_total{0};
    std::atomic<std::uint64_t> dial_cancelled_total{0};

    /* 已登记、尚未到达终态的拨号。 */
    std::atomic<std::uint64_t> dial_inflight{0};
    std::atomic<std::uint64_t> connections_created_total{0};

    /* 已登记、尚未请求关闭的连接；retiring 在请求关闭时迁入。 */
    std::atomic<std::uint64_t> connections_active{0};
    std::atomic<std::uint64_t> connections_retiring{0};
    std::atomic<std::uint64_t> connections_reclaimed_total{0};
    std::atomic<std::uint64_t> bytes_read_total{0};
    std::atomic<std::uint64_t> bytes_written_total{0};
    std::atomic<std::uint64_t> pending_write_bytes{0};
    std::atomic<std::uint64_t> write_rejected_total{0};
    std::atomic<std::uint64_t> read_errors_total{0};
    std::atomic<std::uint64_t> write_errors_total{0};
    std::atomic<std::uint64_t> handler_errors_total{0};
};

struct Listener {
    explicit Listener(asio::io_context& context) :
        desc(context)
    {
    }

    TcpWait desc;
    Address local;
    std::atomic<bool> armed{false};
};

class AcceptQueue;

class HandoffReservation {
public:
    ~HandoffReservation();
    HandoffReservation(const HandoffReservation&) = delete;
    HandoffReservation& operator=(const HandoffReservation&) = delete;
    void Commit();

private:
    friend class AcceptQueue;
    HandoffReservation(AcceptQueue& queue, bool counted);
    bool ConsumeCredit();
    AcceptQueue* m_queue;
    std::atomic<bool> m_credit;
};

class EngineControl {
public:
    class Guard {
    public:
        explicit Guard(const EngineControl& control) :
            m_lock(control.Lock())
        {
        }

        Guard(const Guard&) = delete;
        Guard& operator=(const Guard&) = delete;
        Guard(Guard&&) = delete;
        Guard& operator=(Guard&&) = delete;

        void Wait(std::condition_variable& cv, const std::atomic<bool>& sealed)
        {
            cv.wait_for(m_lock, std::chrono::milliseconds(50), [&] { return sealed.load(std::memory_order_acquire); });
        }

    private:
        std::unique_lock<std::mutex> m_lock;
    };

    Guard Acquire() const;
    EnginePhase PhaseLocked(const Guard&) const;
    void PublishPhaseLocked(const Guard&, EnginePhase value);
    void RequestSealLocked(const Guard&);
    bool SealRequestedLocked(const Guard&) const;
    void FinishRunLocked(const Guard&);
    bool RunFinishedLocked(const Guard&) const;
    bool RunActiveLocked(const Guard&) const;
    bool TryClaimRun();
    void NotifyNative();
    void NotifyNativeLocked(const Guard&);
    void WaitCloseLocked(Guard& guard);
    void PublishAddressesLocked(const Guard&, std::vector<Address> local);
    std::vector<Address> AddressesLocked(const Guard&) const;
    void PublishSeal();
    std::shared_ptr<std::atomic<bool>> SealToken() const;
    void NoteOwnerFailure();
    bool OwnerFailed() const;
    result<bool> WaitPhaseSlice(const bbt::coroutine::WaitOptions& options);
    void NotifyPhaseWaiters() noexcept;
    void RecordError(std::error_code error);
    void RecordErrorLocked(const Guard&, std::error_code error);
    std::error_code LastError() const;
    std::error_code LastErrorLocked(const Guard&) const;
    void RecordControlFailure(std::exception_ptr failure);
    std::exception_ptr LastFailure() const;
    bool IsSealed() const;

private:
    std::unique_lock<std::mutex> Lock() const;

    mutable std::mutex m_mutex;
    std::condition_variable control_cv;
    EnginePhase phase{EnginePhase::Idle};
    std::atomic<bool> control_claimed{false};
    bool run_finished{false};
    std::shared_ptr<bbt::coroutine::sync::CoWaiter> phase_signal = bbt::coroutine::sync::CoWaiter::Create();
    std::shared_ptr<std::atomic<bool>> service_sealed = std::make_shared<std::atomic<bool>>(false);
    std::error_code last_error;
    std::exception_ptr control_failure;
    std::vector<Address> local_addresses;
    std::atomic<bool> seal_error{false};
};

class DriverBindings {
public:
    std::error_code Bind(std::size_t count, std::vector<DriverSlot>& out);
    bool HasResidual() const;
    std::vector<DriverSlot> TakeOwnedLocked(const EngineControl::Guard&);
    void PublishLocked(const EngineControl::Guard&, std::vector<DriverSlot> value);
    std::vector<DriverSlot> SnapshotLocked(const EngineControl::Guard&) const;
    std::size_t CountLocked(const EngineControl::Guard&) const;
    DriverSlot SlotLocked(const EngineControl::Guard&, std::size_t index) const;
    std::error_code InjectFailureLocked(const EngineControl::Guard&);
    void OwnerIdsLocked(
        const EngineControl::Guard&,
        std::vector<std::uint64_t>& main,
        std::vector<std::uint64_t>& subs) const;

private:
    std::vector<DriverSlot> slots;
    std::vector<DriverSlot> residual_slots;
};

class ReactorSet {
public:
    void PublishBalancerLocked(const EngineControl::Guard&, std::unique_ptr<LoadBalancer> value);
    void AddLocked(const EngineControl::Guard&, std::shared_ptr<Reactor> reactor);
    void PublishLayoutLocked(const EngineControl::Guard&, bool server);
    std::vector<std::shared_ptr<Reactor>> SnapshotLocked(const EngineControl::Guard&) const;
    std::shared_ptr<Reactor> MainLocked(const EngineControl::Guard&) const;
    std::shared_ptr<Reactor> AtLocked(const EngineControl::Guard&, std::size_t index) const;
    std::vector<std::shared_ptr<Reactor>> SubsLocked(const EngineControl::Guard&) const;
    void ClearLocked(const EngineControl::Guard&);
    std::shared_ptr<Reactor> Select(
        const Address& peer,
        const std::vector<std::shared_ptr<Reactor>>& snapshot,
        const std::atomic<std::uint64_t>& next_conn_id);

private:
    std::vector<std::shared_ptr<Reactor>> reactors;
    std::size_t main_index{static_cast<std::size_t>(-1)};
    std::size_t sub_begin{0};
    std::size_t sub_count{0};
    std::unique_ptr<LoadBalancer> balancer;
    std::mutex balancer_mutex;
};

class ConnectOp : public std::enable_shared_from_this<ConnectOp> {
public:
    ConnectOp(
        std::uint64_t id,
        std::weak_ptr<Reactor> owner,
        bool awaitable,
        const std::shared_ptr<TestHooks>& hooks,
        const std::shared_ptr<EngineMetrics>& metrics);

    std::uint64_t Id() const noexcept { return m_id; }

    ConnectTestSnapshot InspectForTest();
    std::size_t OccupyWaitersForTest(std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>>& keep);
    std::error_code Wait(
        std::shared_ptr<Connection>& out,
        const bbt::coroutine::WaitOptions& options,
        bool allow_retry = false);

private:
    friend class EngineImpl;
    friend class Reactor;
    void Seal(bool owner_stopped = false);
    void AuthorizeDelivery();
    bool Complete(std::shared_ptr<Connection> connection, std::error_code result_error, bool raw);

    const std::uint64_t m_id;
    const std::weak_ptr<Reactor> m_reactor;
    const std::shared_ptr<TestHooks> m_testHooks;
    const std::shared_ptr<EngineMetrics> m_metrics;

    std::mutex m_mutex;
    bool m_done{false};
    bool m_receive_pending;
    bool m_receiver_claimed{false};
    bool m_owner_delivering{false};
    bool m_owner_finished{false};
    std::shared_ptr<Connection> m_connection;
    std::error_code m_error;
    WaitSet m_hub;

    std::atomic<bool> m_cancel_requested{false};

    /* 仅 owner 访问，driver 同步解绑后由控制域接手。 */
    std::unique_ptr<TcpWait> m_descriptor;
    std::unique_ptr<asio::steady_timer> m_timer;
    FdHandle m_delivery_fd;
};

class AcceptQueue {
public:
    AcceptQueue(EngineImpl& engine);
    void EnableLocked(const EngineControl::Guard&, std::size_t capacity);
    bool EnabledLocked(const EngineControl::Guard&) const;
    bool Enabled() const;
    bool RequestStop();
    bool StopRequested() const;
    bool Stopped() const;
    bool TryMarkPosted();
    void RestoreRequestedAfterPostFailure();
    void MarkPhysicallyStopped();
    void SetHooksLocked(const EngineControl::Guard&, const std::shared_ptr<TestHooks>& hooks);
    void Seal();
    void Notify();
    void SealForStop();
    bool AuthorizeDelivery();
    bool TryBeginResume();
    void FinishResume();
    std::shared_ptr<HandoffReservation> TryReserveHandoff();
    void ReleaseHandoffReservation();
    bool CommitHandoff(std::shared_ptr<Connection> connection, const std::shared_ptr<HandoffReservation>& reservation);
    std::error_code WaitAccepted(std::shared_ptr<Connection>& out, const bbt::coroutine::WaitOptions& options);

private:
    /**
     * 在 handoff_mutex 下弹出一条已排队连接并同步 queued 计数；空队列返回空。
     */
    std::shared_ptr<Connection> PopHandoffLocked();

    EngineImpl* m_engine;
    enum class StopStage { Open, Requested, Posted, Done };
    std::atomic<StopStage> m_stopStage{StopStage::Open};
    std::mutex handoff_mutex;
    std::deque<std::shared_ptr<Connection>> handoff;
    std::size_t handoff_capacity{0};
    std::size_t handoff_reserved{0};
    bool handoff_enabled{false};
    bool handoff_closed{false};
    std::atomic<bool> resume_pending{false};
    WaitSet accept_hub;
    std::shared_ptr<TestHooks> m_testHooks;
};

class EngineImpl : public std::enable_shared_from_this<EngineImpl> {
public:
    explicit EngineImpl(std::shared_ptr<RawHandler> raw_handler);
    EngineImpl(const EngineImpl&) = delete;
    EngineImpl& operator=(const EngineImpl&) = delete;
    std::error_code Close() noexcept;
    void Shutdown() noexcept;
    EnginePhase Phase() const noexcept;
    std::error_code EnableAcceptHandoff(std::size_t capacity);
    std::error_code Run(const EngineConfig& config);
    std::error_code FinalizeNative() noexcept;
    std::error_code RunImpl(const EngineConfig& config);
    std::error_code LocalAddresses(std::vector<Address>& out) const;
    std::size_t CountConnections() const;
    std::error_code ReactorOwnerIds(
        std::vector<std::uint64_t>& main_owners,
        std::vector<std::uint64_t>& sub_owners) const;
    result<void> CoWaitRunning(const bbt::coroutine::WaitOptions& options);
    std::error_code CoWaitAccepted(std::shared_ptr<Connection>& out, const bbt::coroutine::WaitOptions& options);
    std::error_code StartConnect(const Address& address, std::shared_ptr<ConnectOp>& out, bool awaitable);

    std::shared_ptr<RawHandler> Handler() const { return handler; }

    NormalizedOptions Options() const { return options; }

    std::shared_ptr<TestHooks> Hooks() const { return test_hooks; }

    const std::shared_ptr<EngineMetrics>& Metrics() const noexcept { return metrics; }

    std::shared_ptr<std::atomic<bool>> SealToken() const { return control.SealToken(); }

    std::uint64_t NextConnectionId() { return next_conn_id.fetch_add(1, std::memory_order_relaxed); }

    void AddConnection();

    void RemoveConnection();

    bool AcceptEnabled() const { return accepts.Enabled(); }

    bool AcceptStopRequested() const { return accepts.StopRequested(); }

    bool AuthorizeAccept() { return accepts.AuthorizeDelivery(); }

    void ReleaseConnects(std::size_t count) { connect_count.fetch_sub(count); }

    std::shared_ptr<Reactor> MainReactor();
    void ResumeAcceptIfFree();
    std::shared_ptr<Reactor> PickSub(const Address& peer);
    void TryPostAcceptStop(const std::shared_ptr<Reactor>& main);
    void MarkAcceptStopDone();
    void SealService();

    std::shared_ptr<HandoffReservation> TryReserveHandoff() { return accepts.TryReserveHandoff(); }

    bool CommitHandoff(std::shared_ptr<Connection> connection, const std::shared_ptr<HandoffReservation>& reservation)
    {
        return accepts.CommitHandoff(std::move(connection), reservation);
    }

    void RecordError(std::error_code error) { control.RecordError(error); }

    void NoteHandlerError() { metrics->handler_errors_total.fetch_add(1, std::memory_order_relaxed); }

    std::size_t HandlerErrorCount() const { return metrics->handler_errors_total.load(std::memory_order_relaxed); }

    std::error_code LastError() const { return control.LastError(); }

    void RecordControlFailure(std::exception_ptr error) { control.RecordControlFailure(std::move(error)); }

    std::exception_ptr LastFailure() const { return control.LastFailure(); }

    bool IsSealed() const { return control.IsSealed(); }

    void NotifyPhaseWaiters() { control.NotifyPhaseWaiters(); }

    void InvokeHook(HookPoint point) const;

    bool TakeFault(FaultPoint point) const { return test_hooks && test_hooks->TakeFault(point); }

    std::int64_t DelayCount(DelayPoint point) const { return test_hooks ? test_hooks->Delay(point).count() : 0; }

    // 仅测试装配：在 Idle 且尚未构造 Reactor 时串行调用，供 Reactor 快照钩子槽。
    void PrepareHooksForTest();

private:
    std::error_code SealOwnersNative();
    std::error_code ReclaimNative();
    std::shared_ptr<RawHandler> handler;
    const std::shared_ptr<EngineMetrics> metrics = std::make_shared<EngineMetrics>();
    EngineControl control;
    bool finalize_active{false}; // 由 control 保护。
    // Run 和 FinalizeNative 串行消费同一批回执。解绑后不再投递 owner 工作。
    std::vector<std::shared_future<std::error_code>> owner_seals;
    bool owner_seals_settled{false};
    DriverBindings bindings;
    ReactorSet owners;
    AcceptQueue accepts;

    /* 准入在 control 锁下串行，全局只记数量。释放额度由所属 Reactor 负责。 */
    std::size_t connect_limit{1024};
    std::uint64_t next_connect_id{1};
    std::atomic<std::size_t> connect_count{0};
    std::atomic<std::uint64_t> next_conn_id{1};
    std::atomic<std::size_t> conn_count{0};
    NormalizedOptions options;
    std::shared_ptr<TestHooks> test_hooks;
    friend class Engine;
    friend struct CoAccess;
    friend class EngineTestAccess;
    std::error_code InjectDriverFailureForTest();
    void RestrictConnectCapacityForTest(std::size_t limit);
    std::shared_ptr<ConnectOp> FindConnectForTest(std::uint64_t id);
    struct EngineTestSnapshot InspectForTest();
    struct ConnectTestSnapshot InspectConnectForTest(std::uint64_t id);
    void DelayForTest(std::size_t point, std::chrono::milliseconds delay);
    void ArmHookForTest(std::size_t point, std::function<void()> hook, bool once);
    void ArmFaultForTest(std::size_t point);
    std::size_t OccupyConnectWaitersForTest(
        std::uint64_t id,
        std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>>& keep);
    void RequestOwnerPumpForTest();
    void OverrideWaitOnceForTest(int status);
    void ClearConnectInjectionForTest();
};

Error WaitRunningError(const std::error_code& error);

// clang-format off
}
// clang-format on
