#include <bbt/infra/net/detail/EngineState.hpp>
#include <bbt/infra/net/detail/Reactor.hpp>
#include <bbt/infra/net/Engine.hpp>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <exception>
#include <functional>
#include <stdexcept>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <unistd.h>

#include <boost/asio/post.hpp>
#include <boost/asio/posix/stream_descriptor.hpp>
#include <boost/asio/steady_timer.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/infra/common/detail/CloseWait.hpp>
#include <bbt/infra/net/LoadBalancing.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/detail/DriverBinder.hpp>
#include <bbt/infra/net/detail/OptionsNormalize.hpp>
#include <bbt/infra/net/detail/ReactorDriver.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>

namespace bbt::infra::net {

std::unique_lock<std::mutex> EngineControl::Lock() const
{
    return std::unique_lock<std::mutex>(m_mutex);
}

EngineStats EngineMetrics::Snapshot(EnginePhase phase) const noexcept
{
    EngineStats stats;
    stats.phase = phase;
    stats.listeners_active = listeners_active.load(std::memory_order_relaxed);
    stats.accept_total = accept_total.load(std::memory_order_relaxed);
    stats.accept_failed_total = accept_failed_total.load(std::memory_order_relaxed);
    stats.accept_handoff_queued = accept_handoff_queued.load(std::memory_order_relaxed);
    stats.accept_handoff_capacity = accept_handoff_capacity.load(std::memory_order_relaxed);
    stats.accept_handoff_rejected_total = accept_handoff_rejected_total.load(std::memory_order_relaxed);
    stats.dial_started_total = dial_started_total.load(std::memory_order_relaxed);
    stats.dial_succeeded_total = dial_succeeded_total.load(std::memory_order_relaxed);
    stats.dial_failed_total = dial_failed_total.load(std::memory_order_relaxed);
    stats.dial_cancelled_total = dial_cancelled_total.load(std::memory_order_relaxed);
    stats.dial_inflight = dial_inflight.load(std::memory_order_relaxed);
    stats.connections_created_total = connections_created_total.load(std::memory_order_relaxed);
    stats.connections_active = connections_active.load(std::memory_order_relaxed);
    stats.connections_retiring = connections_retiring.load(std::memory_order_relaxed);
    stats.connections_reclaimed_total = connections_reclaimed_total.load(std::memory_order_relaxed);
    stats.bytes_read_total = bytes_read_total.load(std::memory_order_relaxed);
    stats.bytes_written_total = bytes_written_total.load(std::memory_order_relaxed);
    stats.pending_write_bytes = pending_write_bytes.load(std::memory_order_relaxed);
    stats.write_rejected_total = write_rejected_total.load(std::memory_order_relaxed);
    stats.read_errors_total = read_errors_total.load(std::memory_order_relaxed);
    stats.write_errors_total = write_errors_total.load(std::memory_order_relaxed);
    stats.handler_errors_total = handler_errors_total.load(std::memory_order_relaxed);
    return stats;
}

void EngineMetrics::FinishDial(std::error_code error) noexcept
{
    if (!error) {
        dial_succeeded_total.fetch_add(1, std::memory_order_relaxed);
    } else if (error == std::errc::operation_canceled) {
        dial_cancelled_total.fetch_add(1, std::memory_order_relaxed);
    } else {
        dial_failed_total.fetch_add(1, std::memory_order_relaxed);
    }
    dial_inflight.fetch_sub(1, std::memory_order_relaxed);
}

void EngineImpl::AddConnection()
{
    metrics->connections_created_total.fetch_add(1, std::memory_order_relaxed);
    metrics->connections_active.fetch_add(1, std::memory_order_relaxed);
    conn_count.fetch_add(1, std::memory_order_relaxed);
}

void EngineImpl::RemoveConnection()
{
    conn_count.fetch_sub(1, std::memory_order_relaxed);
}

void EngineImpl::InvokeHook(HookPoint point) const
{
    if (test_hooks)
        test_hooks->Invoke(point);
}

void EngineImpl::PrepareHooksForTest()
{
    // Run 夹具通过 ClearConnectInjection 装配；直构夹具须在构造 Reactor 前显式装配。
    // 后续 setter 只修改 TestHooks 内部槽，连接持有的 shared_ptr 始终不变。
    if (!test_hooks) {
        auto guard = control.Acquire();
        if (control.PhaseLocked(guard) != EnginePhase::Idle)
            throw std::logic_error("test hooks must be installed before Run");
        test_hooks = std::make_shared<TestHooks>();
        accepts.SetHooksLocked(guard, test_hooks);
    }
}

std::error_code EngineImpl::InjectDriverFailureForTest()
{
    auto guard = control.Acquire();
    if (control.PhaseLocked(guard) != EnginePhase::Running)
        return std::make_error_code(std::errc::operation_not_permitted);
    return bindings.InjectFailureLocked(guard);
}

void EngineImpl::RestrictConnectCapacityForTest(std::size_t limit)
{
    auto guard = control.Acquire();
    connect_limit = std::max<std::size_t>(1, limit);
}

EngineTestSnapshot EngineImpl::InspectForTest()
{
    EngineTestSnapshot snapshot;
    std::vector<std::shared_ptr<Reactor>> owners;
    {
        auto guard = control.Acquire();
        owners = this->owners.SnapshotLocked(guard);
        snapshot.m_connects = connect_count.load();
    }
    for (auto& owner : owners) {
        owner->InspectConnectsForTest(snapshot);
        snapshot.m_connections += owner->ConnCount();
        snapshot.m_dirty += owner->DirtyCount();
        if (snapshot.m_firstFd < 0)
            snapshot.m_firstFd = owner->FirstConnFd();
    }
    return snapshot;
}

std::shared_ptr<ConnectOp> EngineImpl::FindConnectForTest(std::uint64_t id)
{
    auto guard = control.Acquire();
    for (std::size_t index = 0; auto owner = owners.AtLocked(guard, index); ++index) {
        if (auto op = owner->FindConnectForTest(id)) {
            return op;
        }
    }
    return {};
}

ConnectTestSnapshot EngineImpl::InspectConnectForTest(std::uint64_t id)
{
    auto op = FindConnectForTest(id);
    return op ? op->InspectForTest() : ConnectTestSnapshot{};
}

void EngineImpl::DelayForTest(std::size_t point, std::chrono::milliseconds delay)
{
    PrepareHooksForTest();
    test_hooks->DelayAt(static_cast<DelayPoint>(point), delay);
}

void EngineImpl::ArmHookForTest(std::size_t point, std::function<void()> hook, bool once)
{
    PrepareHooksForTest();
    const auto hook_point = static_cast<HookPoint>(point);
    switch (hook_point) {
    case HookPoint::BeforeCallbackAuthorization:
    case HookPoint::AfterCallbackAuthorization:
    case HookPoint::AfterReceiveCommit:
    case HookPoint::AfterDirtyWeakLock:
    case HookPoint::AfterDirtyUnlinkBeforeErase:
    case HookPoint::BeforeShutdownStage:
    case HookPoint::BeforeWriteReadyPump:
    case HookPoint::BeforeDriverPost:
    case HookPoint::BeforeConnectStartAuthorization: {
        std::vector<std::shared_ptr<Reactor>> owners;
        {
            auto guard = control.Acquire();
            owners = this->owners.SnapshotLocked(guard);
        }
        for (auto& owner : owners)
            owner->ArmHookForTest(hook_point, hook, once);
        break;
    }
    default:
        test_hooks->Arm(hook_point, std::move(hook), once);
        break;
    }
}

void EngineImpl::ArmFaultForTest(std::size_t point)
{
    PrepareHooksForTest();
    test_hooks->FailOnce(static_cast<FaultPoint>(point));
}

std::size_t EngineImpl::OccupyConnectWaitersForTest(
    std::uint64_t id,
    std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>>& keep)
{
    auto op = FindConnectForTest(id);
    return op ? op->OccupyWaitersForTest(keep) : 0;
}

void EngineImpl::RequestOwnerPumpForTest()
{
    std::vector<std::shared_ptr<Reactor>> owners;
    {
        auto guard = control.Acquire();
        owners = this->owners.SnapshotLocked(guard);
    }
    for (auto& owner : owners)
        owner->KickPumpOwner();
}

void EngineImpl::OverrideWaitOnceForTest(int status)
{
    PrepareHooksForTest();
    test_hooks->OverrideConnectWaitOnce(status);
}

void EngineImpl::ClearConnectInjectionForTest()
{
    PrepareHooksForTest();
    test_hooks->ClearConnectInjection();
}

constexpr std::size_t kMaxConnectOps = 1024;

void DetailNoteHandlerError(EngineImpl* impl)
{
    impl->NoteHandlerError();
}

Error WaitRunningError(const std::error_code& error)
{
    if (!error) {
        return MakeError(ErrorCode::Closed, "engine: stopped before running");
    }
    if (error == std::errc::operation_not_permitted) {
        return MakeError(ErrorCode::InvalidContext, "engine: run rejected by execution domain");
    }
    if (error == std::errc::operation_not_supported) {
        return MakeError(ErrorCode::RuntimeUnavailable, "engine: runtime unavailable");
    }
    if (error == std::errc::device_or_resource_busy) {
        return MakeError(ErrorCode::Overloaded, "engine: resource busy");
    }
    if (error == std::errc::operation_canceled) {
        return MakeError(ErrorCode::Cancelled, "engine: run canceled");
    }
    if (error == std::errc::timed_out) {
        return MakeError(ErrorCode::TimedOut, "engine: run timed out");
    }
    if (error == std::errc::invalid_argument) {
        return MakeError(ErrorCode::InvalidArgument, "engine: invalid run configuration");
    }
    return MakeError(ErrorCode::RuntimeUnavailable, "engine: " + error.message());
}

EngineControl::Guard EngineControl::Acquire() const
{
    return Guard(*this);
}

EnginePhase EngineControl::PhaseLocked(const Guard&) const
{
    return phase;
}

void EngineControl::PublishPhaseLocked(const Guard&, EnginePhase value)
{
    phase = value;
}

void EngineControl::RequestSealLocked(const Guard&)
{
    PublishSeal();
}

bool EngineControl::SealRequestedLocked(const Guard&) const
{
    return IsSealed();
}

void EngineControl::FinishRunLocked(const Guard&)
{
    run_finished = true;
}

bool EngineControl::RunFinishedLocked(const Guard&) const
{
    return run_finished;
}

bool EngineControl::RunActiveLocked(const Guard&) const
{
    return control_claimed.load() && !run_finished;
}

bool EngineControl::TryClaimRun()
{
    bool expected = false;
    return control_claimed.compare_exchange_strong(expected, true);
}

void EngineControl::NotifyNative()
{
    control_cv.notify_all();
}

void EngineControl::NotifyNativeLocked(const Guard&)
{
    control_cv.notify_all();
}

void EngineControl::WaitCloseLocked(Guard& guard)
{
    guard.Wait(control_cv, *service_sealed);
}

void EngineControl::PublishAddressesLocked(const Guard&, std::vector<Address> local)
{
    local_addresses = std::move(local);
}

std::vector<Address> EngineControl::AddressesLocked(const Guard&) const
{
    return local_addresses;
}

void EngineControl::PublishSeal()
{
    if (service_sealed)
        service_sealed->store(true, std::memory_order_release);
}

std::shared_ptr<std::atomic<bool>> EngineControl::SealToken() const
{
    return service_sealed;
}

void EngineControl::NoteOwnerFailure()
{
    seal_error.store(true);
}

bool EngineControl::OwnerFailed() const
{
    return seal_error.load();
}

result<bool> EngineControl::WaitPhaseSlice(const bbt::coroutine::WaitOptions& options)
{
    return bbt::infra::detail::WaitCloseSlice(phase_signal, bbt::infra::detail::NextCloseSlice(options.deadline));
}

void EngineControl::NotifyPhaseWaiters() noexcept
{
    try {
        if (phase_signal) {
            phase_signal->Notify();
        }
    } catch (...) {
    }
}

void EngineControl::RecordError(std::error_code error)
{
    if (!error)
        return;
    auto guard = Acquire();
    RecordErrorLocked(guard, error);
}

void EngineControl::RecordErrorLocked(const Guard&, std::error_code error)
{
    if (error && !last_error)
        last_error = error;
}

std::error_code EngineControl::LastError() const
{
    auto guard = Acquire();
    return LastErrorLocked(guard);
}

std::error_code EngineControl::LastErrorLocked(const Guard&) const
{
    return last_error;
}

void EngineControl::RecordControlFailure(std::exception_ptr failure)
{
    auto guard = Acquire();
    if (!control_failure) {
        control_failure = std::move(failure);
    }
}

std::exception_ptr EngineControl::LastFailure() const
{
    auto guard = Acquire();
    return control_failure;
}

bool EngineControl::IsSealed() const
{
    return service_sealed && service_sealed->load(std::memory_order_acquire);
}

std::error_code DriverBindings::Bind(std::size_t count, std::vector<DriverSlot>& out)
{
    return DriverBinder::BindSlots(count, out, &residual_slots);
}

bool DriverBindings::HasResidual() const
{
    return !residual_slots.empty();
}

std::vector<DriverSlot> DriverBindings::TakeOwnedLocked(const EngineControl::Guard&)
{
    // 绑定成功、绑定回滚残留互斥。清理交接不分配内存。
    std::vector<DriverSlot> result;
    result.swap(slots.empty() ? residual_slots : slots);
    return result;
}

void DriverBindings::PublishLocked(const EngineControl::Guard&, std::vector<DriverSlot> value)
{
    slots = std::move(value);
}

std::vector<DriverSlot> DriverBindings::SnapshotLocked(const EngineControl::Guard&) const
{
    return slots;
}

std::error_code DriverBindings::InjectFailureLocked(const EngineControl::Guard&)
{
    if (slots.empty())
        return std::make_error_code(std::errc::operation_not_permitted);
    slots.back().driver->InjectTickFailureOnce();
    return {};
}

void DriverBindings::OwnerIdsLocked(
    const EngineControl::Guard&,
    std::vector<std::uint64_t>& main,
    std::vector<std::uint64_t>& subs) const
{
    for (const auto& slot : slots) {
        (slot.main_owner ? main : subs).push_back(slot.processer_id);
    }
}

void ReactorSet::PublishBalancerLocked(const EngineControl::Guard&, std::unique_ptr<LoadBalancer> value)
{
    balancer = std::move(value);
}

void ReactorSet::AddLocked(const EngineControl::Guard&, std::shared_ptr<Reactor> reactor)
{
    reactors.push_back(std::move(reactor));
}

void ReactorSet::PublishLayoutLocked(const EngineControl::Guard&, bool server)
{
    main_index = server ? 0 : static_cast<std::size_t>(-1);
    sub_begin = server ? 1 : 0;
    sub_count = reactors.size() - sub_begin;
}

std::size_t DriverBindings::CountLocked(const EngineControl::Guard&) const
{
    return slots.size();
}

DriverSlot DriverBindings::SlotLocked(const EngineControl::Guard&, std::size_t index) const
{
    return slots[index];
}

std::vector<std::shared_ptr<Reactor>> ReactorSet::SnapshotLocked(const EngineControl::Guard&) const
{
    return reactors;
}

std::shared_ptr<Reactor> ReactorSet::MainLocked(const EngineControl::Guard&) const
{
    return main_index < reactors.size() ? reactors[main_index] : nullptr;
}

std::shared_ptr<Reactor> ReactorSet::AtLocked(const EngineControl::Guard&, std::size_t index) const
{
    return index < reactors.size() ? reactors[index] : nullptr;
}

std::vector<std::shared_ptr<Reactor>> ReactorSet::SubsLocked(const EngineControl::Guard&) const
{
    return {reactors.begin() + sub_begin, reactors.begin() + sub_begin + sub_count};
}

void ReactorSet::ClearLocked(const EngineControl::Guard&)
{
    reactors.clear();
    main_index = static_cast<std::size_t>(-1);
    sub_begin = 0;
    sub_count = 0;
}

std::shared_ptr<Reactor> ReactorSet::Select(
    const Address& peer,
    const std::vector<std::shared_ptr<Reactor>>& snapshot,
    const std::atomic<std::uint64_t>& next_conn_id)
{
    if (snapshot.empty()) {
        return nullptr;
    }
    /**
     * Select 不挂起也不重入；按调用线程复用容量，仍先采样成员数再取
     * balancer_mutex，避免把 Reactor 的成员锁嵌入选择器锁。
     */
    thread_local std::vector<std::uint64_t> counts;
    counts.clear();
    counts.reserve(snapshot.size());
    for (auto& reactor : snapshot) {
        counts.push_back(reactor->ConnCount());
    }
    std::lock_guard<std::mutex> balancer_lock(balancer_mutex);
    if (balancer) {
        std::error_code error;
        const std::size_t index = balancer->Next(peer, counts, error);
        if (!error && index < snapshot.size()) {
            return snapshot[index];
        }
    }
    return snapshot[next_conn_id.load() % snapshot.size()];
}

ConnectOp::ConnectOp(
    std::uint64_t id,
    std::weak_ptr<Reactor> owner,
    bool awaitable,
    const std::shared_ptr<TestHooks>& hooks,
    const std::shared_ptr<EngineMetrics>& metrics) :
    m_id(id),
    m_reactor(std::move(owner)),
    m_testHooks(hooks),
    m_metrics(metrics),
    m_receive_pending(awaitable)
{
}

void ConnectOp::Seal(bool owner_stopped)
{
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_done || (m_owner_delivering && !owner_stopped)) {
            return;
        }
        m_done = true;
        m_error = std::make_error_code(std::errc::operation_canceled);
        m_metrics->FinishDial(m_error);
    }
    m_hub.Notify(WaitLane::Connect);
}

void ConnectOp::AuthorizeDelivery()
{
    std::lock_guard<std::mutex> lock(m_mutex);
    m_owner_delivering = true;
}

ConnectTestSnapshot ConnectOp::InspectForTest()
{
    std::lock_guard<std::mutex> lock(m_mutex);
    return {true, m_done, m_receiver_claimed};
}

std::size_t ConnectOp::OccupyWaitersForTest(std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>>& keep)
{
    std::size_t added = 0;
    for (std::size_t i = 0; i < WaitSet::kMaxWaiters + 1; ++i) {
        auto waiter = CreateWaiter(m_testHooks);
        if (!m_hub.Add(WaitLane::Connect, waiter))
            break;
        keep.push_back(std::move(waiter));
        ++added;
    }
    return added;
}

bool ConnectOp::Complete(std::shared_ptr<Connection> connection, std::error_code error, bool raw)
{
    bool delivered;
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_done) {
            return false;
        }
        m_done = true;
        delivered = raw || m_receive_pending;
        if (delivered) {
            if (!raw) {
                m_connection = std::move(connection);
            }
            m_error = error;
        } else {
            m_error = std::make_error_code(std::errc::operation_canceled);
        }
        m_metrics->FinishDial(m_error);
    }
    m_hub.Notify(WaitLane::Connect);
    return delivered;
}

std::error_code ConnectOp::Wait(
    std::shared_ptr<Connection>& out,
    const bbt::coroutine::WaitOptions& options,
    bool allow_retry)
{
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_receiver_claimed) {
            return std::make_error_code(std::errc::device_or_resource_busy);
        }
        if (!m_receive_pending) {
            return std::make_error_code(std::errc::invalid_argument);
        }
        m_receiver_claimed = true;
    }

    auto take_ready = [&]() -> std::optional<std::error_code> {
        std::shared_ptr<Connection> connection;
        std::error_code error;
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            if (!m_done) {
                return std::nullopt;
            }
            m_receive_pending = false;
            m_receiver_claimed = false;
            connection = std::move(m_connection);
            error = m_error;
        }
        if (auto owner = m_reactor.lock()) {
            owner->RetireConnect(*this);
        }
        if (error) {
            return error;
        }
        if (!connection) {
            return std::make_error_code(std::errc::operation_canceled);
        }
        out = std::move(connection);
        return std::error_code{};
    };

    auto abandon = [&](bool retry) {
        std::shared_ptr<Connection> orphan;
        bool cancel;
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_receiver_claimed = false;
            if (retry && !m_done) {
                return;
            }
            m_receive_pending = false;
            orphan = std::move(m_connection);
            cancel = !m_done;
            if (cancel) {
                m_cancel_requested.store(true);
            }
        }
        if (orphan) {
            (void)orphan->Close(std::make_error_code(std::errc::operation_canceled));
        }
        if (auto owner = m_reactor.lock()) {
            if (cancel) {
                owner->RequestConnectCancel(shared_from_this());
            } else {
                owner->RetireConnect(*this);
            }
        }
    };

    for (;;) {
        if (auto ready = take_ready()) {
            return *ready;
        }
        const int injected = m_testHooks ? m_testHooks->TakeConnectWaitStatus() : -1;
        auto status = static_cast<bbt::coroutine::WaitStatus>(injected);
        if (injected < 0 || status == bbt::coroutine::WaitStatus::Completed) {
            WaitChangeResult wait;
            try {
                wait = WaitChange(
                    m_hub,
                    WaitLane::Connect,
                    options,
                    [&] {
                        std::lock_guard<std::mutex> lock(m_mutex);
                        return m_done;
                    },
                    m_testHooks);
            } catch (...) {

                /**
                 * 只有私有测试接缝能在等待者分配失败后重新领取。
                 */
                abandon(allow_retry);
                return std::make_error_code(std::errc::not_enough_memory);
            }
            if (wait.problem != WaitProblem::None) {
                if (auto ready = take_ready()) {
                    return *ready ? std::make_error_code(std::errc::no_buffer_space) : std::error_code{};
                }
                abandon(false);
                return std::make_error_code(std::errc::no_buffer_space);
            }
            status = wait.status;
        }
        if (status != bbt::coroutine::WaitStatus::Completed) {

            /**
             * 等待仲裁已终结，晚到的连接归 owner 回收。
             */
            abandon(false);
            return WaitStatusError(status);
        }
    }
}

AcceptQueue::AcceptQueue(EngineImpl& engine)
{
    m_engine = &engine;
}

void AcceptQueue::EnableLocked(const EngineControl::Guard&, std::size_t capacity)
{
    handoff_capacity = capacity;
    handoff_enabled = true;
    m_engine->Metrics()->accept_handoff_capacity.store(capacity, std::memory_order_relaxed);
}

bool AcceptQueue::EnabledLocked(const EngineControl::Guard&) const
{
    return handoff_enabled;
}

bool AcceptQueue::Enabled() const
{
    return handoff_enabled;
}

bool AcceptQueue::RequestStop()
{
    auto expected = StopStage::Open;
    return m_stopStage.compare_exchange_strong(
        expected, StopStage::Requested, std::memory_order_acq_rel, std::memory_order_acquire);
}

bool AcceptQueue::StopRequested() const
{
    return m_stopStage.load(std::memory_order_acquire) != StopStage::Open;
}

bool AcceptQueue::Stopped() const
{
    return m_stopStage.load(std::memory_order_acquire) == StopStage::Done;
}

bool AcceptQueue::TryMarkPosted()
{
    auto expected = StopStage::Requested;
    return m_stopStage.compare_exchange_strong(
        expected, StopStage::Posted, std::memory_order_acq_rel, std::memory_order_acquire);
}

void AcceptQueue::RestoreRequestedAfterPostFailure()
{
    // owner 可能已物理停服；失败回退不能覆盖并发发布的 Done。
    auto expected = StopStage::Posted;
    (void)m_stopStage.compare_exchange_strong(
        expected, StopStage::Requested, std::memory_order_acq_rel, std::memory_order_acquire);
}

void AcceptQueue::MarkPhysicallyStopped()
{
    m_stopStage.store(StopStage::Done, std::memory_order_release);
}

void AcceptQueue::SetHooksLocked(const EngineControl::Guard&, const std::shared_ptr<TestHooks>& hooks)
{
    m_testHooks = hooks;
}

void AcceptQueue::Seal()
{
    std::deque<std::shared_ptr<Connection>> undelivered;
    {
        std::lock_guard<std::mutex> lock(handoff_mutex);
        handoff_closed = true;
        handoff_reserved = 0;
        undelivered.swap(handoff);
        m_engine->Metrics()->accept_handoff_queued.store(0, std::memory_order_relaxed);
    }
    for (auto& connection : undelivered)
        (void)connection->Close(std::make_error_code(std::errc::operation_canceled));
}

void AcceptQueue::Notify()
{
    accept_hub.Notify(WaitLane::Accept);
}

void AcceptQueue::SealForStop()
{
    {
        std::lock_guard<std::mutex> lock(handoff_mutex);
        handoff_closed = true;
        handoff_reserved = 0;
    }
    accept_hub.Notify(WaitLane::Accept);
    for (;;) {
        std::shared_ptr<Connection> connection;
        {
            std::lock_guard<std::mutex> lock(handoff_mutex);
            connection = PopHandoffLocked();
        }
        if (!connection)
            break;
        (void)connection->Close(std::make_error_code(std::errc::operation_canceled));
    }
}

bool AcceptQueue::AuthorizeDelivery()
{
    std::lock_guard<std::mutex> lock(handoff_mutex);
    return !handoff_closed && !m_engine->IsSealed();
}

bool AcceptQueue::TryBeginResume()
{
    return !resume_pending.exchange(true);
}

void AcceptQueue::FinishResume()
{
    resume_pending.store(false);
}

std::shared_ptr<HandoffReservation> AcceptQueue::TryReserveHandoff()
{
    std::lock_guard<std::mutex> lock(handoff_mutex);
    if (handoff_closed || m_engine->IsSealed()) {

        /**
             * RequestClose/Seal 与 accept 共门
             */
        return nullptr;
    }
    if (!handoff_enabled) {
        auto reservation = std::shared_ptr<HandoffReservation>(new HandoffReservation(*this, false));
        return reservation;
    }
    if (handoff.size() + handoff_reserved >= handoff_capacity) {
        m_engine->Metrics()->accept_handoff_rejected_total.fetch_add(1, std::memory_order_relaxed);
        return nullptr;
    }
    ++handoff_reserved;
    auto reservation = std::shared_ptr<HandoffReservation>(new HandoffReservation(*this, true));
    return reservation;
}

void AcceptQueue::ReleaseHandoffReservation()
{
    {
        std::lock_guard<std::mutex> lock(handoff_mutex);
        if (handoff_closed) {
            return;
        }
        if (handoff_reserved > 0) {
            --handoff_reserved;
        }
    }
    m_engine->ResumeAcceptIfFree();
}

bool AcceptQueue::CommitHandoff(
    std::shared_ptr<Connection> connection,
    const std::shared_ptr<HandoffReservation>& reservation)
{
    {
        std::lock_guard<std::mutex> lock(handoff_mutex);
        const auto& metrics = m_engine->Metrics();
        if (!handoff_enabled || handoff_closed || (reservation && !reservation->ConsumeCredit())) {
            metrics->accept_handoff_rejected_total.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        if (handoff_reserved > 0) {
            --handoff_reserved;
        }
        handoff.push_back(std::move(connection));
        metrics->accept_handoff_queued.store(handoff.size(), std::memory_order_relaxed);
    }
    accept_hub.Notify(WaitLane::Accept);
    return true;
}

std::shared_ptr<Connection> AcceptQueue::PopHandoffLocked()
{
    if (handoff.empty())
        return {};
    auto connection = std::move(handoff.front());
    handoff.pop_front();
    m_engine->Metrics()->accept_handoff_queued.store(handoff.size(), std::memory_order_relaxed);
    return connection;
}

std::error_code AcceptQueue::WaitAccepted(std::shared_ptr<Connection>& out, const bbt::coroutine::WaitOptions& options)
{
    for (;;) {
        std::shared_ptr<Connection> popped;
        bool sealed = false;
        {
            std::lock_guard<std::mutex> lock(handoff_mutex);
            if (!handoff_closed && !handoff.empty()) {
                popped = PopHandoffLocked();
            } else {
                sealed = m_engine->IsSealed() || StopRequested();
            }
        }

        /**
         * 以本次实际弹出的连接判断成功；调用者原有的 out 有效不算。
         */
        if (popped) {
            out = popped;
            m_engine->ResumeAcceptIfFree();
            return {};
        }
        if (sealed) {
            return std::make_error_code(std::errc::operation_canceled);
        }
        const auto wait = WaitChange(
            accept_hub,
            WaitLane::Accept,
            options,
            [&] {
                std::lock_guard<std::mutex> lock(handoff_mutex);
                return !handoff.empty() || m_engine->IsSealed() || StopRequested();
            },
            m_testHooks,
            [&] { m_engine->InvokeHook(HookPoint::AfterAcceptRegistered); });
        const bool add_failed = wait.problem != WaitProblem::None;
        const auto status = wait.status;
        if (add_failed) {
            return std::make_error_code(std::errc::no_buffer_space);
        }
        if (status != bbt::coroutine::WaitStatus::Completed) {
            return WaitStatusError(status);
        }
    }
}

HandoffReservation::HandoffReservation(AcceptQueue& queue, bool counted) :
    m_queue(&queue),
    m_credit(counted)
{
}

bool HandoffReservation::ConsumeCredit()
{
    return m_credit.exchange(false);
}

void HandoffReservation::Commit()
{
    (void)ConsumeCredit();
}

HandoffReservation::~HandoffReservation()
{
    if (ConsumeCredit())
        m_queue->ReleaseHandoffReservation();
}

EngineImpl::EngineImpl(std::shared_ptr<RawHandler> raw_handler) :
    handler(std::move(raw_handler)),
    accepts(*this)
{
}

void EngineImpl::SealService()
{
    {
        auto guard = control.Acquire();
        control.PublishSeal();
    }
    accepts.Seal();
    for (std::size_t index = 0;; ++index) {
        std::shared_ptr<Reactor> reactor;
        {
            auto guard = control.Acquire();
            reactor = owners.AtLocked(guard, index);
        }
        if (!reactor) {
            break;
        }
        reactor->SealConnectWaiters();
    }
    accepts.Notify();
}

void EngineImpl::MarkAcceptStopDone()
{
    accepts.MarkPhysicallyStopped();
    auto guard = control.Acquire();
    control.NotifyNativeLocked(guard);
}

std::shared_ptr<Reactor> EngineImpl::MainReactor()
{
    auto guard = control.Acquire();
    return owners.MainLocked(guard);
}

std::error_code EngineImpl::Close() noexcept
{
    auto impl = shared_from_this();
    if (!impl) {
        return {};
    }
    try {
        {
            auto guard = control.Acquire();
            control.RequestSealLocked(guard);
        }
        SealService();
        control.NotifyNative();
    } catch (...) {
    }
    return {};
}

void EngineImpl::Shutdown() noexcept
{
    auto impl = shared_from_this();
    if (!impl) {
        return;
    }
    try {

        /**
         * 不可逆 latch：仅第一次真实执行封口，并发/重复请求幂等、不重开。
         */
        if (!accepts.RequestStop()) {
            return;
        }

        /**
         * 同一接纳门，封口路径不创建可能分配失败的临时 deque。
         */
        accepts.SealForStop();

        /**
         * 物理关闭 listener 交由主接受者 owner 执行（真实 close 后才 stopped）。
         * client-only / 尚未 Run / owner 已解绑：本代无 listener，停止即生效。
         */
        std::shared_ptr<Reactor> main;
        EnginePhase phase;
        {
            auto guard = control.Acquire();
            main = owners.MainLocked(guard);
            phase = control.PhaseLocked(guard);
        }
        if (main) {
            TryPostAcceptStop(main);
        } else if (phase == EnginePhase::Idle || phase == EnginePhase::Running || phase == EnginePhase::Stopped) {
            MarkAcceptStopDone();
        }

        /**
         * Starting/Closing 尚未发布或已移走 owner 时，必须等安装回滚/解绑收口。
         */
        control.NotifyNative();
    } catch (...) {
    }
}

EnginePhase EngineImpl::Phase() const noexcept
{
    auto guard = control.Acquire();
    return control.PhaseLocked(guard);
}

std::error_code EngineImpl::EnableAcceptHandoff(std::size_t capacity)
{
    if (capacity == 0) {
        return std::make_error_code(std::errc::invalid_argument);
    }
    auto guard = control.Acquire();
    if (control.PhaseLocked(guard) != EnginePhase::Idle) {
        return std::make_error_code(std::errc::device_or_resource_busy);
    }
    accepts.EnableLocked(guard, capacity);
    return {};
}

std::error_code EngineImpl::Run(const EngineConfig& config)
{

    /**
     * 执行域 gate 先于控制门：非法域的失败不得占用本代控制权。
     */
    if (bbt::infra::detail::CurrentCloseWaitDomain() != bbt::infra::detail::CloseWaitDomain::NativeHost) {
        return std::make_error_code(std::errc::operation_not_permitted);
    }

    /**
     * 唯一控制门：并发/重复 Run 在绑定或 socket 副作用之前拒绝；成功占用后不释放，
     * 同一实例不可重开。
     */
    if (!control.TryClaimRun()) {
        return std::make_error_code(std::errc::device_or_resource_busy);
    }
    std::error_code error;
    try {
        error = RunImpl(config);
    } catch (const std::bad_alloc&) {
        error = std::make_error_code(std::errc::not_enough_memory);
    } catch (...) {
        error = std::make_error_code(std::errc::io_error);
    }
    if (error && Phase() != EnginePhase::Stopped) {
        {
            auto guard = control.Acquire();
            control.RecordErrorLocked(guard, error);
            control.PublishPhaseLocked(guard, EnginePhase::Closing);
        }
        (void)Close();
    }
    {
        auto guard = control.Acquire();
        control.FinishRunLocked(guard);
    }
    NotifyPhaseWaiters();
    return error;
}

std::error_code EngineImpl::FinalizeNative() noexcept
{
    if (bbt::infra::detail::CurrentCloseWaitDomain() != bbt::infra::detail::CloseWaitDomain::NativeHost) {
        return std::make_error_code(std::errc::operation_not_permitted);
    }
    {
        auto guard = control.Acquire();
        if (control.RunActiveLocked(guard)) {
            return std::make_error_code(std::errc::device_or_resource_busy);
        }
        if (control.PhaseLocked(guard) != EnginePhase::Closing) {
            return {};
        }
        if (finalize_active) {
            return std::make_error_code(std::errc::resource_unavailable_try_again);
        }
        finalize_active = true;
    }
    std::error_code error;
    try {
        error = ReclaimNative();
    } catch (const std::bad_alloc&) {
        error = std::make_error_code(std::errc::not_enough_memory);
    } catch (...) {
        error = std::make_error_code(std::errc::io_error);
    }
    {
        auto guard = control.Acquire();
        finalize_active = false;
    }
    return error;
}

std::error_code EngineImpl::SealOwnersNative()
{
    if (owner_seals_settled) {
        return {};
    }
    SealService();
    const auto reactors = [&] {
        auto guard = control.Acquire();
        return owners.SnapshotLocked(guard);
    }();
    owner_seals.resize(reactors.size());
    auto impl = shared_from_this();
    auto* scheduler = bbt::coroutine::detail::Scheduler::GetInstance().get();
    const auto owner_lost = [&](std::size_t index) {
        using bbt::coroutine::detail::ProcesserDriverSnapshot;
        using bbt::coroutine::detail::ProcesserDriverState;
        using bbt::coroutine::detail::ProcesserDriverStatus;
        const auto slot = [&] {
            auto guard = control.Acquire();
            return bindings.SlotLocked(guard, index);
        }();
        ProcesserDriverSnapshot snapshot;
        const auto status = scheduler->QueryProcesserDriver(slot.processer_id, snapshot);
        if (status != ProcesserDriverStatus::Ok || snapshot.m_token != slot.token) {
            RecordError(std::make_error_code(std::errc::operation_canceled));
            return true;
        }
        if (snapshot.m_state == ProcesserDriverState::Failed) {
            RecordControlFailure(snapshot.m_exception);
            RecordError(std::make_error_code(std::errc::io_error));
            return true;
        }
        return false;
    };

    for (std::size_t index = 0; index < reactors.size(); ++index) {
        auto& receipt = owner_seals[index];
        if (receipt.valid() || owner_lost(index)) {
            continue;
        }
        if (TakeFault(FaultPoint::SealPrepare)) {
            throw std::bad_alloc{};
        }
        auto promise = std::make_shared<std::promise<std::error_code>>();
        auto future = promise->get_future().share();
        const auto& reactor = reactors[index];
        const auto seal = [reactor, promise, impl] {
            for (int attempt = 0; attempt < 2; ++attempt) {
                try {
                    if (impl->TakeFault(FaultPoint::SealThrow)) {
                        throw std::bad_alloc{};
                    }
                    if (reactor->SealServiceOnOwner([promise] { promise->set_value({}); })) {
                        return;
                    }
                } catch (...) {
                    impl->control.NoteOwnerFailure();
                }
            }
            promise->set_value(std::make_error_code(std::errc::resource_unavailable_try_again));
        };
        const auto post = [&] {
            return !TakeFault(FaultPoint::SealPost) && reactor->TryPostInternal(seal);
        };
        if (!post() && !post()) {
            return std::make_error_code(std::errc::resource_unavailable_try_again);
        }
        receipt = std::move(future);
    }
    for (std::size_t index = 0; index < owner_seals.size(); ++index) {
        auto& receipt = owner_seals[index];
        if (!receipt.valid()) {
            continue;
        }
        while (receipt.wait_for(std::chrono::milliseconds(5)) != std::future_status::ready) {
            if (TakeFault(FaultPoint::WaitDriverFailed)) {
                return std::make_error_code(std::errc::io_error);
            }
            if (owner_lost(index)) {
                break;
            }
        }
        if (receipt.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
            if (const auto error = receipt.get()) {
                receipt = {};
                return error;
            }
        }
    }
    if (control.OwnerFailed()) {
        RecordError(std::make_error_code(std::errc::not_enough_memory));
    }
    owner_seals.clear();
    owner_seals_settled = true;
    return {};
}

std::error_code EngineImpl::ReclaimNative()
{
    if (const auto error = SealOwnersNative()) {
        return error;
    }
    std::vector<DriverSlot> to_unbind;
    {
        auto guard = control.Acquire();
        to_unbind = bindings.TakeOwnedLocked(guard);
    }
    if (!to_unbind.empty()) {
        const auto error = DriverBinder::UnbindSlots(to_unbind, TakeFault(FaultPoint::Unbind));
        if (error || !to_unbind.empty()) {
            auto guard = control.Acquire();
            bindings.PublishLocked(guard, std::move(to_unbind));
            return error ? error : std::make_error_code(std::errc::io_error);
        }
    }
    // 逐个取 owner，避免在低内存的清理路径新建快照。
    for (std::size_t index = 0;; ++index) {
        std::shared_ptr<Reactor> reactor;
        {
            auto guard = control.Acquire();
            reactor = owners.AtLocked(guard, index);
        }
        if (!reactor) {
            break;
        }
        if (const auto error = reactor->FinalizeControl()) {
            return error;
        }
        reactor->ReleaseDriver();
    }
    if (accepts.StopRequested()) {
        MarkAcceptStopDone();
    }
    {
        auto guard = control.Acquire();
        owners.ClearLocked(guard);
        control.PublishPhaseLocked(guard, EnginePhase::Stopped);
        control.NotifyNative();
    }
    NotifyPhaseWaiters();
    return {};
}

std::error_code EngineImpl::RunImpl(const EngineConfig& config)
{
    auto impl = shared_from_this();

    /**
     * 前置域检查在 Starting/绑定/socket 任何副作用之前。
     */
    if (bbt::infra::detail::CurrentCloseWaitDomain() != bbt::infra::detail::CloseWaitDomain::NativeHost) {
        return std::make_error_code(std::errc::operation_not_permitted);
    }
    bool early_close = false;
    {
        auto guard = control.Acquire();
        if (control.PhaseLocked(guard) != EnginePhase::Idle) {
            return control.PhaseLocked(guard) == EnginePhase::Stopped
                       ? std::make_error_code(std::errc::operation_canceled)
                       : std::make_error_code(std::errc::device_or_resource_busy);
        }
        if (control.SealRequestedLocked(guard)) {

            /**
             * Run 之前已收到关闭请求：不伪造 Running，按真实 Stopped + 首因收口。
             */
            control.RecordErrorLocked(guard, std::make_error_code(std::errc::operation_canceled));
            control.PublishPhaseLocked(guard, EnginePhase::Stopped);
            early_close = true;
        } else {
            control.PublishPhaseLocked(guard, EnginePhase::Starting);
        }
    }
    if (early_close) {
        NotifyPhaseWaiters();
        return LastError();
    }

    auto fail = [&](std::error_code error) {
        {
            auto guard = control.Acquire();
            control.RecordErrorLocked(guard, error);
            control.PublishPhaseLocked(guard, EnginePhase::Stopped);
            control.NotifyNative();
        }
        NotifyPhaseWaiters();
        return error;
    };
    std::vector<std::shared_ptr<Reactor>> reactors;

    /**
     * 安装/绑定失败，或监听停止与安装竞争：解绑已分配槽、控制域独占清理
     * reactor、不发布 Running、保留不可伪报的 Stopped/Closing 责任态。
     */
    const bool server = !config.listen_addresses.empty();

    /**
     * Run 前已封监听（且 server 布局）：不创建任何 socket/绑定，本代不再新开监听；
     * 置于运行时/绑定一切副作用之前，故无运行时时亦报 operation_canceled。
     */
    if (server && accepts.StopRequested()) {
        return fail(std::make_error_code(std::errc::operation_canceled));
    }

    auto abort_install = [&](std::error_code error) -> std::error_code {
        RecordError(error);
        if (const auto reclaim_error = ReclaimNative()) {
            return reclaim_error;
        }
        return error;
    };

    auto* scheduler = bbt::coroutine::detail::Scheduler::GetInstance().get();
    if (scheduler == nullptr || !scheduler->IsInitialized()) {
        return fail(std::make_error_code(std::errc::operation_not_supported));
    }
    if (config.runtime_progress != RuntimeProgress::Independent) {
        return fail(std::make_error_code(std::errc::operation_not_permitted));
    }

    NormalizedOptions normalized;

    /**
     * 归一化只做值验证，不再依赖 CPU 数，也没有历史段容量字段可交叉校验。
     */
    if (const auto error = NormalizeOptions(config.options, normalized)) {
        return fail(error);
    }
    if (server && handler == nullptr && !accepts.Enabled()) {

        /**
         * 保持 handler+handoff 共存，但拒绝"两者都无"的无人接收布局：
         * 仍在 driver 绑定/socket 副作用之前。
         */
        return fail(std::make_error_code(std::errc::operation_not_permitted));
    }
    options = normalized;

    const std::size_t sub_count = std::max<std::size_t>(1, normalized.num_event_loop);
    const std::size_t slot_count = server ? sub_count + 1 : sub_count;

    std::error_code balancer_error;
    std::unique_ptr<LoadBalancer> balancer;
    try {
        balancer = std::make_unique<LoadBalancer>(normalized.lb, sub_count, balancer_error);
    } catch (...) {
        return fail(std::make_error_code(std::errc::not_enough_memory));
    }
    if (balancer_error) {
        return fail(balancer_error);
    }

    std::vector<DriverSlot> slots;
    if (const auto error = bindings.Bind(slot_count, slots)) {
        if (bindings.HasResidual()) {

            /**
             * 回滚失败：责任仍可达，保持 Closing，不伪报 Stopped。
             */
            auto guard = control.Acquire();
            control.RecordErrorLocked(guard, error);
            control.PublishPhaseLocked(guard, EnginePhase::Closing);
            return error;
        }
        return fail(error);
    }
    std::shared_ptr<Reactor> main_reactor;
    {
        auto guard = control.Acquire();
        slots.front().main_owner = server;
        bindings.PublishLocked(guard, std::move(slots));
        owners.PublishBalancerLocked(guard, std::move(balancer));
        for (std::size_t i = 0; i < bindings.CountLocked(guard); ++i) {
            owners.AddLocked(guard, std::make_shared<Reactor>(this, i, bindings.SlotLocked(guard, i).driver));
        }
        owners.PublishLayoutLocked(guard, server);
        reactors = owners.SnapshotLocked(guard);
        main_reactor = owners.MainLocked(guard);
    }

    /**
     * owner 安装：post 到各自 context 并等 owner 返回结果，然后才发布 Running。
     */
    std::vector<std::shared_future<std::error_code>> installs;
    for (auto& reactor : reactors) {
        auto promise = std::make_shared<std::promise<std::error_code>>();
        installs.push_back(promise->get_future().share());
        std::vector<Address> addresses;
        if (server && reactor == main_reactor) {
            addresses = config.listen_addresses;
        }
        if (!reactor->TryPost(
                [reactor, addresses, promise] { promise->set_value(reactor->InstallOnOwner(addresses)); })) {
            promise->set_value(std::make_error_code(std::errc::operation_canceled));
        }
    }

    /**
     * 无隐藏 deadline：等 owner 安装完成；期间若 driver 真实 Failed 由 Query
     * 控制域识别并走既定错误出口（不把超时冒 Failed）。
     */
    auto driver_failed = [&]() -> bool {
        if (TakeFault(FaultPoint::WaitDriverFailed)) {
            RecordError(std::make_error_code(std::errc::io_error));
            return true;
        }
        std::error_code control_error;
        std::exception_ptr control_failure;
        {
            auto guard = control.Acquire();
            for (std::size_t i = 0; i < bindings.CountLocked(guard); ++i) {
                const auto slot = bindings.SlotLocked(guard, i);
                bbt::coroutine::detail::ProcesserDriverSnapshot snapshot;
                const auto status = scheduler->QueryProcesserDriver(slot.processer_id, snapshot);
                if (status != bbt::coroutine::detail::ProcesserDriverStatus::Ok) {
                    control_error = std::make_error_code(std::errc::io_error);
                    break;
                }
                if (snapshot.m_token != slot.token) {
                    control_error = std::make_error_code(std::errc::operation_canceled);
                    break;
                }
                if (snapshot.m_state == bbt::coroutine::detail::ProcesserDriverState::Failed) {
                    control_failure = snapshot.m_exception;
                    control_error = std::make_error_code(std::errc::io_error);
                    break;
                }
            }
        }
        if (control_error) {
            if (control_failure) {
                RecordControlFailure(control_failure);
            }
            RecordError(control_error);
            return true;
        }
        return false;
    };
    std::error_code install_error;
    for (auto& future : installs) {
        while (future.wait_for(std::chrono::milliseconds(5)) != std::future_status::ready) {
            if (driver_failed()) {
                break;
            }
        }
        if (future.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready) {
            install_error = std::make_error_code(std::errc::operation_canceled);
            break;
        }
        install_error = future.get();
        if (install_error) {
            break;
        }
    }
    if (install_error) {
        if (install_error == std::make_error_code(std::errc::timed_out)) {

            /**
             * owner 安装结果未在界内返回：可能仍有 queued install；不得解绑/
             * 销毁 context 或伪报 Stopped，保留 Closing 由合法控制域析构兜底。
             */
            auto guard = control.Acquire();
            control.RecordErrorLocked(guard, install_error);
            control.PublishPhaseLocked(guard, EnginePhase::Closing);
            return install_error;
        }

        /**
         * 同步安装失败：走统一安装失败收口，不伪报 Stopped。
         */
        return abort_install(install_error);
    }

    if (server && accepts.StopRequested()) {

        /**
         * 停止与安装竞争：不得在接受已停止的布局上发布 Running；
         * listener 已由 owner 关闭或从未创建，走安装失败收口。
         */
        return abort_install(std::make_error_code(std::errc::operation_canceled));
    }

    if (!server && accepts.StopRequested()) {
        MarkAcceptStopDone();
    }
    {
        std::vector<Address> local;
        if (server && main_reactor) {
            local = main_reactor->LocalAddresses();
        }
        auto guard = control.Acquire();
        control.PublishAddressesLocked(guard, std::move(local));
        control.PublishPhaseLocked(guard, EnginePhase::Running);
    }

    /**
     * Running 发布后锁外通知：等待者以 Phase 为持久谓词，不漏本次发布。
     */
    NotifyPhaseWaiters();

    for (;;) {
        bool close = false;
        {
            auto guard = control.Acquire();
            control.WaitCloseLocked(guard);
            close = control.SealRequestedLocked(guard);
        }
        if (close) {
            break;
        }
        if (main_reactor && accepts.StopRequested()) {
            TryPostAcceptStop(main_reactor);
        }
        std::vector<DriverSlot> current;
        {
            auto guard = control.Acquire();
            current = bindings.SnapshotLocked(guard);
        }
        bool control_error = false;
        for (const auto& slot : current) {
            bbt::coroutine::detail::ProcesserDriverSnapshot snapshot;
            const auto status = scheduler->QueryProcesserDriver(slot.processer_id, snapshot);
            if (status != bbt::coroutine::detail::ProcesserDriverStatus::Ok) {
                RecordError(std::make_error_code(std::errc::io_error));
                control_error = true;
                break;
            }
            if (snapshot.m_token != slot.token) {

                /**
                 * 代次不符：诚实报控制错误，绝不用新 token 解绑他人。
                 */
                RecordError(std::make_error_code(std::errc::operation_canceled));
                control_error = true;
                break;
            }
            if (snapshot.m_state == bbt::coroutine::detail::ProcesserDriverState::Failed) {
                control_error = true;
                RecordControlFailure(snapshot.m_exception);
                RecordError(std::make_error_code(std::errc::io_error));
                break;
            }
        }
        if (control_error) {

            /**
             * 诚实收口，不无限只记录后继续等
             */
            break;
        }
    }

    {
        auto guard = control.Acquire();
        control.PublishPhaseLocked(guard, EnginePhase::Closing);
    }

    if (const auto error = ReclaimNative()) {
        RecordError(error);
        return LastError();
    }
    return LastError();
}

std::error_code EngineImpl::LocalAddresses(std::vector<Address>& out) const
{
    auto guard = control.Acquire();
    if (control.PhaseLocked(guard) == EnginePhase::Idle || control.PhaseLocked(guard) == EnginePhase::Stopped) {
        return std::make_error_code(std::errc::operation_not_permitted);
    }
    out = control.AddressesLocked(guard);
    return {};
}

std::size_t EngineImpl::CountConnections() const
{
    return conn_count.load();
}

std::error_code EngineImpl::ReactorOwnerIds(
    std::vector<std::uint64_t>& main_owners,
    std::vector<std::uint64_t>& sub_owners) const
{
    auto guard = control.Acquire();
    main_owners.clear();
    sub_owners.clear();
    if (control.PhaseLocked(guard) == EnginePhase::Idle || control.PhaseLocked(guard) == EnginePhase::Stopped) {
        return std::make_error_code(std::errc::operation_not_permitted);
    }
    bindings.OwnerIdsLocked(guard, main_owners, sub_owners);
    return {};
}

result<void> EngineImpl::CoWaitRunning(const bbt::coroutine::WaitOptions& options)
{
    using R = result<void>;
    if (const auto gate = RequireCoroutineContext()) {
        return R::err(MakeError(ErrorCode::InvalidContext, "engine: CoWaitRunning requires coroutine context"));
    }
    if (options.deadline == bbt::coroutine::Deadline::max()) {
        return R::err(MakeError(ErrorCode::InvalidArgument, "engine: CoWaitRunning requires a finite deadline"));
    }
    auto impl = shared_from_this();
    for (;;) {
        EnginePhase phase;
        bool run_finished = false;
        {
            auto guard = control.Acquire();
            phase = control.PhaseLocked(guard);
            run_finished = control.RunFinishedLocked(guard);
        }
        if (phase == EnginePhase::Running) {
            return R::ok();
        }
        if (phase == EnginePhase::Stopped) {

            /**
             * 正常收口（无错误）→ Closed；启动失败/提前关闭按 LastError 映射。
             */
            return R::err(WaitRunningError(LastError()));
        }
        if (phase == EnginePhase::Closing && run_finished) {
            const auto error = LastError();
            return R::err(WaitRunningError(error ? error : std::make_error_code(std::errc::io_error)));
        }
        if (std::chrono::steady_clock::now() >= options.deadline) {
            return R::err(MakeError(ErrorCode::TimedOut, "engine: running wait deadline expired"));
        }

        /**
         * 谓词已在短锁内复查；等待在锁外分片挂起，不阻塞 worker。
         */
        auto waited = control.WaitPhaseSlice(options);
        if (!waited) {
            return R::err(waited.error());
        }
    }
}

std::error_code EngineImpl::CoWaitAccepted(std::shared_ptr<Connection>& out, const bbt::coroutine::WaitOptions& options)
{
    auto impl = shared_from_this();

    /**
     * 配置与生命周期错误立即返回，不等一个永远不会来的 listener。
     * 判定优先级是契约（见 Engine.hpp 的 Co 成员入口）：终态先于配置/布局判定。Stopped 时
     * main accept owner 已解绑，但那是收口带来的结果，不能据此把 Engine 判成
     * client-only（否则把"已结束"误报成"这类 Engine 不支持 accept"）。
     */
    {
        auto guard = control.Acquire();
        const bool service_sealed = IsSealed();
        if (service_sealed || control.PhaseLocked(guard) == EnginePhase::Closing
            || control.PhaseLocked(guard) == EnginePhase::Stopped) {

            /**
             * 已封口或已开始/完成收口：队列已清空，不会有新连接交付。
             */
            return std::make_error_code(std::errc::operation_canceled);
        }

        /**
         * 接受已停止（Shutdown 且本代 listener 已物理关）：仅在
         * Running 时作为接收域终态报 canceled；Idle/Starting 保持
         * operation_not_permitted（尚未建立 accept 生产者）。
         */
        if (accepts.StopRequested() && control.PhaseLocked(guard) == EnginePhase::Running) {
            return std::make_error_code(std::errc::operation_canceled);
        }
        if (control.PhaseLocked(guard) == EnginePhase::Idle || control.PhaseLocked(guard) == EnginePhase::Starting) {

            /**
             * 尚未发布 Running：还没有 accept 生产者，也不是配置错误。
             */
            return std::make_error_code(std::errc::operation_not_permitted);
        }
        if (!accepts.EnabledLocked(guard)) {
            return std::make_error_code(std::errc::operation_not_permitted);
        }
        if (!owners.MainLocked(guard)) {

            /**
             * Running + handoff 但没有 main accept owner：真正的 client-only 布局，
             * handoff 永远不会有生产者。
             */
            return std::make_error_code(std::errc::operation_not_supported);
        }
    }
    return accepts.WaitAccepted(out, options);
}

void EngineImpl::ResumeAcceptIfFree()
{
    std::shared_ptr<Reactor> main;
    {
        auto guard = control.Acquire();
        main = owners.MainLocked(guard);
    }
    if (!main) {
        return;
    }
    if (!accepts.TryBeginResume()) {
        return;
    }
    if (!main->TryPost([main, impl = shared_from_this()] {
            impl->accepts.FinishResume();
            main->ArmAcceptAll();
        })) {
        accepts.FinishResume();
    }
}

std::shared_ptr<Reactor> EngineImpl::PickSub(const Address& peer)
{
    std::vector<std::shared_ptr<Reactor>> snapshot;
    {
        auto guard = control.Acquire();
        snapshot = owners.SubsLocked(guard);
    }
    return owners.Select(peer, snapshot, next_conn_id);
}

void EngineImpl::TryPostAcceptStop(const std::shared_ptr<Reactor>& main)
{
    if (!accepts.TryMarkPosted()) {
        return;
    }
    const bool inject_failure = TakeFault(FaultPoint::AcceptStopPost);
    if (inject_failure || !main->TryPostInternal([main] { main->StopAcceptingOnOwner(); })) {
        if (inject_failure) {
            InvokeHook(HookPoint::AfterAcceptStopPostFailure);
        }

        /**
         * post 拒绝不等于 fd 已关闭；保留持久请求，由控制循环再交。
         */
        accepts.RestoreRequestedAfterPostFailure();
    }
}

std::error_code EngineImpl::StartConnect(const Address& address, std::shared_ptr<ConnectOp>& out, bool awaitable)
{
    if (awaitable == (handler != nullptr)) {
        return std::make_error_code(std::errc::operation_not_supported);
    }
    {
        auto guard = control.Acquire();
        if (control.PhaseLocked(guard) != EnginePhase::Running || IsSealed()) {
            return std::make_error_code(std::errc::operation_canceled);
        }
    }
    auto reactor = PickSub(address);
    if (!reactor) {
        return std::make_error_code(std::errc::operation_not_supported);
    }
    std::shared_ptr<ConnectOp> op;
    {
        auto guard = control.Acquire();
        if (IsSealed()) {
            return std::make_error_code(std::errc::operation_canceled);
        }
        if (connect_count.load() >= connect_limit) {
            return std::make_error_code(std::errc::no_buffer_space);
        }
        op = std::make_shared<ConnectOp>(next_connect_id++, reactor, awaitable, test_hooks, metrics);

        /**
         * 先登记再提交。封口必须看见已接纳但尚未执行到 owner 的操作。
         */
        reactor->TrackConnect(op);
        connect_count.fetch_add(1);
    }

    auto impl = shared_from_this();
    if (TakeFault(FaultPoint::ConnectPost)
        || !reactor->TryPost([impl, reactor, address, op] { reactor->BeginConnectOnOwner(address, op); })) {
        op->Seal();
        reactor->RemoveConnect(op->Id());
        return std::make_error_code(std::errc::operation_canceled);
    }
    InvokeHook(HookPoint::AfterConnectPostBeforeOutput);
    out = std::move(op);
    return {};
}

// clang-format off
}
// clang-format on
