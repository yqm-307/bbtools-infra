#include <bbt/infra/net/detail/ReceiveRing.hpp>

#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/detail/SocketSystem.hpp>

#include <bbt/infra/net/detail/CoInternal.hpp>

#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/diagnostic/detail/RelationScope.hpp>
#endif

namespace bbt::infra::net {

ReceiveRing::ReceiveRing(
    std::size_t max_bytes,
    WaitSet& waiters,
    std::shared_ptr<TestHooks> hooks,
    const Connection* ownerWake) :
    m_ring(max_bytes),
    m_max_bytes(max_bytes),
    m_waiters(waiters),
    m_ownerWake(ownerWake),
    m_testHooks(std::move(hooks))
{
}

void ReceiveRing::SetAppendFaultForTest(std::function<void()> hook)
{
    m_testHooks->Arm(HookPoint::BeforeOutputAppend, std::move(hook), false);
}

ReadResult ReceiveRing::Receive(SocketHandle socket, std::size_t budget)
{

    /* 实际占用时才报告 Busy；消费者解锁后唤醒 owner。 */
    const auto acquired = detail::TryLockContended(m_mutex);
    if (acquired == std::errc::device_or_resource_busy) {
        if (m_testHooks)
            m_testHooks->Invoke(HookPoint::ReceiveLockBusy);
        return {ReadStatus::Busy, 0, {}};
    }
    if (acquired)
        return {ReadStatus::Error, 0, acquired};
    std::unique_lock<std::mutex> lock(m_mutex, std::adopt_lock);
    const auto want = std::min(budget, m_max_bytes - m_ring.size());
    ReadResult result;
    if (!want) {
        result.error = std::make_error_code(std::errc::no_buffer_space);
    } else {
        try {
            const auto space = m_ring.prepare(want);
            const auto received = detail::ReceiveBytes(socket, space.data(), space.size(), ReceiveMode::Consume);
            if (received.bytes > 0) {
                m_ring.commit(received.bytes);
                m_size.store(m_ring.size(), std::memory_order_release);
                result = {ReadStatus::Ok, received.bytes, {}};
            } else if (!received.error) {
                result.status = ReadStatus::Eof;
            } else if (
                received.error != std::errc::operation_would_block
                && received.error != std::errc::resource_unavailable_try_again
                && received.error != std::errc::interrupted) {
                result = {ReadStatus::Error, 0, detail::ToEngineSocketError(received.error)};
            }
        } catch (const std::bad_alloc&) {
            result = {ReadStatus::Error, 0, std::make_error_code(std::errc::not_enough_memory)};
        }
    }
    lock.unlock();
    NotifyRelease();
    if (result.status == ReadStatus::Ok)
        NotifyDataChanged();
    else if (m_raw_retry.load(std::memory_order_acquire))
        WakeOwnerOnly();
    return result;
}

void ReceiveRing::MarkEof()
{
    m_eof.store(true, std::memory_order_release);
    NotifyDataChanged();
    NotifyRelease();
}

void ReceiveRing::MarkError(std::error_code error)
{
    const std::uint64_t kind = error.category() == NetErrorCategory()        ? 2u
                               : error.category() == std::generic_category() ? 3u
                                                                             : 1u;
    m_error.store((kind << 32) | static_cast<std::uint32_t>(error.value()), std::memory_order_release);
    NotifyDataChanged();
    NotifyRelease();
}

void ReceiveRing::MarkClosed()
{
    m_closed.store(true, std::memory_order_release);
    NotifyDataChanged();
    NotifyRelease();
}

ReadResult ReceiveRing::TryRead(std::string& out)
{
    RetryPendingNotification();
    const auto generation = AccessGeneration();
    std::unique_lock<std::mutex> lock(m_mutex, std::try_to_lock);
    if (!lock.owns_lock()) {

        /**
         * 保护释放后由 owner 补投 OnRead（合并非递归）
         */
        RequestRawRetry();
        if (generation != AccessGeneration())
            WakeOwnerOnly();
        return {ReadStatus::Busy, 0, {}};
    }
    ReadResult result;
    if (m_ring.size() == 0) {
        result = TerminalLocked();
    } else {
        std::size_t consumed = 0;
        std::error_code error;
        try {
            error = CopyConsumeLocked(out, consumed);
        } catch (...) {
            error = std::make_error_code(std::errc::not_enough_memory);
        }
        if (error) {
            result = {ReadStatus::Error, 0, error};
        } else {
            m_size.store(m_ring.size(), std::memory_order_release);
            result = {ReadStatus::Ok, consumed, {}};
        }
    }
    lock.unlock();
    NotifyRelease();
    if (result.status == ReadStatus::Ok) {
        NotifyDataChanged();
    } else {
        WakeOwnerOnly();
    }
    return result;
}

ReadResult ReceiveRing::TryCopyConsume(Buffer& out)
{
    RetryPendingNotification();
    const auto generation = AccessGeneration();
    std::unique_lock<std::mutex> lock(m_mutex, std::try_to_lock);
    if (!lock.owns_lock()) {
        RequestRawRetry();
        if (generation != AccessGeneration())
            WakeOwnerOnly();
        return {ReadStatus::Busy, 0, {}};
    }
    ReadResult result;
    if (m_ring.size() == 0) {
        result = TerminalLocked();
    } else {
        std::size_t consumed = 0;
        std::error_code error;
        try {
            error = CopyConsumeLocked(out, consumed);
        } catch (...) {
            error = std::make_error_code(std::errc::not_enough_memory);
        }
        if (error) {
            result = {ReadStatus::Error, 0, error};
        } else {
            m_size.store(m_ring.size(), std::memory_order_release);
            result = {ReadStatus::Ok, consumed, {}};
        }
    }
    lock.unlock();
    NotifyRelease();
    if (result.status == ReadStatus::Ok) {
        NotifyDataChanged();
    } else {
        WakeOwnerOnly();
    }
    return result;
}

std::error_code ReceiveRing::TryRead(Buffer& out)
{
    const auto result = TryCopyConsume(out);
    if (result.status != ReadStatus::Ok) {
        switch (result.status) {
        case ReadStatus::WouldBlock:
            return make_error_code(NetErrc::WouldBlock);
        case ReadStatus::Busy:
            return make_error_code(NetErrc::Busy);
        case ReadStatus::Eof:
            return make_error_code(NetErrc::Eof);
        default:
            return result.error;
        }
    }
    return {};
}

std::error_code ReceiveRing::Read(Buffer& out, const bbt::co::WaitOptions& options)
{
    for (;;) {
        /**
         * 关键时序：在导致 Busy 的尝试之前采 release 代次，
         * 否则持锁方可能在「Busy 返回」与「采样」之间释放并推进代次，造成
         * on_registered 复查相等而永久等下一次 release。
         */
        const std::uint64_t generation = AccessGeneration();
        const auto error = TryRead(out);
        if (error != make_error_code(NetErrc::WouldBlock) && error != make_error_code(NetErrc::Busy)) {
            return error;
        }
        const bool busy = error == make_error_code(NetErrc::Busy);
        if (busy) {
            InvokeBusyBeforeWaiterHookForTest();
        } else {
            InvokeWouldBlockBeforeWaiterHookForTest();
        }
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        diagnostic_detail::RelationScope relation;
        const auto coroutine_id =
            m_ownerWake && diagnostic_detail::CaptureEnabled() ? bbt::co::GetLocalCoroutineId() : 0;
#endif
        const auto wait = WaitChange(
            m_waiters,
            busy ? WaitLane::Release : WaitLane::Data,
            options,
            [&] {
                const bool ready = busy ? (AccessGeneration() != generation)
                                        : (Size() > 0 || ReadEof() || HasReadError() || ReadClosed());
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
                if (!ready && coroutine_id != 0)
                    relation = m_ownerWake->CaptureIoWait(coroutine_id, Size(), "read");
#endif
                return ready;
            },
            m_testHooks,
            [&] { InvokeAfterAddHookForTest(); });
        if (wait.problem != WaitProblem::None) {
            return std::make_error_code(std::errc::no_buffer_space);
        }
        if (wait.status != bbt::co::WaitStatus::Completed) {
            return WaitStatusError(wait.status);
        }
    }
}

bool ReceiveRing::ExerciseReadContentionForTest(const std::function<void()>& during)
{
    std::unique_lock<std::mutex> lock(m_mutex, std::try_to_lock);
    if (!lock.owns_lock())
        return false;
    try {
        during();
    } catch (...) {
        lock.unlock();
        NotifyRelease();
        WakeOwnerOnly();
        throw;
    }
    lock.unlock();
    NotifyRelease();
    WakeOwnerOnly();
    return true;
}

void ReceiveRing::SetBusyBeforeWaiterHookForTest(std::function<void()> hook)
{
    m_testHooks->Arm(HookPoint::BeforeBusyWaiter, std::move(hook), false);
}

void ReceiveRing::SetWouldBlockBeforeWaiterHookForTest(std::function<void()> hook)
{
    m_testHooks->Arm(HookPoint::BeforeDataWaiter, std::move(hook), false);
}

void ReceiveRing::SetAfterAddHookForTest(std::function<void()> hook)
{
    m_testHooks->Arm(HookPoint::AfterReadRegistered, std::move(hook), false);
}

void ReceiveRing::InvokeBusyBeforeWaiterHookForTest()
{
    if (m_testHooks)
        m_testHooks->Invoke(HookPoint::BeforeBusyWaiter);
}

void ReceiveRing::InvokeWouldBlockBeforeWaiterHookForTest()
{
    if (m_testHooks)
        m_testHooks->Invoke(HookPoint::BeforeDataWaiter);
}

void ReceiveRing::InvokeAfterAddHookForTest()
{
    if (m_testHooks)
        m_testHooks->Invoke(HookPoint::AfterReadRegistered);
}

std::error_code ReceiveRing::ReadError() const
{
    const std::uint64_t packed = m_error.load(std::memory_order_acquire);
    const std::uint64_t kind = packed >> 32;
    if (kind == 0) {
        return {};
    }
    const int value = static_cast<int>(static_cast<std::uint32_t>(packed));
    if (kind == 2) {
        return make_error_code(static_cast<NetErrc>(value));
    }
    return std::error_code(value, kind == 3 ? std::generic_category() : std::system_category());
}

std::error_code ReceiveRing::CopyConsumeLocked(std::string& out, std::size_t& consumed)
{
    const std::size_t available = m_ring.size();
    const std::string_view view(static_cast<const char*>(m_ring.data().data()), available);
    if (m_testHooks)
        m_testHooks->Invoke(HookPoint::BeforeOutputAppend);
    out.append(view.data(), view.size());
    m_ring.consume(available);
    consumed = available;
    return {};
}

std::error_code ReceiveRing::CopyConsumeLocked(Buffer& out, std::size_t& consumed)
{
    const std::size_t available = m_ring.size();
    const std::string_view view(static_cast<const char*>(m_ring.data().data()), available);
    if (!out.Reserve(view.size()) || !out.WriteBytes(view)) {
        return std::make_error_code(std::errc::not_enough_memory);
    }
    m_ring.consume(available);
    consumed = available;
    return {};
}

ReadResult ReceiveRing::TerminalLocked() const
{
    const std::uint64_t packed = m_error.load(std::memory_order_acquire);
    if ((packed >> 32) != 0) {
        return {ReadStatus::Error, 0, ReadError()};
    }
    if (m_eof.load(std::memory_order_acquire) || m_closed.load(std::memory_order_acquire)) {
        return {ReadStatus::Eof, 0, {}};
    }
    return {ReadStatus::WouldBlock, 0, {}};
}

void ReceiveRing::WakeOwnerOnly()
{
    try {
        if (m_testHooks) {
            m_testHooks->Invoke(HookPoint::BeforeOwnerWake);
        }
        if (m_ownerWake) {
            m_ownerWake->WakeOwner();
        }
    } catch (...) {
        // 可达推进责任留给下一次读或终态通知重试。
        m_wake_pending.store(true);
    }
}

void ReceiveRing::RetryPendingNotification()
{
    if (m_notify_pending.exchange(false)) {
        try {
            m_waiters.Notify(WaitLane::Data);
        } catch (...) {
            m_notify_pending.store(true);
        }
    }
    if (m_wake_pending.exchange(false)) {
        WakeOwnerOnly();
    }
}

void ReceiveRing::NotifyRelease()
{
    m_access_generation.fetch_add(1, std::memory_order_acq_rel);

    /**
     * Busy 等待者按代次复查
     */
    m_waiters.Notify(WaitLane::Release);
}

void ReceiveRing::NotifyDataChanged()
{
    if (m_testHooks && m_testHooks->TakeFault(FaultPoint::NotifyData)) {

        /**
         * 测试：通知失败仍不影响已提交数据
         */
        m_notify_pending.store(true);
    } else {
        try {
            m_waiters.Notify(WaitLane::Data);
        } catch (...) {
            m_notify_pending.store(true);
        }
    }
    WakeOwnerOnly();
}

std::shared_ptr<bbt::co::sync::CoWaiter> ReceiveRing::CreateDataWaiter()
{
    return CreateWaiter(m_testHooks);
}

bool ReceiveRing::AddDataWaiter(const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter)
{
    return m_waiters.Add(WaitLane::Data, waiter);
}

std::shared_ptr<bbt::co::sync::CoWaiter> ReceiveRing::CreateReleaseWaiter()
{
    return CreateWaiter(m_testHooks);
}

bool ReceiveRing::AddReleaseWaiter(const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter)
{
    return m_waiters.Add(WaitLane::Release, waiter);
}

// clang-format off
}
// clang-format on
