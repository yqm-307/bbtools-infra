#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/detail/ConnectionSocket.hpp>
#include <bbt/infra/net/detail/OutboundQueue.hpp>
#include <bbt/infra/net/detail/Reactor.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>
#include <boost/circular_buffer.hpp>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/uio.h>

#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
#include <algorithm>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/diagnostic/detail/RelationScope.hpp>
#endif

namespace bbt::infra::net {
namespace {
constexpr std::size_t kMaxViews = 4;
constexpr std::size_t kReadChunk = 16 * 1024;
constexpr int kReadBudget = 8;
constexpr std::size_t kWriteRounds = 8;
constexpr std::size_t kWriteByteBudget = 64 * 1024;

ssize_t SendViewsRaw(int fd, const std::string_view* views, std::size_t count, std::size_t budget)
{
    struct iovec iov[kMaxViews];
    std::size_t used = 0;
    std::size_t remaining = budget;
    for (std::size_t i = 0; i < count && i < kMaxViews && remaining != 0; ++i) {
        if (!views[i].empty()) {
            const std::size_t take = std::min(views[i].size(), remaining);
            iov[used].iov_base = const_cast<char*>(views[i].data());
            iov[used].iov_len = take;
            remaining -= take;
            ++used;
        }
    }
    if (used == 0) {
        return 0;
    }
    msghdr message{};
    message.msg_iov = iov;
    message.msg_iovlen = used;
    return ::sendmsg(fd, &message, MSG_DONTWAIT | MSG_NOSIGNAL);
}

// clang-format off
}
// clang-format on

struct Connection::WriteWait {
    std::optional<WriteResult> result;
};

struct Connection::WriteEntry {
    std::uint64_t id;
    std::size_t size, sent;
    WriteWait* waiter;
    bool tls_record;
};

struct Connection::WriteLedger {
    WriteLedger(std::size_t bytes, std::size_t ops) :
        queue(std::min<std::size_t>(bytes, 64 * 1024), bytes, ops),
        intervals(ops),
        completions(ops)
    {
    }

    OutboundQueue queue;
    boost::circular_buffer<WriteEntry> intervals;
    boost::circular_buffer<WriteResult> completions;
};

class Connection::WriteGuard {
public:
    explicit WriteGuard(Connection& state, bool try_lock = false);
    ~WriteGuard();
    WriteGuard(const WriteGuard&) = delete;
    WriteGuard& operator=(const WriteGuard&) = delete;

    bool OwnsLock() const noexcept { return m_ownsLock; }

    void Unlock() noexcept;

private:
    Connection& m_state;
    bool m_ownsLock{false};
};

std::optional<std::pair<std::uint64_t, std::size_t>> ConnectionTestAccess::FrontWriteProgress(Connection& connection)
{
    Connection::WriteGuard lock(connection);
    if (connection.m_writes->intervals.empty())
        return std::nullopt;
    const auto& entry = connection.m_writes->intervals.front();
    return std::make_pair(entry.id, entry.sent);
}

Connection::Connection(
    std::uint64_t id,
    std::size_t inbound,
    std::size_t outbound,
    std::size_t max_ops,
    std::shared_ptr<std::atomic<bool>> sealed,
    std::shared_ptr<TestHooks> hooks,
    std::weak_ptr<Reactor> owner,
    std::unique_ptr<ConnectionSocket> socket,
    std::shared_ptr<RawHandler> handler,
    std::shared_ptr<EngineMetrics> metrics) :
    m_id(id),
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    m_diag_conn_gen(diagnostic_detail::NextResourceGen()),
#endif
    m_owner(std::move(owner)),
    m_testHooks(std::move(hooks)),
    m_metrics(std::move(metrics)),
    m_owner_released(!socket),
    m_service_sealed(std::move(sealed)),
    m_waiters(std::make_unique<WaitSet>()),
    m_receive(std::make_unique<ReceiveRing>(inbound, *m_waiters, m_testHooks, this)),
    m_outbound_max(outbound),
    m_max_ops(max_ops),
    m_writes(std::make_unique<WriteLedger>(outbound, max_ops)),
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    m_diag_flag(0),
#endif
    m_socket(std::move(socket)),
    m_observedFd(m_socket ? m_socket->descriptor.native_handle() : -1),
    m_handler(std::move(handler))
{
}

Connection::~Connection() = default;

std::uint64_t Connection::Id() const noexcept
{
    return m_id;
}

bool Connection::Released() const noexcept
{
    return m_owner_released.load(std::memory_order_acquire);
}

bool Connection::Closed() const
{
    return WriteAcceptance() == AcceptanceState::Closed;
}

AcceptanceState Connection::WriteAcceptance() const
{
    return m_acceptance.load();
}

std::error_code Connection::CloseReason() const
{

    /**
     * 原因只写一次，先写原因再发布请求。
     */
    return m_close_requested.load(std::memory_order_acquire) ? m_close_reason : std::error_code{};
}

void Connection::WakeOwner() const
{
    if (const auto owner = m_owner.lock())
        owner->MarkDirty(*this);
}

std::size_t Connection::ReadableBytes() const
{
    return m_receive->Size();
}

bool Connection::ReadEof() const
{
    return m_receive->ReadEof();
}

std::error_code Connection::ReadError() const
{
    return m_receive->ReadError();
}

ReadResult Connection::TryRead(std::string& out)
{
    return m_receive->TryRead(out);
}

std::error_code Connection::TryRead(Buffer& out)
{
    return m_receive->TryRead(out);
}

std::error_code Connection::Read(Buffer& out, const bbt::coroutine::WaitOptions& options)
{
    return m_receive->Read(out, options);
}

#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
diagnostic_detail::RelationScope Connection::CaptureIoWait(
    std::uint64_t coroutine_id,
    std::size_t bytes_pending,
    std::string_view tag) const noexcept
{
    return diagnostic_detail::RelationScope{diagnostic_detail::RecordRelationBegin(
        diagnostic_detail::RelationKind::NetIoWait,
        diagnostic_detail::RelationPhase::Active,
        m_diag_conn_gen,
        m_diag_conn_gen,
        0,
        coroutine_id,
        0,
        bytes_pending,
        false,
        tag)};
}
#endif

std::tuple<Buffer, std::error_code> Connection::TryRead()
{
    Buffer out;
    auto error = TryRead(out);
    return {std::move(out), error};
}

std::error_code Connection::Close(std::error_code reason)
{
    RequestClose(reason);
    return {};
}

std::tuple<std::size_t, std::error_code> Connection::Write(
    std::string_view data,
    const bbt::coroutine::WaitOptions& options,
    bool tls_record)
{
    const auto wanted = data.size();
    const auto no_buffer = std::make_error_code(std::errc::no_buffer_space);
    const auto settling = make_error_code(NetErrc::WriteSettling);
    WriteWait result;
    std::uint64_t id = 0;
    for (;;) {
        const auto error = SubmitWrite(data, id, &result, tls_record);
        if (!error)
            break;
        if (tls_record || (error != no_buffer && error != settling))
            return {0, error};
        if (wanted > MaxOutboundBytes())
            return {0, no_buffer};
        if (Closed())
            return {0, make_error_code(NetErrc::Closed)};
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        diagnostic_detail::RelationScope relation;
        const auto coroutine_id = diagnostic_detail::CaptureEnabled() ? bbt::coroutine::GetLocalCoroutineId() : 0;
#endif
        const auto wait = WaitChange(
            *m_waiters,
            WaitLane::Write,
            options,
            [&] {
                WriteGuard lock(*this);
                const auto admission = WriteAdmissionLocked(wanted, false);
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
                if (coroutine_id != 0 && (admission == no_buffer || admission == settling))
                    relation = CaptureIoWait(coroutine_id, wanted, "write_admission");
#endif
                return admission != no_buffer && admission != settling;
            },
            m_testHooks,
            [&] {
                if (m_testHooks)
                    m_testHooks->Invoke(HookPoint::AfterWriteRegistered);
            });
        if (wait.problem != WaitProblem::None)
            return {0, no_buffer};
        if (wait.status != bbt::coroutine::WaitStatus::Completed)
            return {0, WaitStatusError(wait.status)};
    }

    /**
     * 接纳后的每个出口均在写锁内完成或撤销，解除对本调用栈的借用。
     * 容量与完成等待复用同一绝对 deadline；已发布终态先于撤销。
     */
    try {
        for (;;) {
            const auto sample = QueryWrite(result);
            if (sample.result)
                return {sample.result->sent, sample.result->error};
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            diagnostic_detail::RelationScope relation;
            const auto coroutine_id = diagnostic_detail::CaptureEnabled() ? bbt::coroutine::GetLocalCoroutineId() : 0;
#endif
            const auto wait = WaitChange(
                *m_waiters,
                WaitLane::Write,
                options,
                [&] {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
                    if (coroutine_id != 0) {
                        WriteGuard lock(*this);
                        if (result.result)
                            return true;
                        const auto entry = std::find_if(
                            m_writes->intervals.begin(), m_writes->intervals.end(), [id](const auto& write) {
                                return write.id == id;
                            });
                        if (entry != m_writes->intervals.end())
                            relation = CaptureIoWait(coroutine_id, entry->size - entry->sent, "write");
                        return false;
                    }
#endif
                    return QueryWrite(result).result.has_value();
                },
                m_testHooks,
                [&] {
                    if (m_testHooks)
                        m_testHooks->Invoke(HookPoint::AfterWriteRegistered);
                });
            if (wait.problem != WaitProblem::None)
                return CancelWrite(id, result, no_buffer);
            if (wait.status != bbt::coroutine::WaitStatus::Completed) {
                return CancelWrite(id, result, WaitStatusError(wait.status));
            }
        }
    } catch (...) {
        CancelWrite(id, result, std::make_error_code(std::errc::operation_canceled));
        throw;
    }
}

Connection::WriteGuard::WriteGuard(Connection& state, bool try_lock) :
    m_state(state)
{
    if (try_lock) {
        m_ownsLock = m_state._TryWriteLock();
    } else {
        m_state.m_write_mutex.lock();
        m_ownsLock = true;
    }
}

Connection::WriteGuard::~WriteGuard()
{
    if (m_ownsLock) {
        Unlock();
    }
}

void Connection::WriteGuard::Unlock() noexcept
{
    m_ownsLock = false;
    m_state._UnlockWrite();
}

bool Connection::_TryWriteLock()
{
    m_writeRetry.store(true);

    /*
     * std::mutex::try_lock 允许虚假失败：若此时没有持锁者，就无人接手 retry。
     * POSIX trylock 对这把普通 mutex 只在锁已被占用时报告 EBUSY。
     */
    const int error = pthread_mutex_trylock(m_write_mutex.native_handle());
    if (error == 0) {
        m_writeRetry.store(false);
        return true;
    }
    if (error != EBUSY) {
        throw std::system_error(error, std::system_category());
    }
    return false;
}

void Connection::_UnlockWrite() noexcept
{
    m_write_mutex.unlock();
    if (m_testHooks) {
        m_testHooks->Invoke(HookPoint::AfterWriteUnlockBeforeRetry);
    }

    /**
     * 先解锁再认领 retry：早到的登记由本次释放接走，晚到的登记会
     * 取得空闲锁，或由下一任占用者释放时接走。
     */
    if (m_writeRetry.exchange(false)) {
        WakeOwner();
    }
}

std::error_code Connection::AsyncWrite(std::string data)
{
    std::uint64_t id = 0;
    return SubmitWrite(data, id);
}

std::error_code Connection::SubmitWrite(
    std::string_view data,
    std::uint64_t& out_id,
    WriteWait* waiter,
    bool tls_record)
{
    WriteGuard lock(*this);
    const auto reject = [this](std::error_code error) {
        if (m_metrics)
            m_metrics->write_rejected_total.fetch_add(1, std::memory_order_relaxed);
        return error;
    };
    if (const auto error = WriteAdmissionLocked(data.size(), tls_record))
        return reject(error);
    try {
        if (const auto error = m_writes->queue.Append(data))
            return reject(error);
    } catch (const std::bad_alloc&) {
        return reject(std::make_error_code(std::errc::not_enough_memory));
    }
    WriteEntry entry{m_next_op++, data.size(), 0, waiter, tls_record};
    out_id = entry.id;
    if (waiter)
        *waiter = {};
    if (data.empty()) {
        CompleteLocked(entry, {});
    } else {
        m_writes->intervals.push_back(entry);
        if (m_metrics)
            m_metrics->pending_write_bytes.fetch_add(data.size(), std::memory_order_relaxed);
    }
    lock.Unlock();
    if (data.empty())
        m_waiters->Notify(WaitLane::Write);
    WakeOwner();
    return {};
}

Connection::WriteWait Connection::QueryWrite(const WriteWait& waiter)
{
    WriteGuard lock(*this);
    return waiter;
}

std::tuple<std::size_t, std::error_code> Connection::CancelWrite(
    std::uint64_t id,
    WriteWait& waiter,
    std::error_code error)
{
    WriteGuard lock(*this);
    if (!waiter.result) {

        /**
         * ponytail: 撤销冷路径在 max_ops 有界账本内线性查找；只有实测该扫描
         * 成为瓶颈时再加 id 索引，避免 raw 提交引入逐写分配。
         */
        const auto entry = std::find_if(
            m_writes->intervals.begin(), m_writes->intervals.end(), [id](const auto& write) { return write.id == id; });
        if (entry != m_writes->intervals.end()) {

            /*
             * PumpWrites 的单轮发送与归属均持同一写锁；取得锁后
             * 队列只含仍待发送的字节，撤销后后续操作按存活顺序自然前移。
             */
            std::size_t offset = 0;
            for (auto it = m_writes->intervals.begin(); it != entry; ++it)
                offset += it->size - it->sent;
            const auto remaining = entry->size - entry->sent;
            m_writes->queue.Erase(offset, remaining);
            if (m_metrics)
                m_metrics->pending_write_bytes.fetch_sub(remaining, std::memory_order_relaxed);
            if (entry->tls_record)
                RequestCloseLocked(error);
            CompleteLocked(*entry, error);
            m_writes->intervals.erase(entry);
        }
    }
    const auto result = std::make_tuple(waiter.result->sent, waiter.result->error);
    lock.Unlock();
    m_waiters->Notify(WaitLane::Write);
    WakeOwner();
    return result;
}

void Connection::CompleteLocked(WriteEntry& entry, std::error_code error)
{
    const WriteResult result{entry.id, entry.sent, error};
    if (entry.waiter)
        entry.waiter->result = result;
    m_writes->completions.push_back(result);
}

std::error_code Connection::WriteAdmissionLocked(std::size_t bytes, bool tls_record) const
{
    if (m_close_requested || m_acceptance == AcceptanceState::Closed
        || (m_service_sealed && m_service_sealed->load(std::memory_order_acquire)))
        return tls_record && m_close_reason ? m_close_reason : make_error_code(NetErrc::Closed);
    if (m_acceptance == AcceptanceState::Settling)
        return make_error_code(NetErrc::WriteSettling);
    if (tls_record != m_tls_transport)
        return std::make_error_code(std::errc::operation_not_supported);
    if ((tls_record && !m_writes->intervals.empty())
        || m_writes->intervals.size() + m_writes->completions.size() >= m_max_ops || !m_writes->queue.CanAppend(bytes))
        return std::make_error_code(std::errc::no_buffer_space);
    return {};
}

bool Connection::CanAcceptWrite(std::size_t bytes)
{
    WriteGuard lock(*this);
    return !WriteAdmissionLocked(bytes, false);
}

std::error_code Connection::BindTlsTransport()
{
    WriteGuard lock(*this);
    if (m_tls_transport || !m_writes->intervals.empty())
        return std::make_error_code(std::errc::device_or_resource_busy);
    if (m_close_requested || m_acceptance != AcceptanceState::Open)
        return m_close_reason ? m_close_reason : make_error_code(NetErrc::Closed);

    /**
     * The TLS write gate is now the only producer. Capacity cannot be taken between admission and encryption.
     */
    m_tls_transport = true;
    return {};
}

std::error_code Connection::TlsAdmission(std::size_t bytes)
{
    WriteGuard lock(*this);
    if (bytes)
        return WriteAdmissionLocked(bytes, true);

    /**
     * 零字节是 TLS 读端的空闲检查，不提交写操作，也不占完成槽。
     */
    if (m_close_requested || m_acceptance == AcceptanceState::Closed
        || (m_service_sealed && m_service_sealed->load(std::memory_order_acquire)))
        return m_close_reason ? m_close_reason : make_error_code(NetErrc::Closed);
    return m_writes->intervals.empty() ? std::error_code{} : std::make_error_code(std::errc::no_buffer_space);
}

std::error_code Connection::WaitTlsAdmission(std::size_t bytes, const bbt::coroutine::WaitOptions& options)
{
    const auto pressure = std::make_error_code(std::errc::no_buffer_space);
    for (;;) {
        if (const auto error = TlsAdmission(bytes); error != pressure || bytes > MaxOutboundBytes())
            return error;
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        diagnostic_detail::RelationScope relation;
        const auto coroutine_id = diagnostic_detail::CaptureEnabled() ? bbt::coroutine::GetLocalCoroutineId() : 0;
#endif
        const auto wait = WaitChange(
            *m_waiters,
            WaitLane::Write,
            options,
            [&] {
                const bool ready = TlsAdmission(bytes) != pressure;
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
                if (!ready && coroutine_id != 0)
                    relation = CaptureIoWait(coroutine_id, bytes, "tls_admission");
#endif
                return ready;
            },
            m_testHooks,
            [&] {
                if (m_testHooks)
                    m_testHooks->Invoke(HookPoint::AfterWriteRegistered);
            });
        if (wait.problem != WaitProblem::None)
            return pressure;
        if (const auto error = WaitStatusError(wait.status))
            return error;
    }
}

void Connection::RequestCloseLocked(std::error_code reason)
{
    if (!m_close_requested) {
        m_close_reason = reason;
        m_retire_counted.store(true, std::memory_order_relaxed);
        if (m_metrics) {
            m_metrics->connections_active.fetch_sub(1, std::memory_order_relaxed);
            m_metrics->connections_retiring.fetch_add(1, std::memory_order_relaxed);
        }
        m_close_requested.store(true, std::memory_order_release);
    }
    if (m_acceptance == AcceptanceState::Open)
        m_acceptance = AcceptanceState::Settling;
}

std::error_code Connection::LastWriteError(std::uint64_t* operation)
{
    WriteGuard lock(*this);
    if (operation != nullptr) {
        *operation = m_last_error_op;
    }
    return m_last_error;
}

bool Connection::AttributeSentLocked(std::size_t bytes)
{
    bool changed = false;
    while (bytes != 0 && !m_writes->intervals.empty()) {
        auto& entry = m_writes->intervals.front();
        const auto take = std::min(bytes, entry.size - entry.sent);
        entry.sent += take;
        bytes -= take;
        if (entry.sent == entry.size) {
            CompleteLocked(entry, {});
            m_writes->intervals.pop_front();
            changed = true;
        }
    }
    return changed;
}

void Connection::FailCurrentLocked(std::error_code error)
{
    if (m_writes->intervals.empty())
        return;
    m_acceptance = AcceptanceState::Settling;
    m_last_error = error;
    while (!m_writes->intervals.empty()) {
        auto& entry = m_writes->intervals.front();
        m_last_error_op = entry.id;
        if (entry.tls_record)
            RequestCloseLocked(error);
        CompleteLocked(entry, error);
        m_writes->intervals.pop_front();
    }
    DiscardPendingWritesLocked();
    if (!m_close_requested) {
        const bool sealed = m_service_sealed && m_service_sealed->load(std::memory_order_acquire);
        m_acceptance = sealed ? AcceptanceState::Closed : AcceptanceState::Open;
    }
}

void Connection::DiscardPendingWritesLocked()
{
    const auto bytes = m_writes->queue.TotalBytes();
    if (bytes) {
        m_writes->queue.ConsumeSent(bytes);
        if (m_metrics)
            m_metrics->pending_write_bytes.fetch_sub(bytes, std::memory_order_relaxed);
    }
}

void Connection::RequestClose(std::error_code reason)
{

    /**
     * 已发布关闭终态时，收口由 owner 完成。重复请求无需进入登记锁。
     */
    if (m_receive->ReadClosed())
        return;
    {
        WriteGuard lock(*this);
        RequestCloseLocked(reason);
    }
    if (m_owner.expired() && Released())
        PublishClose(reason, false);
    else
        WakeOwner();
}

void Connection::NoteReclaimed()
{
    if (!m_metrics)
        return;
    if (m_retire_counted.exchange(false, std::memory_order_relaxed)) {
        m_metrics->connections_retiring.fetch_sub(1, std::memory_order_relaxed);
    } else {

        /**
         * 未经 RequestCloseLocked 迁入即摘除：补齐在册侧，保证 active 不透支。
         */
        m_metrics->connections_active.fetch_sub(1, std::memory_order_relaxed);
    }
    m_metrics->connections_reclaimed_total.fetch_add(1, std::memory_order_relaxed);
}

bool Connection::PublishClose(std::error_code reason, bool owner)
{
    if (m_receive->ReadClosed())
        return true;
    WriteGuard lock(*this, owner);
    if (!lock.OwnsLock())
        return false;
    RequestCloseLocked(reason);
    const auto error = m_close_reason ? m_close_reason : std::make_error_code(std::errc::operation_canceled);
    if (!m_writes->intervals.empty())
        m_last_error = error;
    else if (!m_last_error)
        m_last_error = m_close_reason;
    for (auto& entry : m_writes->intervals) {
        m_last_error_op = entry.id;
        CompleteLocked(entry, error);
    }
    m_writes->intervals.clear();
    DiscardPendingWritesLocked();
    m_acceptance = AcceptanceState::Closed;
    lock.Unlock();
    m_receive->MarkClosed();
    m_waiters->Notify(WaitLane::Write);
    return true;
}

void Connection::ShutdownOwner(std::error_code reason)
{
    if (Released())
        return;
    auto owner = m_owner.lock();
    owner->InvokeShutdownBarrier();

    /**
     * readiness 错误是一次性事件；若写锁 Busy，下一轮仍须以同一原因关闭。
     */
    if (!m_shutdownReason)
        m_shutdownReason = reason;
    {
        WriteGuard lock(*this, true);
        if (!lock.OwnsLock())
            return;
        RequestCloseLocked(*m_shutdownReason);
        reason = m_close_reason;
    }
    const auto fault = [&](FaultPoint point) {
        if (!m_testHooks || !m_testHooks->TakeFault(point))
            return false;
        WakeOwner();
        return true;
    };
    if (m_socket) {
        if (fault(FaultPoint::CloseBackend))
            return;
        m_socket.reset();
        m_observedFd.store(-1);
    }
    if (!m_receive->ReadClosed() && fault(FaultPoint::PublishCloseState))
        return;
    if (!PublishClose(reason, true))
        return;
    if (fault(FaultPoint::DeliverCloseCallbacks) || !DeliverTerminalOwner())
        return;
    if (auto handler = std::move(m_handler))
        owner->SafeHandler([&] { handler->OnClose(shared_from_this(), reason); });
    if (fault(FaultPoint::PublishOwnerReleased))
        return;
    m_owner_released.store(true, std::memory_order_release);
}

void Connection::CancelControl()
{
    if (Released())
        return;
    m_socket.reset();
    m_observedFd.store(-1);
    PublishClose(m_shutdownReason.value_or(std::make_error_code(std::errc::operation_canceled)), false);
    m_handler.reset();
    m_owner_released.store(true, std::memory_order_release);
}

void Connection::PumpOwner()
{
    if (Released())
        return;
    const auto owner = m_owner.lock();
    if (m_shutdownReason || m_close_requested || owner->ImplSealed()) {
        ShutdownOwner(std::make_error_code(std::errc::operation_canceled));
        return;
    }
    PumpWritesOwner();
    if (m_read_full && ReadableBytes() < owner->ReadLowWater())
        m_read_full = false;
    if (!m_read_full && !m_read_stopped) {
        DoReadsOwner();
        ArmReadOwner();
    }
    if (m_receive->TakeRawRetry())
        NotifyReadOwner();
}

void Connection::DoReadsOwner()
{
    bool changed = false;
    m_read_busy = false;
    for (int i = 0; i < kReadBudget && !m_close_requested; ++i) {
        const auto result = m_receive->Receive(Fd(), kReadChunk);
        if (result.status == ReadStatus::Ok) {
            if (m_metrics)
                m_metrics->bytes_read_total.fetch_add(result.bytes, std::memory_order_relaxed);
            changed = true;
            m_owner.lock()->InvokeReceiveCommitHook();
            continue;
        }
        m_read_busy = result.status == ReadStatus::Busy;
        m_read_full = result.status == ReadStatus::WouldBlock && result.error == std::errc::no_buffer_space;
        if (result.status == ReadStatus::Error || result.status == ReadStatus::Eof) {
            m_read_stopped = true;
            if (result.error) {
                if (m_metrics)
                    m_metrics->read_errors_total.fetch_add(1, std::memory_order_relaxed);
                m_receive->MarkError(result.error);
            } else {
                m_receive->MarkEof();
            }
            changed = true;
        }
        break;
    }
    if (changed)
        NotifyReadOwner();
}

void Connection::ArmReadOwner()
{
    if (m_read_waiting || m_read_stopped || m_read_full || m_read_busy || !m_socket || m_close_requested) {
        return;
    }
    m_read_waiting = true;
    auto self = shared_from_this();
    m_socket->descriptor.async_wait(TcpWait::wait_read, [self](const boost::system::error_code& error) {
        self->m_read_waiting = false;
        if (!self->m_socket || self->m_shutdownReason || self->m_close_requested) {
            return;
        }
        if (error) {
            if (error == asio::error::operation_aborted) {
                return;
            }
            self->m_read_stopped = true;
            if (self->m_metrics)
                self->m_metrics->read_errors_total.fetch_add(1, std::memory_order_relaxed);
            self->m_receive->MarkError(FromBoost(error));
            self->NotifyReadOwner();
            return;
        }
        if (!self->m_read_full && !self->m_read_stopped) {
            self->DoReadsOwner();
            self->ArmReadOwner();
        }
    });
}

void Connection::ArmWriteOwner()
{
    if (m_write_waiting || !m_socket || m_close_requested) {
        return;
    }
    m_write_waiting = true;
    auto self = shared_from_this();
    m_socket->descriptor.async_wait(TcpWait::wait_write, [self](const boost::system::error_code& error) {
        self->m_write_waiting = false;
        if (!self->m_socket || self->m_shutdownReason || self->m_close_requested) {
            return;
        }
        if (error) {
            if (error == asio::error::operation_aborted) {
                return;
            }
            if (self->m_metrics)
                self->m_metrics->write_errors_total.fetch_add(1, std::memory_order_relaxed);
            self->ShutdownOwner(FromBoost(error));
            return;
        }

        /**
         * 测试：readiness 写泵持锁之前
         */
        self->m_owner.lock()->InvokeWriteReadyBarrier();
        self->PumpWritesOwner();
    });
}

void Connection::NotifyReadOwner()
{
    if (!m_handler)
        return;
    auto owner = m_owner.lock();
    owner->InvokePreAuthBarrier();
    if (owner->ImplSealed())
        return;
    owner->InvokePostAuthBarrier();
    owner->SafeHandler([&] { m_handler->OnRead(shared_from_this()); });
}

bool Connection::DeliverTerminalOwner()
{
    for (std::size_t i = 0; i < m_max_ops; ++i) {
        WriteGuard lock(*this, true);
        if (!lock.OwnsLock())
            return false;
        if (m_writes->completions.empty())
            return true;
        auto result = m_writes->completions.front();
        m_writes->completions.pop_front();
        lock.Unlock();
        m_waiters->Notify(WaitLane::Write);
        if (m_handler)
            m_owner.lock()->SafeHandler([&] { m_handler->OnWrite(shared_from_this(), result); });
    }

    /**
     * 关闭已拒绝新写；开放时回调可能刚接纳了下一笔，由下一轮兑现。
     */
    return true;
}

void Connection::PumpWritesOwner()
{
    std::size_t budget = kWriteByteBudget;

    /**
     * EAGAIN 后只由可写回调恢复发送，已排队的唤醒不代表套接字可写。
     */
    for (std::size_t i = 0; i < kWriteRounds && budget && !m_write_waiting; ++i) {
        if (i && m_testHooks)
            m_testHooks->Invoke(HookPoint::BetweenWriteRounds);
        WriteGuard lock(*this, true);
        if (!lock.OwnsLock()) {
            if (m_testHooks)
                m_testHooks->Invoke(HookPoint::AfterWriteTryLockBusy);
            return;
        }
        if (m_close_requested || m_writes->intervals.empty())
            break;
        std::string_view views[kMaxViews];
        const auto count = m_writes->queue.GatherViews(views, kMaxViews);
        const auto sent = SendViewsRaw(Fd(), views, count, budget);
        if (sent < 0 && errno == EINTR)
            continue;
        if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            lock.Unlock();
            ArmWriteOwner();
            break;
        }
        if (sent <= 0) {
            if (m_metrics)
                m_metrics->write_errors_total.fetch_add(1, std::memory_order_relaxed);
            FailCurrentLocked(
                sent < 0 ? std::error_code(errno, std::system_category()) : std::make_error_code(std::errc::io_error));
            lock.Unlock();
            m_waiters->Notify(WaitLane::Write);
            WakeOwner();
            break;
        }
        const auto bytes = static_cast<std::size_t>(sent);
        m_writes->queue.ConsumeSent(bytes);
        if (m_metrics) {
            m_metrics->pending_write_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            m_metrics->bytes_written_total.fetch_add(bytes, std::memory_order_relaxed);
        }
        AttributeSentLocked(bytes);
        budget -= bytes;
        lock.Unlock();
        m_waiters->Notify(WaitLane::Write);
    }
    if (!DeliverTerminalOwner())
        return;
    WriteGuard lock(*this, true);
    if (lock.OwnsLock() && !m_writes->intervals.empty() && !m_write_waiting) {
        lock.Unlock();
        WakeOwner();
    }
}

// clang-format off
}
// clang-format on
