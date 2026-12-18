#include <bbt/infra/http/detail/Pool.hpp>

#include <algorithm>

#include <bbt/infra/common/detail/CloseWait.hpp>

namespace bbt::infra::http {
namespace detail {

ConnectionPool::Lease& ConnectionPool::Lease::operator=(Lease&& other) noexcept
{
    if (this != &other) {
        Release(false);
        connection = std::move(other.connection);
        m_state = std::move(other.m_state);
        m_task = other.m_task;
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        m_diag = std::move(other.m_diag);
#endif
    }
    return *this;
}

ConnectionPool::ConnectionPool(
    std::shared_ptr<net::ISource> source,
    PoolLimits limits,
    std::uint64_t max_body_bytes,
    std::optional<std::uint64_t> max_header_bytes) :
    m_state(std::make_shared<State>(std::move(source), limits, max_body_bytes, max_header_bytes))
{
}

bbt_co_async result<ConnectionPool::Lease> ConnectionPool::Acquire(
    const Origin& origin,
    const net::Address& address,
    const PhaseDeadlines& deadlines)
{
    const auto state = m_state;
    if (bbt::coroutine::GetLocalCoroutineId() == 0) {
        return result<Lease>::err(MakeError(ErrorCode::InvalidContext, "http pool: coroutine context required"));
    }
    const auto coro_id = bbt::coroutine::GetLocalCoroutineId();
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->phase != Phase::Open) {
            return result<Lease>::err(state->ClosedErrorLocked());
        }
        ++state->inflight;
        ++state->operation_tasks[coro_id];
    }

    class InflightGuard {
    public:
        InflightGuard(std::shared_ptr<State> state, std::uint64_t task_id) noexcept :
            m_state(std::move(state)),
            m_task_id(task_id)
        {
        }

        InflightGuard(const InflightGuard&) = delete;
        InflightGuard& operator=(const InflightGuard&) = delete;

        void Release() noexcept { m_active = false; }

        ~InflightGuard() noexcept
        {
            if (!m_active) {
                return;
            }
            std::lock_guard<std::mutex> lock(m_state->mutex);
            --m_state->inflight;
            auto task = m_state->operation_tasks.find(m_task_id);
            if (task != m_state->operation_tasks.end() && --task->second == 0) {
                m_state->operation_tasks.erase(task);
            }
            m_state->NotifyLocked();
        }

    private:
        std::shared_ptr<State> m_state;
        std::uint64_t m_task_id{0};
        bool m_active{true};
    };

    InflightGuard guard(state, coro_id);
    auto lease_result = AcquireLease(state, origin, address, deadlines);
    if (lease_result) {

        /**
         * 成功路径的在途名额责任已随 Lease 移交；失败或异常退出时由 guard 唯一归还。
         */
        guard.Release();
    }
    return lease_result;
}

void ConnectionPool::RequestClose(Error reason) noexcept
{
    const auto state = m_state;
    std::deque<std::shared_ptr<Waiter>> pending;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (!state->close_reason) {
            state->close_reason = std::move(reason);
        }
        if (state->phase == Phase::Closed) {

            /**
             * 幂等：已请求关闭；首个原因固定，唤醒兜底仍发。
             */
            state->NotifyLocked();
            return;
        }
        state->phase = Phase::Closed;
        state->entries.erase(
            std::remove_if(
                state->entries.begin(),
                state->entries.end(),
                [](const auto& entry) {
                    if (entry->phase == Entry::Phase::Dialing) {
                        return false;
                    }
                    (void)entry->connection->Close();
                    return true;
                }),
            state->entries.end());
        pending.swap(state->waiters);
        for (auto& waiter : pending) {
            waiter->in_queue = false;
        }
        state->NotifyLocked();
    }
    for (auto& waiter : pending) {
        waiter->gate->Notify();
    }
}

bbt_co_async result<void> ConnectionPool::Shutdown(
    bbt::coroutine::Deadline deadline,
    const std::optional<Error>& reason)
{
    if (auto valid =
            bbt::infra::detail::ValidateShutdownDeadline(deadline, "http pool: Shutdown requires a finite deadline");
        !valid) {
        return valid;
    }
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "http pool: Shutdown requires coroutine context"));
    }
    const auto state = m_state;
    std::deque<std::shared_ptr<Waiter>> pending;
    bool already_closed;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->operation_tasks.count(bbt::coroutine::GetLocalCoroutineId()) != 0) {
            return result<void>::err(MakeError(ErrorCode::InvalidContext, "http pool: Shutdown waits on own lease"));
        }
        already_closed = state->phase == Phase::Closed;
        if (!state->close_reason) {
            state->close_reason = bbt::infra::detail::SettleCloseError(reason, "http client: closed by owner");
        }
        if (state->phase == Phase::Open) {
            state->phase = Phase::Draining;
            pending.swap(state->waiters);
            for (auto& waiter : pending) {
                waiter->in_queue = false;
            }
        }
    }
    for (auto& waiter : pending) {
        waiter->gate->Notify();
    }

    std::unique_lock<std::mutex> lock(state->mutex);
    for (;;) {
        if (state->phase == Phase::Closed && !already_closed) {
            return result<void>::err(state->ClosedErrorLocked());
        }
        if (state->inflight == 0) {
            break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return result<void>::err(MakeError(ErrorCode::TimedOut, "http pool: Shutdown deadline expired"));
        }
        lock.unlock();
        auto waited =
            bbt::infra::detail::WaitCloseSlice(state->close_signal, bbt::infra::detail::NextCloseSlice(deadline));
        if (!waited) {
            return result<void>::err(waited.error());
        }
        lock.lock();
    }
    for (const auto& entry : state->entries) {
        (void)entry->connection->Close();
    }
    state->entries.clear();
    return result<void>::ok();
}

bool ConnectionPool::IsClosed() const noexcept
{
    const auto state = m_state;
    std::lock_guard<std::mutex> lock(state->mutex);
    return state->phase != Phase::Open;
}

std::optional<Error> ConnectionPool::CloseReason() const noexcept
{
    const auto state = m_state;
    std::lock_guard<std::mutex> lock(state->mutex);
    return state->close_reason;
}

PoolStats ConnectionPool::Stats() const noexcept
{
    const auto state = m_state;
    std::lock_guard<std::mutex> lock(state->mutex);

    /**
     * 内省触发同一惰性维护（sweep 只做本地状态检查与 RequestClose，不挂起、
     * 不做 I/O），使退役出账在没有新请求时也可观察。
     */
    state->SweepLocked();
    PoolStats stats;
    for (const auto& entry : state->entries) {
        switch (entry->phase) {
        case Entry::Phase::Active:
            ++stats.active;
            break;
        case Entry::Phase::Idle:
            ++stats.idle;
            break;
        case Entry::Phase::Dialing:
            ++stats.dialing;
            break;
        }
    }
    stats.budget = state->entries.size();
    stats.waiting = state->waiters.size();
    stats.max_connections = state->limits.max_connections;
    stats.max_keepalive_connections = state->limits.max_keepalive_connections;
    stats.max_queue = state->limits.max_queue;
    stats.pool_reused_total = state->reused_total;
    stats.pool_dialed_total = state->dialed_total;
    stats.pool_queue_rejected_total = state->queue_rejected_total;
    stats.pool_wait_timed_out_total = state->wait_timed_out_total;
    stats.closed = state->phase != Phase::Open;
    return stats;
}

ConnectionPool::State::State(
    std::shared_ptr<net::ISource> source_arg,
    PoolLimits limits_arg,
    std::uint64_t body,
    std::optional<std::uint64_t> header) :
    source(std::move(source_arg)),
    limits(limits_arg),
    body_limit(body),
    header_limit(header)
{
}

void ConnectionPool::State::NotifyLocked() noexcept
{
    if (close_signal) {
        close_signal->Notify();
    }
}

Error ConnectionPool::State::ClosedErrorLocked() const
{
    if (close_reason) {
        return *close_reason;
    }
    return MakeError(ErrorCode::Closed, "http pool: closed");
}

ConnectionPool::Entry* ConnectionPool::State::FindLocked(const Http11Connection* connection)
{
    for (auto& entry : entries) {
        if (entry->http.get() == connection) {
            return entry.get();
        }
    }
    return nullptr;
}

void ConnectionPool::State::DequeueLocked(const std::shared_ptr<Waiter>& waiter)
{
    if (!waiter->in_queue) {
        return;
    }
    waiter->in_queue = false;
    for (auto it = waiters.begin(); it != waiters.end(); ++it) {
        if (*it == waiter) {
            waiters.erase(it);
            return;
        }
    }
}

void ConnectionPool::State::RetireLocked(Entry& entry)
{
    if (entry.connection) {
        (void)entry.connection->Close();
    }
    const auto it =
        std::find_if(entries.begin(), entries.end(), [&entry](const auto& item) { return item.get() == &entry; });
    entries.erase(it);
    if (!waiters.empty()) {
        waiters.front()->gate->Notify();
    }
    NotifyLocked();
}

bool ConnectionPool::State::TakeIdleLocked(const Origin& origin, std::shared_ptr<Http11Connection>& out)
{
    for (auto& entry : entries) {
        if (entry->phase != Entry::Phase::Idle || entry->origin != origin) {
            continue;
        }
        out = entry->http;
        entry->phase = Entry::Phase::Active;
        entry->expire_at = std::chrono::steady_clock::time_point::max();
        return true;
    }
    return false;
}

bool ConnectionPool::State::AdmitToIdleLocked(Entry& entry)
{
    if (phase != Phase::Open) {
        RetireLocked(entry);
        return false;
    }
    std::size_t idle = 0;
    for (const auto& item : entries) {
        if (item->phase == Entry::Phase::Idle) {
            ++idle;
        }
    }
    if (idle < limits.max_keepalive_connections) {
        entry.phase = Entry::Phase::Idle;
        entry.expire_at = limits.keepalive_expiry
                              ? StageDeadline(*limits.keepalive_expiry, bbt::coroutine::Deadline::max())
                              : std::chrono::steady_clock::time_point::max();
        NotifyLocked();
        return true;
    }
    RetireLocked(entry);
    return false;
}

void ConnectionPool::State::AdmitHandedLocked(const std::shared_ptr<Waiter>& waiter)
{
    if (!waiter->has_handed) {
        return;
    }
    auto connection = std::move(waiter->handed);
    waiter->has_handed = false;
    auto* entry = FindLocked(connection.get());
    if (!entry) {
        return;
    }
    if (phase != Phase::Open) {
        RetireLocked(*entry);
        return;
    }
    for (const auto& candidate : waiters) {
        if (candidate->origin == entry->origin) {
            auto next = candidate;

            /**
             * 责任转交下一个等待者，仍算在途。
             */
            entry->phase = Entry::Phase::Active;
            next->handed = std::move(connection);
            next->has_handed = true;
            DequeueLocked(next);
            next->gate->Notify();
            return;
        }
    }
    AdmitToIdleLocked(*entry);
}

void ConnectionPool::State::RetireOtherIdleLocked(const Origin& origin)
{
    for (auto& entry : entries) {
        if (entry->phase == Entry::Phase::Idle && entry->origin != origin) {
            RetireLocked(*entry);
            return;
        }
    }
}

void ConnectionPool::State::SweepLocked()
{
    const auto now = std::chrono::steady_clock::now();
    for (auto it = entries.begin(); it != entries.end();) {
        auto& entry = *it;
        if (entry->phase == Entry::Phase::Idle) {
            const auto status = entry->connection->Status();
            const bool stale = status.read_eof || status.read_error || status.readable_bytes > 0;
            const bool expired = limits.keepalive_expiry && entry->expire_at <= now;
            if (stale || expired || status.closed) {
                (void)entry->connection->Close();
                it = entries.erase(it);
                continue;
            }
        }
        ++it;
    }
}

result<ConnectionPool::Lease> ConnectionPool::AcquireLease(
    const std::shared_ptr<State>& state,
    const Origin& origin,
    const net::Address& address,
    const PhaseDeadlines& deadlines)
{
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    const bool capture = __builtin_expect(diagnostic_detail::CaptureEnabled(), false);
    const auto diag_coro_id = capture ? bbt::coroutine::GetLocalCoroutineId() : 0;
    diagnostic_detail::RelationScope diag_relation;
    diagnostic_detail::RelationPhase diag_phase{diagnostic_detail::RelationPhase::Retired};
    const auto diag_update = [&](diagnostic_detail::RelationPhase phase) noexcept {
        if (!capture || diag_phase == phase) {
            return;
        }
        if (!diag_relation.Valid()) {
            diag_relation = diagnostic_detail::RelationScope{
                diagnostic_detail::RecordRelationBegin(
                    diagnostic_detail::RelationKind::HttpPoolBorrow,
                    phase,
                    state->m_diagId,
                    state->m_diagId,
                    0,
                    diag_coro_id,
                    0,
                    0,
                    true,
                    "borrow"),
                diagnostic_detail::RelationPhase::Retired};
        }
        if (diag_phase == diagnostic_detail::RelationPhase::Queued) {
            diag_relation.Update(phase, diag_coro_id, 0, 0);
        }
        diag_phase = phase;
    };
#endif

    if (const auto gate = CheckCall(deadlines.total)) {
        return result<Lease>::err(MakeError(
            gate == std::errc::operation_canceled ? ErrorCode::Cancelled : ErrorCode::TimedOut,
            "http pool: call ended before acquisition"));
    }

    /**
     * 快路径：sweep 后直接取同 origin 空闲。
     */
    {
        std::shared_ptr<Http11Connection> connection;
        bool reused = false;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->phase != Phase::Open) {
                return result<Lease>::err(state->ClosedErrorLocked());
            }
            state->SweepLocked();
            if (state->TakeIdleLocked(origin, connection)) {
                ++state->reused_total;
                reused = true;
            }
        }
        if (reused) {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            diag_update(diagnostic_detail::RelationPhase::Active);
            return result<Lease>::ok(Lease(state, std::move(connection), std::move(diag_relation)));
#else
            return result<Lease>::ok(Lease(state, std::move(connection)));
#endif
        }
    }

    /**
     * 预算内新建（Dialing 名额锁内预留、锁外 ISource::Connect）。
     */
    {
        std::unique_lock<std::mutex> lock(state->mutex);
        if (state->phase != Phase::Open) {
            return result<Lease>::err(state->ClosedErrorLocked());
        }
        if (state->entries.size() >= state->limits.max_connections) {
            state->RetireOtherIdleLocked(origin);
        }
        if (state->entries.size() < state->limits.max_connections) {
            auto entry = std::make_unique<Entry>();
            entry->phase = Entry::Phase::Dialing;
            entry->origin = origin;
            entry->address = address;
            state->entries.push_back(std::move(entry));

            /* 锁外拨号尚未返回，SweepLocked 不会擦除此条目。 */
            Entry* dial_entry = state->entries.back().get();
            lock.unlock();
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            diag_update(diagnostic_detail::RelationPhase::Dialing);
            return DialReserved(state, dial_entry, deadlines, diag_relation);
#else
            return DialReserved(state, dial_entry, deadlines);
#endif
        }
    }

    /**
     * 排队：有界队列 + 分片等待。片内事件：handoff / 封口 / 预算释放重试；
     * 片间重查（sweep 出账没有事件源，见文件头说明）。
     */
    const auto pool_deadline = deadlines.pool;
    for (;;) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= pool_deadline) {
            std::lock_guard<std::mutex> lock(state->mutex);
            ++state->wait_timed_out_total;
            return result<Lease>::err(MakeError(ErrorCode::TimedOut, "http pool: pool wait timeout"));
        }
        auto slice_end = now + std::chrono::milliseconds{20};
        if (slice_end > pool_deadline) {
            slice_end = pool_deadline;
        }
        auto waiter = std::make_shared<Waiter>();
        waiter->origin = origin;
        waiter->gate = bbt::coroutine::sync::CoWaiter::Create();
        if (!waiter->gate) {
            return result<Lease>::err(MakeError(ErrorCode::InternalError, "http pool: waiter alloc failed"));
        }
        std::shared_ptr<Http11Connection> reused_connection;
        bool reused = false;
        bool dial_reserved = false;
        Entry* dial_entry = nullptr;
        {
            std::unique_lock<std::mutex> lock(state->mutex);
            if (state->phase != Phase::Open) {
                return result<Lease>::err(state->ClosedErrorLocked());
            }
            state->SweepLocked();
            if (state->TakeIdleLocked(origin, reused_connection)) {
                ++state->reused_total;
                reused = true;
            }
            if (!reused) {
                if (state->entries.size() >= state->limits.max_connections) {
                    state->RetireOtherIdleLocked(origin);
                }
                if (state->entries.size() < state->limits.max_connections) {
                    auto entry = std::make_unique<Entry>();
                    entry->phase = Entry::Phase::Dialing;
                    entry->origin = origin;
                    entry->address = address;
                    state->entries.push_back(std::move(entry));
                    dial_entry = state->entries.back().get();
                    dial_reserved = true;
                } else if (state->waiters.size() >= state->limits.max_queue) {
                    ++state->queue_rejected_total;
                    return result<Lease>::err(MakeError(ErrorCode::Overloaded, "http pool: queue full"));
                } else {
                    state->waiters.push_back(waiter);
                    waiter->in_queue = true;
                }
            }
            if (reused || dial_reserved) {
                lock.unlock();
            }
        }
        if (reused) {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            diag_update(diagnostic_detail::RelationPhase::Active);
            return result<Lease>::ok(Lease(state, std::move(reused_connection), std::move(diag_relation)));
#else
            return result<Lease>::ok(Lease(state, std::move(reused_connection)));
#endif
        }
        if (dial_reserved) {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            diag_update(diagnostic_detail::RelationPhase::Dialing);
            return DialReserved(state, dial_entry, deadlines, diag_relation);
#else
            return DialReserved(state, dial_entry, deadlines);
#endif
        }
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        diag_update(diagnostic_detail::RelationPhase::Queued);
#endif

        /**
         * 登记→锁内复查→Notify；Notify 不等于获得，恢复后锁内领取。
         */
        const auto status = waiter->gate->WaitWithCallback({slice_end}, [state, waiter] {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (waiter->has_handed || state->phase != Phase::Open) {
                waiter->gate->Notify();
                return true;
            }
            state->SweepLocked();
            std::shared_ptr<Http11Connection> connection;
            if (state->TakeIdleLocked(waiter->origin, connection)) {
                waiter->handed = std::move(connection);
                waiter->has_handed = true;
                state->DequeueLocked(waiter);
                waiter->gate->Notify();
                return true;
            }
            if (state->entries.size() < state->limits.max_connections) {

                /**
                 * 预算已释放：唤醒本等待者走重试（自建连接）。
                 */
                waiter->gate->Notify();
            }
            return true;
        });
        std::shared_ptr<Http11Connection> handed_connection;
        bool took_handed = false;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->DequeueLocked(waiter);
            if (waiter->has_handed && status == bbt::coroutine::WaitStatus::Completed) {
                handed_connection = std::move(waiter->handed);
                waiter->has_handed = false;
                ++state->reused_total;
                took_handed = true;
            } else if (waiter->has_handed) {

                /**
                 * 孤儿 handoff 回池；只有成功领取才会把诊断关系和归还责任交给 Lease。
                 */
                state->AdmitHandedLocked(waiter);
            }
        }
        if (took_handed) {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            diag_update(diagnostic_detail::RelationPhase::Active);
            return result<Lease>::ok(Lease(state, std::move(handed_connection), std::move(diag_relation)));
#else
            return result<Lease>::ok(Lease(state, std::move(handed_connection)));
#endif
        }
        if (status == bbt::coroutine::WaitStatus::Cancelled) {
            return result<Lease>::err(MakeError(ErrorCode::Cancelled, "http pool: acquire cancelled"));
        }
        const auto now_after = std::chrono::steady_clock::now();
        if (now_after >= pool_deadline) {
            std::lock_guard<std::mutex> lock(state->mutex);
            ++state->wait_timed_out_total;
            return result<Lease>::err(MakeError(ErrorCode::TimedOut, "http pool: pool wait timeout"));
        }
        if (status != bbt::coroutine::WaitStatus::Completed && status != bbt::coroutine::WaitStatus::TimedOut) {
            return result<Lease>::err(MakeError(ErrorCode::InternalError, "http pool: wait unavailable"));
        }

        /**
         * Completed（预算释放重试）或切片到点：重查。
         */
    }
}

result<ConnectionPool::Lease> ConnectionPool::DialReserved(
    const std::shared_ptr<State>& state,
    Entry* dial_entry,
    const PhaseDeadlines& deadlines
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    ,
    diagnostic_detail::RelationScope& relation
#endif
)
{
    auto error = CheckCall(deadlines.total);
    std::shared_ptr<net::IConnection> connection;

    class DialEntryGuard {
    public:
        DialEntryGuard(
            std::shared_ptr<State> state,
            Entry* entry,
            std::shared_ptr<net::IConnection>& connection) noexcept :
            m_state(std::move(state)),
            m_entry(entry),
            m_connection(connection)
        {
        }

        DialEntryGuard(const DialEntryGuard&) = delete;
        DialEntryGuard& operator=(const DialEntryGuard&) = delete;

        void Dismiss() noexcept { m_active = false; }

        ~DialEntryGuard() noexcept
        {
            if (!m_active) {
                return;
            }
            std::lock_guard<std::mutex> lock(m_state->mutex);
            m_entry->connection = std::move(m_connection);
            m_state->RetireLocked(*m_entry);
        }

    private:
        std::shared_ptr<State> m_state;
        Entry* m_entry{nullptr};
        std::shared_ptr<net::IConnection>& m_connection;
        bool m_active{true};
    };

    DialEntryGuard dial_guard(state, dial_entry, connection);
    if (!error) {
        auto dial =
            state->source->Connect(dial_entry->address, {StageDeadline(deadlines.connect_timeout, deadlines.total)});
        error = std::get<0>(dial);
        connection = std::move(std::get<1>(dial));
        if (!error && !connection) {
            error = std::make_error_code(std::errc::io_error);
        }
        if (!error && state->before_dial_handoff_for_test) {
            state->before_dial_handoff_for_test();
        }
    }
    std::lock_guard<std::mutex> lock(state->mutex);
    dial_guard.Dismiss();
    dial_entry->connection = std::move(connection);
    if (state->phase == Phase::Closed) {
        state->RetireLocked(*dial_entry);
        return result<Lease>::err(state->ClosedErrorLocked());
    }
    if (error) {
        state->RetireLocked(*dial_entry);
        if (error == std::errc::operation_canceled) {
            return result<Lease>::err(MakeError(ErrorCode::Cancelled, "http pool: connect cancelled"));
        }
        if (error == std::errc::timed_out) {
            return result<Lease>::err(MakeError(ErrorCode::TimedOut, "http pool: connect timeout"));
        }

        /**
         * 拨号错误走公共桥 NetToError：容量满（no_buffer_space）归
         * Overloaded 而非 TransportError；backend_category/backend_code
         * 保留底层事实。pool 只覆盖 canceled/timed_out/closed 阶段语义。
         */
        return result<Lease>::err(NetToError(error, "http pool: connect failed: " + error.message()));
    }
    try {
        dial_entry->http =
            std::make_shared<Http11Connection>(dial_entry->connection, state->body_limit, state->header_limit);
        auto connection = dial_entry->http;
        dial_entry->phase = Entry::Phase::Active;
        ++state->dialed_total;
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        if (relation.Valid()) {
            relation.Update(diagnostic_detail::RelationPhase::Active, bbt::coroutine::GetLocalCoroutineId(), 0, 0);
        }
        return result<Lease>::ok(Lease(state, std::move(connection), std::move(relation)));
#else
        return result<Lease>::ok(Lease(state, std::move(connection)));
#endif
    } catch (const std::exception& error) {
        state->RetireLocked(*dial_entry);
        return result<Lease>::err(MakeError(ErrorCode::InternalError, error.what()));
    }
}

void ConnectionPool::Lease::Release(bool healthy) noexcept
{

    /**
     * 先取走责任；重复调用、移动源与析构都不再结算。锁内只做本地状态变更。
     */
    const auto state = std::move(m_state);
    auto http = std::move(connection);
    if (!state) {
        return;
    }
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    auto final_phase = diagnostic_detail::RelationPhase::Retired;

    struct FinishDiag {
        diagnostic_detail::RelationScope& scope;
        diagnostic_detail::RelationPhase& phase;

        ~FinishDiag() { scope.End(phase); }
    } finish_diag{m_diag, final_phase};
#endif
    std::lock_guard<std::mutex> lock(state->mutex);
    --state->inflight;
    auto task = state->operation_tasks.find(m_task);
    if (--task->second == 0)
        state->operation_tasks.erase(task);
    auto* entry = state->FindLocked(http.get());
    if (!entry) {
        state->NotifyLocked();
        return;
    }
    if (!healthy || state->phase != Phase::Open) {
        state->RetireLocked(*entry);
        return;
    }
    for (const auto& candidate : state->waiters) {
        if (candidate->origin == entry->origin) {
            auto waiter = candidate;

            /**
             * 连接转交等待者；其在途名额仍属于自己的 Acquire，未领取前不造 Lease。
             */
            entry->phase = Entry::Phase::Active;
            waiter->handed = std::move(http);
            waiter->has_handed = true;
            state->DequeueLocked(waiter);
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            m_diag.End(diagnostic_detail::RelationPhase::Completed);
#endif
            waiter->gate->Notify();
            return;
        }
    }
    [[maybe_unused]] const bool kept = state->AdmitToIdleLocked(*entry);
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    if (kept) {
        final_phase = diagnostic_detail::RelationPhase::Completed;
    }
#endif
}

// clang-format off
}
// clang-format on

// clang-format off
}
// clang-format on
