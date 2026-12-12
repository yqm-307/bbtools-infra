#include <bbt/infra/http/detail/Pool.hpp>

#include <algorithm>

#include <bbt/infra/detail/CloseWait.hpp>

namespace bbt::infra::http {
namespace detail {

ConnectionPool::Lease& ConnectionPool::Lease::operator=(Lease&& other) noexcept
{
    if (this != &other) {
        Release(false);
        connection = std::move(other.connection);
        m_state = std::move(other.m_state);
        m_task = other.m_task;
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

bbt_co_async(result<ConnectionPool::Lease>)
    ConnectionPool::Acquire(const Origin& origin, const net::Address& address, const PhaseDeadlines& deadlines)
{
    const auto state = m_state;
    if (bbt::coroutine::GetLocalCoroutineId() == 0) {
        bbt_co_return result<Lease>::err(MakeError(ErrorCode::InvalidContext, "http pool: coroutine context required"));
    }
    const auto coro_id = bbt::coroutine::GetLocalCoroutineId();
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->phase != Phase::Open) {
            bbt_co_return result<Lease>::err(state->ClosedErrorLocked());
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
    bbt_co_return std::move(lease_result);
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
             * 幂等：物理退役已执行过；首个原因固定，唤醒兜底仍发。
             */
            state->NotifyLocked();
            return;
        }
        state->phase = Phase::Closed;
        for (auto& entry : state->entries) {
            state->RetireLocked(*entry);
        }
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

result<void> ConnectionPool::Close(const CloseOptions& options)
{
    const auto state = m_state;
    if (const auto valid = bbt::infra::detail::ValidateCloseOptions(options); !valid) {
        return result<void>::err(valid.error());
    }
    const bool waits = options.mode == CloseMode::Graceful || options.wait_release;
    const auto domain = bbt::infra::detail::CurrentCloseWaitDomain();
    if (waits && domain == bbt::infra::detail::CloseWaitDomain::Invalid) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "http pool: Close requires coroutine or native host domain"));
    }
    if (options.mode == CloseMode::Graceful || options.wait_release) {
        std::lock_guard<std::mutex> lock(state->mutex);
        const auto self = bbt::coroutine::GetLocalCoroutineId();
        if (self != 0 && state->operation_tasks.count(self) != 0)
            return result<void>::err(MakeError(ErrorCode::InvalidContext, "http pool: Close waits on own lease"));
    }
    const auto reason = bbt::infra::detail::SettleCloseError(options.reason, "http client: closed by owner");
    if (options.mode == CloseMode::Immediate) {
        RequestClose(reason);
        return bbt::infra::detail::FinishCloseWithRelease(
            options, [this](bbt::coroutine::Deadline deadline) { return WaitStopped(deadline); });
    }
    std::deque<std::shared_ptr<Waiter>> pending;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (!state->close_reason) {
            state->close_reason = reason;
        }
        if (state->phase == Phase::Open) {
            state->phase = Phase::Draining;
            pending.swap(state->waiters);
            for (auto& waiter : pending) {
                waiter->in_queue = false;
            }
            state->NotifyLocked();
        }
    }
    for (auto& waiter : pending) {
        waiter->gate->Notify();
    }

    if (domain == bbt::infra::detail::CloseWaitDomain::NativeHost) {
        std::unique_lock<std::mutex> lock(state->mutex);
        for (;;) {
            if (state->inflight == 0) {
                break;
            }
            if (state->phase == Phase::Closed) {
                return result<void>::err(state->ClosedErrorLocked());
            }
            if (std::chrono::steady_clock::now() >= options.deadline) {
                return result<void>::err(MakeError(
                    ErrorCode::TimedOut, "http pool: graceful close deadline expired; responsibility retained"));
            }
            state->cv.wait_until(lock, bbt::infra::detail::NextCloseSlice(options.deadline));
        }
    } else {
        for (;;) {
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                if (state->inflight == 0) {
                    break;
                }
                if (state->phase == Phase::Closed) {
                    return result<void>::err(state->ClosedErrorLocked());
                }
            }
            if (std::chrono::steady_clock::now() >= options.deadline) {
                return result<void>::err(MakeError(
                    ErrorCode::TimedOut, "http pool: graceful close deadline expired; responsibility retained"));
            }
            auto waited = bbt::infra::detail::WaitCloseSlice(
                state->close_signal, bbt::infra::detail::NextCloseSlice(options.deadline));
            if (!waited) {
                return result<void>::err(waited.error());
            }
        }
    }

    /**
     * 责任已归零：退役全部剩余条目，物理回收由 WaitStopped 观察。
     */
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        for (auto& entry : state->entries) {
            state->RetireLocked(*entry);
        }
        state->NotifyLocked();
    }
    return bbt::infra::detail::FinishCloseWithRelease(
        options, [this](bbt::coroutine::Deadline deadline) { return WaitStopped(deadline); });
}

result<void> ConnectionPool::WaitStopped(bbt::coroutine::Deadline deadline)
{
    const auto state = m_state;
    const auto domain = bbt::infra::detail::CurrentCloseWaitDomain();
    if (domain == bbt::infra::detail::CloseWaitDomain::Invalid) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "http pool: WaitStopped requires coroutine or native host domain"));
    }
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->phase == Phase::Open) {
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "http pool: close before WaitStopped"));
        }
    }
    if (domain == bbt::infra::detail::CloseWaitDomain::NativeHost) {
        std::unique_lock<std::mutex> lock(state->mutex);
        for (;;) {
            state->SweepLocked();
            if (state->entries.empty()) {
                return result<void>::ok();
            }
            if (std::chrono::steady_clock::now() >= deadline) {
                return result<void>::err(MakeError(ErrorCode::TimedOut, "http pool: physical stop deadline expired"));
            }
            state->cv.wait_until(lock, bbt::infra::detail::NextCloseSlice(deadline));
        }
    }
    for (;;) {
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->SweepLocked();
            if (state->entries.empty()) {
                return result<void>::ok();
            }
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return result<void>::err(MakeError(ErrorCode::TimedOut, "http pool: physical stop deadline expired"));
        }
        auto waited =
            bbt::infra::detail::WaitCloseSlice(state->close_signal, bbt::infra::detail::NextCloseSlice(deadline));
        if (!waited) {
            return result<void>::err(waited.error());
        }
    }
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

            /**
             * 立即关闭后迟到的连接只能退役；内部仍保留 Dialing，直到拨号方交回条目。
             */
            if (state->phase == Phase::Closed)
                ++stats.retiring;
            else
                ++stats.dialing;
            break;
        case Entry::Phase::Retiring:
            ++stats.retiring;
            break;
        }
    }
    stats.budget = state->entries.size();
    stats.waiting = state->waiters.size();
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
    cv.notify_all();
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
            cv.notify_all();
            return;
        }
    }
}

void ConnectionPool::State::RetireLocked(Entry& entry)
{

    /**
     * 不摘除仍被 DialReserved 借用的条目；迟到成功由拨号方按池状态退役。
     */
    if (entry.phase == Entry::Phase::Dialing && !entry.connection) {
        return;
    }
    entry.phase = Entry::Phase::Retiring;
    if (entry.connection) {
        (void)entry.connection->Close();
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
        cv.notify_all();
        return true;
    }
    return false;
}

void ConnectionPool::State::AdmitToIdleLocked(Entry& entry)
{
    if (phase != Phase::Open) {
        RetireLocked(entry);
        return;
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
    } else {
        RetireLocked(entry);
    }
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
    for (auto next : waiters) {
        if (next->origin == entry->origin) {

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
        if (entry->phase == Entry::Phase::Retiring) {

            /**
             * 只消费 net 真实物理回收凭据，逻辑 Closed 不释放名额；
             * 条目出账后仍在途的租借只由 inflight 记账，归还时按
             * HTTP 连接对象找不到条目也只结算名额（见 Release/Retire）。
             */
            if (entry->connection ? entry->connection->IsReleased() : entry->dial.Empty()) {
                it = entries.erase(it);
                continue;
            }
        } else if (entry->phase == Entry::Phase::Idle) {
            const auto status = entry->connection->Status();
            const bool stale = status.read_eof || status.read_error || status.readable_bytes > 0;
            const bool expired = limits.keepalive_expiry && entry->expire_at <= now;
            if (stale || expired || status.closed) {
                RetireLocked(*entry);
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
    if (const auto gate = CheckCall(deadlines.total)) {
        return result<Lease>::err(MakeError(
            gate == std::errc::operation_canceled ? ErrorCode::Cancelled : ErrorCode::TimedOut,
            "http pool: call ended before acquisition"));
    }

    /**
     * 快路径：sweep 后直接取同 origin 空闲。
     */
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->phase != Phase::Open) {
            return result<Lease>::err(state->ClosedErrorLocked());
        }
        state->SweepLocked();
        std::shared_ptr<Http11Connection> connection;
        if (state->TakeIdleLocked(origin, connection)) {
            return result<Lease>::ok(Lease(state, std::move(connection)));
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
        if (state->entries.size() < state->limits.max_connections) {
            auto entry = std::make_unique<Entry>();
            entry->phase = Entry::Phase::Dialing;
            entry->origin = origin;
            entry->address = address;
            state->entries.push_back(std::move(entry));

            /* 锁外拨号尚未返回，SweepLocked 不会擦除此条目。 */
            Entry* dial_entry = state->entries.back().get();
            lock.unlock();
            return DialReserved(state, dial_entry, deadlines);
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
        {
            std::unique_lock<std::mutex> lock(state->mutex);
            if (state->phase != Phase::Open) {
                return result<Lease>::err(state->ClosedErrorLocked());
            }
            state->SweepLocked();
            std::shared_ptr<Http11Connection> connection;
            if (state->TakeIdleLocked(origin, connection)) {
                return result<Lease>::ok(Lease(state, std::move(connection)));
            }
            if (state->entries.size() < state->limits.max_connections) {
                auto entry = std::make_unique<Entry>();
                entry->phase = Entry::Phase::Dialing;
                entry->origin = origin;
                entry->address = address;
                state->entries.push_back(std::move(entry));
                Entry* dial_entry = state->entries.back().get();
                lock.unlock();
                return DialReserved(state, dial_entry, deadlines);
            }
            state->RetireOtherIdleLocked(origin);
            if (state->waiters.size() >= state->limits.max_queue) {
                return result<Lease>::err(MakeError(ErrorCode::Overloaded, "http pool: queue full"));
            }
            state->waiters.push_back(waiter);
            waiter->in_queue = true;
        }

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
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->DequeueLocked(waiter);
            if (waiter->has_handed && status == bbt::coroutine::WaitStatus::Completed) {
                auto connection = std::move(waiter->handed);
                waiter->has_handed = false;
                return result<Lease>::ok(Lease(state, std::move(connection)));
            }
            if (waiter->has_handed) {

                /**
                 * 首胜不是本等待者（超时/取消/封口赢）：孤儿 handoff 回池。
                 */
                state->AdmitHandedLocked(waiter);
            }
        }
        if (status == bbt::coroutine::WaitStatus::Cancelled) {
            return result<Lease>::err(MakeError(ErrorCode::Cancelled, "http pool: acquire cancelled"));
        }
        const auto now_after = std::chrono::steady_clock::now();
        if (now_after >= pool_deadline) {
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
    const PhaseDeadlines& deadlines)
{
    auto error = CheckCall(deadlines.total);
    std::shared_ptr<net::IConnection> connection;
    net::PhysicalDialReservation reservation;

    class DialEntryGuard {
    public:
        DialEntryGuard(
            std::shared_ptr<State> state,
            Entry* entry,
            std::shared_ptr<net::IConnection>& connection,
            net::PhysicalDialReservation& reservation) noexcept :
            m_state(std::move(state)),
            m_entry(entry),
            m_connection(connection),
            m_reservation(reservation)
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
            if (m_connection) {
                m_entry->connection = std::move(m_connection);
                m_reservation.Reset();
                m_state->RetireLocked(*m_entry);
            } else {
                m_reservation.Reset();
                m_entry->phase = Entry::Phase::Retiring;
            }
            m_state->SweepLocked();
            m_state->NotifyLocked();
        }

    private:
        std::shared_ptr<State> m_state;
        Entry* m_entry{nullptr};
        std::shared_ptr<net::IConnection>& m_connection;
        net::PhysicalDialReservation& m_reservation;
        bool m_active{true};
    };

    DialEntryGuard dial_guard(state, dial_entry, connection, reservation);
    if (!error) {
        auto dial = net::DialAccess::Connect(
            *state->source,
            dial_entry->address,
            {StageDeadline(deadlines.connect_timeout, deadlines.total)},
            dial_entry->dial);
        error = dial.error;
        connection = std::move(dial.connection);
        reservation = std::move(dial.reservation);
        if (!error && state->before_dial_handoff_for_test) {
            state->before_dial_handoff_for_test();
        }
    }
    std::lock_guard<std::mutex> lock(state->mutex);
    dial_guard.Dismiss();
    if (error) {
        reservation.Reset();
        dial_entry->phase = Entry::Phase::Retiring;
        state->SweepLocked();
        state->NotifyLocked();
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
    dial_entry->connection = std::move(connection);
    if (state->phase != Phase::Open) {
        reservation.Reset();
        state->RetireLocked(*dial_entry);
        return result<Lease>::err(state->ClosedErrorLocked());
    }
    reservation.Reset();
    try {
        dial_entry->http =
            std::make_shared<Http11Connection>(dial_entry->connection, state->body_limit, state->header_limit);
        auto connection = dial_entry->http;
        dial_entry->phase = Entry::Phase::Active;
        state->cv.notify_all();
        return result<Lease>::ok(Lease(state, std::move(connection)));
    } catch (const std::exception& error) {
        state->RetireLocked(*dial_entry);
        return result<Lease>::err(MakeError(ErrorCode::InternalError, error.what()));
    }
}

Error ConnectionPool::ClosedError()
{
    return MakeError(ErrorCode::Closed, "http pool: closed");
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
    for (auto waiter : state->waiters) {
        if (waiter->origin == entry->origin) {

            /**
             * 连接转交等待者；其在途名额仍属于自己的 Acquire，未领取前不造 Lease。
             */
            entry->phase = Entry::Phase::Active;
            waiter->handed = std::move(http);
            waiter->has_handed = true;
            state->DequeueLocked(waiter);
            waiter->gate->Notify();
            return;
        }
    }
    state->AdmitToIdleLocked(*entry);
}

// clang-format off
}
// clang-format on

// clang-format off
}
// clang-format on
