#include "bbt/infra/mongo/detail/MongoRuntime.hpp"
#include "bbt/infra/mongo/detail/MongoCursorState.hpp"
#include <bbt/infra/mongo/MongoClient.hpp>

#include <algorithm>
#include <chrono>
#include <iterator>
#include <limits>
#include <new>
#include <system_error>

#include <bbt/coroutine/coroutine.hpp>

/**
 * 关闭等待的执行域与协程分片
 */
#include <bbt/infra/detail/CloseWait.hpp>

#include <bsoncxx/v1/document/value.hpp>
#include <bsoncxx/v1/document/view.hpp>
#include <bsoncxx/v1/exception.hpp>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <mongocxx/exception/exception.hpp>
#include <mongocxx/exception/operation_exception.hpp>
#include <mongocxx/v1/aggregate_options.hpp>
#include <mongocxx/v1/collection.hpp>
#include <mongocxx/v1/pipeline.hpp>
#include <mongocxx/v1/cursor.hpp>
#include <mongocxx/v1/database.hpp>
#include <mongocxx/v1/bulk_write.hpp>
#include <mongocxx/v1/delete_many_result.hpp>
#include <mongocxx/v1/delete_one_result.hpp>
#include <mongocxx/v1/find_options.hpp>
#include <mongocxx/v1/hint.hpp>
#include <mongocxx/v1/indexes.hpp>
#include <bsoncxx/v1/types/value.hpp>
#include "bbt/infra/mongo/detail/MongoBulkWrite.hpp"
#include <mongocxx/v1/insert_many_result.hpp>
#include <mongocxx/v1/insert_one_result.hpp>
#include <mongocxx/v1/server_error.hpp>
#include <mongocxx/v1/update_many_result.hpp>
#include <mongocxx/v1/update_one_result.hpp>

namespace bbt::infra::mongo_detail {

namespace {

thread_local MongoRuntime* g_worker_runtime = nullptr;
thread_local std::thread::id g_worker_thread;
thread_local std::size_t g_worker_index = 0;

void SetRawReplies(MongoOpOutcome& out, std::vector<mongo::Document> replies)
{
    if (replies.empty())
        return;
    out.raw_reply = std::move(replies.front());
    replies.erase(replies.begin());
    out.raw_replies = std::move(replies);
}

mongo::Document RawWriteReply(const mongocxx::v1::bulk_write::result& result)
{
    auto raw = bsoncxx::builder::basic::make_document(
        bsoncxx::builder::basic::kvp("nInserted", result.inserted_count()),
        bsoncxx::builder::basic::kvp("nMatched", result.matched_count()),
        bsoncxx::builder::basic::kvp("nModified", result.modified_count()),
        bsoncxx::builder::basic::kvp("nDeleted", result.deleted_count()),
        bsoncxx::builder::basic::kvp("nUpserted", result.upserted_count()));
    return DocOf(bsoncxx::v1::document::view{raw.view().data(), raw.view().length()});
}

/**
 * 测试接缝（detail-only，进程内唯一）：finalizer 交接阶段的停靠门 + 回收观察。
 * 放在静态存储而不是 owner 上，有两个硬理由：最后引用归零后测试已无法经 owner
 * 放行停靠；delete 之后连成员都不存在，观察值必须活得比对象久。生产路径只是
 * 多几次原子读/写，不停靠、不观察。
 */
struct FinalizerHandoffGateForTest {
    std::mutex mtx;
    std::condition_variable cv;
    std::atomic_bool paused{false};

    /**
     * mtx 保护：finalizer 已停在交接前一刻
     */
    bool at_stage{false};
    std::atomic<const MongoRuntime*> watched{nullptr};
    std::atomic<int> reclaim_count{0};
    std::atomic<std::thread::id> reclaim_thread{};
};

FinalizerHandoffGateForTest& HandoffGate()
{

    /**
     * 故意不析构：进程退出时可能有 detached finalizer 仍在跑。
     */
    static FinalizerHandoffGateForTest* gate = new FinalizerHandoffGateForTest();
    return *gate;
}

/**
 * finalizer 在「Finalize 完成、delete 责任尚未交接」处停靠，直到测试放行。
 */
void ParkFinalizerHandoffForTest()
{
    auto& gate = HandoffGate();
    std::unique_lock<std::mutex> lk(gate.mtx);
    gate.at_stage = true;
    gate.cv.notify_all();
    gate.cv.wait(lk, [&] { return !gate.paused.load(std::memory_order_acquire); });
    gate.at_stage = false;
}

/**
 * 回收观察：delete 之前记录执行线程，delete 之后累加计数——能读到计数就说明
 * 析构真的完成了。两条候选删除路径（Dispose / FinalizerLoop）都经此记账，
 * 故计数为 1 即「恰好删一次」。
 */
bool BeginReclaimObservationForTest(const MongoRuntime* owner) noexcept
{
    auto& gate = HandoffGate();
    if (gate.watched.load(std::memory_order_acquire) != owner)
        return false;
    gate.reclaim_thread.store(std::this_thread::get_id(), std::memory_order_release);
    return true;
}

void EndReclaimObservationForTest(bool observe) noexcept
{
    if (observe)
        HandoffGate().reclaim_count.fetch_add(1, std::memory_order_acq_rel);
}

/**
 * 关闭进度等待：受管协程按 `min(deadline, now+50ms)` 分片挂起，native 宿主用
 * 条件变量有界等待同一谓词。事件方（Publish / Teardown / finalizer）先落定状态
 * 再唤醒，故「登记后复查谓词」即可闭合丢唤醒窗口。谓词为真返回成功；到期返回
 * TimedOut 并保留封口与在途责任，不换模式、不续预算。
 */
template <class Pred>
result<void> WaitCloseProgress(
    std::mutex& mtx,
    std::condition_variable& cv,
    std::vector<bbt::coroutine::sync::CoWaiter::SPtr>& waiters,
    bbt::coroutine::Deadline deadline,
    const char* timeout_message,
    Pred&& pred)
{
    using bbt::infra::detail::CloseWaitDomain;
    const auto domain = bbt::infra::detail::CurrentCloseWaitDomain();
    if (domain == CloseWaitDomain::Invalid) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "mongo: close wait requires coroutine or native host"));
    }
    if (domain == CloseWaitDomain::NativeHost) {
        std::unique_lock<std::mutex> lock(mtx);
        if (!cv.wait_until(lock, deadline, pred))
            return result<void>::err(MakeError(ErrorCode::TimedOut, timeout_message));
        return result<void>::ok();
    }
    for (;;) {
        if (pred())
            return result<void>::ok();
        if (std::chrono::steady_clock::now() >= deadline)
            return result<void>::err(MakeError(ErrorCode::TimedOut, timeout_message));
        auto waiter = bbt::coroutine::sync::CoWaiter::Create();
        if (!waiter)
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "mongo: close wait signal unavailable"));
        {
            std::lock_guard<std::mutex> lock(mtx);
            if (pred())
                return result<void>::ok();
            waiters.push_back(waiter);
        }
        auto slice = bbt::infra::detail::WaitCloseSlice(waiter, bbt::infra::detail::NextCloseSlice(deadline));
        {
            std::lock_guard<std::mutex> lock(mtx);
            auto& pending = waiters;
            pending.erase(std::remove(pending.begin(), pending.end(), waiter), pending.end());
        }
        if (!slice)
            return result<void>::err(std::move(slice).error());
    }
}

// clang-format off
}
// clang-format on

/**
 * MongoRuntime
 */
std::shared_ptr<MongoRuntime> MongoRuntime::Create(mongo::MongoClientOptions config, bbt::coroutine::CoObjectInfo info)
{

    /**
     * 自定义删除器是「join 不落 Co worker」的一半：引用归零可能发生在协程 worker 上，
     * 那里既不能等 driver 也不能 pthread join。
     */
    return std::shared_ptr<MongoRuntime>(new MongoRuntime(std::move(config), std::move(info)), &MongoRuntime::Dispose);
}

void MongoRuntime::Dispose(MongoRuntime* self) noexcept
{

    /**
     * 成功启动的 owner 在 Start 时已前置创建 finalizer；引用归零只投递
     * 「收口 + delete」请求，绝不在调用线程（可能是 Co worker）执行 join。
     * 交接 delete 责任与最后一次成员访问同在一个临界区：finalizer 判定 delete_self
     * 也要取这把锁，必须先完成本线程的解锁才能拿到它，所以 notify 必然落在对象仍
     * 存活时，交出责任后除解锁外不再触碰 self。若把通知留到解锁之后，finalizer
     * 可能已经取走 delete 责任并释放对象，通知就会落在已释放的条件变量上。
     */
    {
        std::lock_guard<std::mutex> lk(self->m_finalize_mtx);
        if (self->m_finalizer_started.load(std::memory_order_acquire) && !self->m_finalize_done) {
            self->m_dispose_requested = true;
            self->m_finalize_cv.notify_one();
            return;
        }
    }

    /**
     * 无 finalizer 上下文 ⇒ 从未成功启动（worker 只在 finalizer 就绪后创建），
     * 或 finalizer 已完成：本线程直接释放，无 join。
     */
    const bool observe = BeginReclaimObservationForTest(self);
    delete self;
    EndReclaimObservationForTest(observe);
}

MongoRuntime::~MongoRuntime()
{

    /**
     * 删除器保证：finalizer 已完成，或从未成功启动（无 worker/在途 driver）。
     * 后一种情况在本线程补做幂等封口；此时没有可 join 的 worker。
     */
    if (!m_finalized.load(std::memory_order_acquire))
        Finalize();
}

result<void> MongoRuntime::Start()
{
    if (bbt::infra::detail::CurrentCloseWaitDomain() == bbt::infra::detail::CloseWaitDomain::Invalid) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "mongo: start requires coroutine or native host"));
    }
    bool spawn_failed = false;
    {
        std::lock_guard<std::mutex> lifecycle(m_lifecycle_mtx);
        const int state = m_state.load();
        if (state == kClosing || state == kClosed)
            return result<void>::err(MakeError(ErrorCode::Closed, "mongo runtime is closing or closed"));
        if (state != kCreated)
            return result<void>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo runtime already started or starting"));
        if (!g_scheduler->IsInitialized())
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "coroutine runtime not initialized"));

        /*
         * Close 与启动资源装配串行；若 Close 先封口，Start 连临时 lease 都不会取得。
         * worker 创建前先准备 finalizer，部分启动失败也走同一回收路径。
         */
        auto pool = AcquireMongoPool(EffectiveUri(m_config));
        if (!pool)
            return result<void>::err(std::move(pool).error());
        auto ready = m_engine.Start();
        if (!ready)
            return result<void>::err(std::move(ready).error());
        if (!StartFinalizerThread())
            return result<void>::err(MakeError(ErrorCode::InternalError, "mongo: failed to prepare finalizer thread"));
        m_pool = std::move(pool).value();
        m_state.store(kStarting);

        std::lock_guard<std::mutex> workers(m_workers_mtx);
        try {
            if (m_spawn_fail_at.load(std::memory_order_relaxed) == kSpawnFailReserve)
                throw std::bad_alloc();
            m_workers.reserve(m_config.worker_threads);
            for (std::size_t i = 0; i < m_config.worker_threads; ++i) {
                if (m_spawn_fail_at.load(std::memory_order_relaxed) == i)
                    throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again));
                const auto worker_index = i;
                m_workers.emplace_back([this, worker_index] { WorkerLoop(worker_index); });
            }
        } catch (...) {
            spawn_failed = true;
        }
    }
    if (spawn_failed) {
        BeginClose(MakeError(ErrorCode::Closed, "mongo runtime closed by owner"));
        RequestFinalization();

        /**
         * 保留宿主 Start 失败返回时已归还 lease 的约定；协程域交给 finalizer。
         */
        if (bbt::infra::detail::CurrentCloseWaitDomain() == bbt::infra::detail::CloseWaitDomain::NativeHost) {
            auto stopped = WaitPhysicalClose(bbt::coroutine::Deadline::max());
            (void)stopped;
        }
        return result<void>::err(MakeError(ErrorCode::InternalError, "mongo: failed to spawn worker threads"));
    }

    /**
     * 每个已创建的 worker 即使遇到并发 Close 也先登记再退出。等登记时不持有
     * 生命周期锁，让 Close 可先封口；协程域按 CoWaiter 让出，不阻塞 worker 线程。
     */
    auto started = WaitCloseProgress(
        m_workers_mtx,
        m_workers_cv,
        m_workers_waiters,
        bbt::coroutine::Deadline::max(),
        "mongo: worker startup timed out",
        [this] {
            return m_started_workers.load(std::memory_order_acquire) == static_cast<int>(m_config.worker_threads);
        });
    if (!started) {
        BeginClose(MakeError(ErrorCode::Closed, "mongo runtime closed during start"));
        RequestFinalization();
        return started;
    }
    std::lock_guard<std::mutex> lifecycle(m_lifecycle_mtx);
    if (m_state.load() != kStarting)
        return result<void>::err(MakeError(ErrorCode::Closed, "mongo runtime is closing or closed"));
    m_state.store(kRunning);
    return result<void>::ok();
}

result<void> MongoRuntime::CheckHandleAdmission() const
{
    const int state = m_state.load();
    if (state == kClosing || state == kClosed)
        return result<void>::err(MakeError(ErrorCode::Closed, "mongo runtime is closing or closed"));
    if (state != kRunning)
        return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "mongo runtime not started"));
    return result<void>::ok();
}

std::shared_ptr<MongoRuntime> MongoRuntime::FromClientForTest(const mongo::MongoClient& client)
{
    return client.m_runtime;
}

result<void> MongoRuntime::PreCheck() const
{
    if (!bbt::coroutine::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "mongo command must run in coroutine context"));
    return CheckHandleAdmission();
}

bbt_co_async result<MongoOpOutcome> MongoRuntime::Submit(
    MongoTarget target,
    MongoOp::Kind kind,
    mongo::Document doc,
    mongo::Document update,
    const CallOptions& options,
    std::vector<mongo::Document> docs)
{
    auto op = std::make_shared<MongoOp>(shared_from_this(), std::move(target), kind, std::move(doc), std::move(update));
    op->m_docs = std::move(docs);
    return bbt_co_await Submit(op, options);
}

bbt_co_async result<MongoOpOutcome> MongoRuntime::SubmitBulkWrite(
    MongoTarget target,
    std::vector<mongo::WriteModel> models,
    mongo::BulkWriteOptions options,
    const CallOptions& call)
{
    auto op = std::make_shared<MongoOp>(
        shared_from_this(), std::move(target), MongoOp::Kind::BulkWrite, mongo::Document{}, mongo::Document{});
    op->m_write_models = std::move(models);
    op->m_bulk_options = options;
    return bbt_co_await Submit(op, call);
}

bbt_co_async result<mongo::CursorBatch> MongoRuntime::SubmitCursor(
    const std::shared_ptr<MongoCursorState>& cursor,
    MongoOp::Kind kind,
    std::size_t batch_size,
    const CallOptions& options)
{
    if (cursor->closed.load())
        return result<mongo::CursorBatch>::err(MakeError(ErrorCode::Closed, "mongo cursor is closed"));
    auto op = std::make_shared<MongoOp>(shared_from_this(), cursor->target, kind, mongo::Document{}, mongo::Document{});
    op->m_cursor = cursor;
    op->m_cursor_batch_size = batch_size;
    if (kind == MongoOp::Kind::CursorNext)
        op->m_worker_affinity = cursor->worker_affinity;
    auto outcome = bbt_co_await Submit(op, options);
    if (!outcome)
        return result<mongo::CursorBatch>::err(std::move(outcome).error());
    auto out = std::move(outcome).value();
    return result<mongo::CursorBatch>::ok(
        {std::move(out.docs),
         op->m_cursor_exhausted,
         std::move(out.raw_reply).value_or(mongo::Document{}),
         std::move(out.raw_replies)});
}

#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS

/**
 * 入队方持队列锁发布记录；worker、调用方及封口只在同一锁下推进采集阶段。
 */
void MongoRuntime::_CaptureOpQueued(MongoOp& op) noexcept
{
    if (__builtin_expect(diagnostic_detail::CaptureEnabled(), false)) {
        const auto caller_id = bbt::coroutine::GetLocalCoroutineId();
        op.m_diagRelation = diagnostic_detail::RelationScope{
            diagnostic_detail::RecordRelationBegin(
                diagnostic_detail::RelationKind::MongoOpExecution,
                diagnostic_detail::RelationPhase::Queued,
                m_diagId,
                m_diagId,
                diagnostic_detail::NextAttemptId(),
                caller_id,
                0,
                0,
                false,
                "mongo-op"),
            diagnostic_detail::RelationPhase::Retired};
        if (op.m_diagRelation.Valid()) {
            op.m_diagCallerId = caller_id;
        }
    }
}

void MongoRuntime::_CaptureOpActive(MongoOp& op, std::size_t worker_index) noexcept
{
    if (op.m_diagCallerId == 0)
        return;
    std::lock_guard<std::mutex> lock(m_queue_mtx);
    op.m_diagWorkerIndex = worker_index;
    op.m_diagRelation.Update(
        op.m_diagCallerExited ? diagnostic_detail::RelationPhase::CallerExitedInDriver
                              : diagnostic_detail::RelationPhase::Active,
        op.m_diagCallerExited ? 0 : op.m_diagCallerId,
        worker_index,
        0,
        op.m_diagCallerExited);
}

void MongoRuntime::_CaptureOpCallerExited(MongoOp& op) noexcept
{
    if (op.m_diagCallerId == 0 || op.m_phase.load() == MongoOp::Phase::kDone)
        return;
    std::lock_guard<std::mutex> lock(m_queue_mtx);
    op.m_diagCallerExited = true;
    op.m_diagRelation.Update(
        op.m_diagWorkerIndex ? diagnostic_detail::RelationPhase::CallerExitedInDriver
                             : diagnostic_detail::RelationPhase::Queued,
        0,
        op.m_diagWorkerIndex.value_or(0),
        0,
        true);
}

void MongoRuntime::_EndOpCapture(MongoOp& op, diagnostic_detail::RelationPhase phase) noexcept
{
    if (op.m_diagCallerId == 0)
        return;
    std::lock_guard<std::mutex> lock(m_queue_mtx);
    op.m_diagRelation.End(phase);
}
#endif

bbt_co_async result<MongoOpOutcome> MongoRuntime::Submit(const std::shared_ptr<MongoOp>& op, const CallOptions& options)
{
    bool dispatched = false;
    const auto account = [&](result<MongoOpOutcome> outcome) {
        if (outcome) {
            m_completed_total.fetch_add(1, std::memory_order_relaxed);
        } else {
            const auto code = outcome.error().code;
            if (!dispatched && code == ErrorCode::Closed) {
                m_rejected_closed_total.fetch_add(1, std::memory_order_relaxed);
            } else if (!dispatched && code == ErrorCode::Overloaded) {
                m_rejected_overloaded_total.fetch_add(1, std::memory_order_relaxed);
            } else {
                m_failed_total.fetch_add(1, std::memory_order_relaxed);
                if (code == ErrorCode::TimedOut)
                    m_timed_out_total.fetch_add(1, std::memory_order_relaxed);
                if (code == ErrorCode::Cancelled)
                    m_cancelled_total.fetch_add(1, std::memory_order_relaxed);
            }
        }
        return outcome;
    };
    auto pre = PreCheck();
    if (!pre)
        return account(result<MongoOpOutcome>::err(std::move(pre).error()));

    auto sig = bbt::coroutine::sync::CoWaiter::Create();
    if (!sig)
        return account(
            result<MongoOpOutcome>::err(
                MakeError(ErrorCode::RuntimeUnavailable, "mongo: coroutine waiter unavailable")));
    op->m_sig = sig;

    bbt::coroutine::WaitOptions wait;
    wait.deadline = options.deadline;

    /*
     * 事件先登记，再把 op 暴露给 Teardown：CoWaiter 不锁存登记前的通知。
     * 已登记事件承接 Finish 对尚未 park 的协程的唤醒。事件登记失败（过期、
     * 取消、上下文非法）时既不登记 op，也不入队。
     */
    const auto status = sig->WaitWithCallback(wait, [&]() -> bool {
        if (!m_waiters.Register(sig) || !RegisterOp(op)) {
            op->m_phase.store(MongoOp::Phase::kDone);
            op->Finish(result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo runtime closed")));
            return true;
        }

        /*
         * 唯一一次发起型投递。接纳判定与入队同临界区：满则确定性
         * Overloaded，stopping 则 Closed；接纳失败路径置 kDone 后
         * Finish，保证已登记 op 反登记。
         */
        std::optional<Error> fail;
        {
            std::lock_guard<std::mutex> lk(m_queue_mtx);
            if (!m_queue_stopping && m_queue.size() < m_config.max_queue) {
                m_queue.push_back(op);
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
                _CaptureOpQueued(*op);
#endif
                m_submitted_total.fetch_add(1, std::memory_order_relaxed);
                if (op->m_worker_affinity)
                    m_queue_cv.notify_all();
                else
                    m_queue_cv.notify_one();
                dispatched = true;
            } else {
                fail = MakeError(
                    m_queue_stopping ? ErrorCode::Closed : ErrorCode::Overloaded,
                    m_queue_stopping ? "mongo runtime closed" : "mongo: pending queue is full");
            }
        }
        if (fail) {
            op->m_phase.store(MongoOp::Phase::kDone);

            /**
             * Finish 内部 MaybeUnregister→UnregisterOp 取 m_ops_mtx，
             * 与已释放的 m_queue_mtx 不构成回环。
             */
            op->Finish(result<MongoOpOutcome>::err(std::move(*fail)));
        }
        return true;
    });

    /**
     * 等待位已退出；若仍在 driver 中，m_ops 继续保活该 op 到物理收口。
     */
    m_waiters.Unregister(sig.get());

    if (status == bbt::coroutine::WaitStatus::Completed) {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        _CaptureOpCallerExited(*op);
#endif
        if (op->m_outcome)
            return account(std::move(*op->m_outcome));
        return account(
            result<MongoOpOutcome>::err(
                MakeError(ErrorCode::InternalError, "internal: mongo op completed without outcome")));
    }

    /**
     * deadline/取消首胜：未派发 op 直接摘除、不发送；已派发 op 先发布
     * 一次逻辑终态，driver 调用继续到自身超时——op/lease/payload 保活到
     * 物理收口，迟到 driver 结果只消费不交付（Finish CAS 保证唯一终态）。
     */
    if (!dispatched)
        op->m_phase.store(MongoOp::Phase::kDone);
    const auto wait_err = WaitStatusToError(status);
    op->Finish(result<MongoOpOutcome>::err(wait_err));
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    _CaptureOpCallerExited(*op);
#endif
    return account(result<MongoOpOutcome>::err(wait_err));
}

/**
 * worker 线程域
 */
void MongoRuntime::WorkerLoop(std::size_t worker_index) noexcept
{
    g_worker_runtime = this;
    g_worker_thread = std::this_thread::get_id();
    g_worker_index = worker_index;

    /**
     * 起跑登记：在触碰任何 owner 状态之前完成，使 Start 的起跑闩可确定性
     * 判定「全部线程已起跑」。仅此一处取 m_workers_mtx，之后不再需要。
     */
    const auto register_delay = m_worker_register_delay_ms.load(std::memory_order_relaxed);
    if (register_delay > 0) {
        std::unique_lock<std::mutex> delay_lk(m_workers_mtx);
        m_workers_cv.wait_for(delay_lk, std::chrono::milliseconds(register_delay), [this] {
            const int state = m_state.load();
            return state == kClosing || state == kClosed;
        });
    }

    std::vector<bbt::coroutine::sync::CoWaiter::SPtr> woken;
    {
        std::lock_guard<std::mutex> lk(m_workers_mtx);
        m_live_workers.fetch_add(1);
        m_started_workers.fetch_add(1, std::memory_order_release);
        woken.swap(m_workers_waiters);
    }
    m_workers_cv.notify_all();
    for (auto& waiter : woken)
        waiter->Notify();
    WorkerCursors cursors;
    WorkerSessions sessions;
    WorkerStreams streams;
    const auto eligible = [worker_index](const auto& op) {
        return !op->m_worker_affinity || *op->m_worker_affinity == worker_index;
    };
    const auto closed = [](const auto& pinned) {
        return pinned->closed.load();
    };
    for (;;) {
        std::shared_ptr<MongoOp> op;
        std::shared_ptr<MongoCursorState> cursor_cleanup;
        std::shared_ptr<MongoSessionState> session_cleanup;
        std::shared_ptr<MongoChangeStreamState> stream_cleanup;
        {
            std::unique_lock<std::mutex> lk(m_queue_mtx);
            m_queue_cv.wait(lk, [&] {
                return m_queue_stopping || std::any_of(cursors.begin(), cursors.end(), closed)
                       || std::any_of(sessions.begin(), sessions.end(), closed)
                       || std::any_of(streams.begin(), streams.end(), closed)
                       || std::any_of(m_queue.begin(), m_queue.end(), eligible);
            });
            if (m_queue_stopping)
                break;
            auto prev = cursors.before_begin();
            for (auto it = cursors.begin(); it != cursors.end(); ++it, ++prev) {
                if (closed(*it)) {
                    cursor_cleanup = std::move(*it);
                    cursors.erase_after(prev);
                    break;
                }
            }
            if (!cursor_cleanup) {
                auto session_prev = sessions.before_begin();
                for (auto it = sessions.begin(); it != sessions.end(); ++it, ++session_prev) {
                    if (closed(*it)) {
                        session_cleanup = std::move(*it);
                        sessions.erase_after(session_prev);
                        break;
                    }
                }
            }
            if (!cursor_cleanup && !session_cleanup) {
                auto stream_prev = streams.before_begin();
                for (auto it = streams.begin(); it != streams.end(); ++it, ++stream_prev) {
                    if (closed(*it)) {
                        stream_cleanup = std::move(*it);
                        streams.erase_after(stream_prev);
                        break;
                    }
                }
            }
            if (!cursor_cleanup && !session_cleanup && !stream_cleanup) {
                const auto it = std::find_if(m_queue.begin(), m_queue.end(), eligible);
                op = std::move(*it);
                m_queue.erase(it);
            }
        }
        if (cursor_cleanup) {
            ReleaseCursor(*cursor_cleanup);
            continue;
        }
        if (session_cleanup) {
            ReleaseSession(*session_cleanup);
            continue;
        }
        if (stream_cleanup) {
            ReleaseStream(*stream_cleanup);
            continue;
        }

        /**
         * 已被 deadline/取消/close 认领时不再调用 driver；反登记仍要等发布完成。
         * 二次检查覆盖取出后到标记 kRunning 之间的竞争。
         */
        if (op->IsFinishing()) {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            _EndOpCapture(*op, diagnostic_detail::RelationPhase::Retired);
#endif
            op->m_phase.store(MongoOp::Phase::kDone);
            op->MaybeUnregister();
            continue;
        }
        op->m_phase.store(MongoOp::Phase::kRunning);
        if (op->IsFinishing()) {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
            _EndOpCapture(*op, diagnostic_detail::RelationPhase::Retired);
#endif
            op->m_phase.store(MongoOp::Phase::kDone);
            op->MaybeUnregister();
            continue;
        }
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        _CaptureOpActive(*op, worker_index);
#endif
        m_busy_workers.fetch_add(1, std::memory_order_relaxed);
        auto r = RunDriverCall(*op, cursors, sessions, streams);
        if (op->m_cursor && (!r || op->m_cursor_exhausted)) {
            if (!r)
                op->m_cursor->closed.store(true);
            ReleaseCursor(*op->m_cursor);
            cursors.remove(op->m_cursor);
        }

        /**
         * session 只有创建失败或已封口才释放：普通 op 失败（服务端拒绝、
         * 事务标签）不释放，是否重试由调用方依标签决策。stream 任一失败即
         * driver 侧不可恢复（try_next 抛出后状态为 is_dead），封口并释放。
         */
        if (op->m_session && (op->m_session->closed.load() || (op->m_kind == MongoOp::Kind::SessionCreate && !r))) {
            op->m_session->closed.store(true);
            ReleaseSession(*op->m_session);
            sessions.remove(op->m_session);
        }
        if (op->m_stream && (!r || op->m_stream->closed.load())) {
            op->m_stream->closed.store(true);
            ReleaseStream(*op->m_stream);
            streams.remove(op->m_stream);
        }
        if (op->IsFinishing())
            m_late_driver_reclaimed_total.fetch_add(1, std::memory_order_relaxed);
        m_busy_workers.fetch_sub(1, std::memory_order_relaxed);
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        _EndOpCapture(*op, diagnostic_detail::RelationPhase::Completed);
#endif
        op->m_phase.store(MongoOp::Phase::kDone);
        Publish(op, std::move(r));
    }

    /**
     * Teardown 摘下业务队列，但游标、session 与 stream 仍由各自固定 worker 释放。
     */
    for (const auto& cursor : cursors) {
        cursor->closed.store(true);
        ReleaseCursor(*cursor);
    }
    for (const auto& session : sessions) {
        session->closed.store(true);
        ReleaseSession(*session);
    }
    for (const auto& stream : streams) {
        stream->closed.store(true);
        ReleaseStream(*stream);
    }
    m_live_workers.fetch_sub(1);
    DrainNotify();
    g_worker_runtime = nullptr;
    g_worker_thread = std::thread::id{};
    g_worker_index = 0;
}

void MongoRuntime::RequestCursorClose(MongoCursorState& cursor) noexcept
{
    {

        /**
         * 与 worker 共用等待锁，避免封口落在谓词检查与进入等待之间。
         */
        std::lock_guard<std::mutex> lock(m_queue_mtx);
        if (cursor.closed.exchange(true))
            return;
    }
    m_queue_cv.notify_all();
}

void MongoRuntime::ReleaseCursor(MongoCursorState& cursor) noexcept
{
    cursor.position.reset();
    cursor.cursor.reset();
    cursor.lease.reset();
    if (cursor.closed.load())
        cursor.initial_replies.clear();
    cursor.released.store(true);
    WakePublishWaiters();
}

bbt_co_async result<MongoOpOutcome> MongoRuntime::SubmitSession(
    const std::shared_ptr<MongoSessionState>& session,
    MongoOp::Kind kind,
    mongo::TransactionOptions options,
    const CallOptions& call,
    MongoTarget target,
    mongo::Document doc)
{
    if (!session || session->closed.load())
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo session is closed"));
    auto op = std::make_shared<MongoOp>(shared_from_this(), std::move(target), kind, std::move(doc), mongo::Document{});
    op->m_session = session;
    op->m_transaction_options = std::move(options);

    /**
     * 创建 op 无亲和（任一 worker 接纳并固定 session）；后续 op 固定回
     * 创建 worker——driver session 与 lease 只在那个 worker 上访问。
     */
    if (kind != MongoOp::Kind::SessionCreate)
        op->m_worker_affinity = session->worker_affinity;
    return bbt_co_await Submit(op, call);
}

bbt_co_async result<MongoOpOutcome> MongoRuntime::SubmitStream(
    const std::shared_ptr<MongoChangeStreamState>& stream,
    MongoOp::Kind kind,
    const CallOptions& call)
{
    if (!stream || stream->closed.load())
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo change stream is closed"));
    auto op = std::make_shared<MongoOp>(shared_from_this(), stream->target, kind, mongo::Document{}, mongo::Document{});
    op->m_stream = stream;
    if (kind != MongoOp::Kind::StreamCreate)
        op->m_worker_affinity = stream->worker_affinity;
    return bbt_co_await Submit(op, call);
}

void MongoRuntime::RequestSessionClose(MongoSessionState& session) noexcept
{
    {
        std::lock_guard<std::mutex> lock(m_queue_mtx);
        if (session.closed.exchange(true))
            return;
    }
    m_queue_cv.notify_all();
}

void MongoRuntime::RequestStreamClose(MongoChangeStreamState& stream) noexcept
{
    {
        std::lock_guard<std::mutex> lock(m_queue_mtx);
        if (stream.closed.exchange(true))
            return;
    }
    m_queue_cv.notify_all();
}

void MongoRuntime::ReleaseSession(MongoSessionState& session) noexcept
{
    session.session.reset();
    session.lease.reset();
    session.released.store(true);
    WakePublishWaiters();
}

void MongoRuntime::ReleaseStream(MongoChangeStreamState& stream) noexcept
{
    stream.stream.reset();
    stream.lease.reset();
    stream.released.store(true);
    WakePublishWaiters();
}

result<MongoOpOutcome> MongoRuntime::RunCursorCall(MongoOp& op, WorkerCursors& cursors)
{
    constexpr std::size_t default_batch_size = 64;
    auto& state = *op.m_cursor;
    if (state.closed.load())
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo cursor is closed"));

    MongoOpOutcome out;
    if (op.m_kind == MongoOp::Kind::CursorCreate) {
        MongoReplyCapture capture{MongoReplyCapture::Kind::Cursor};

        /**
         * 先登记，保证创建失败或调用方取消时仍由本 worker 释放资源。
         */
        cursors.push_front(op.m_cursor);
        state.worker_affinity = g_worker_index;
        if (state.aggregate) {
            mongocxx::v1::pipeline pipeline;
            for (const auto& stage : state.aggregate->pipeline) {
                auto view = ViewOf(stage, "aggregation stage");
                if (!view)
                    return result<MongoOpOutcome>::err(std::move(view).error());
                pipeline.append_stage(view.value());
            }
            mongocxx::v1::aggregate_options options;
            const auto& aggregate = *state.aggregate;
            options.max_time(aggregate.max_time.value_or(m_config.socket_timeout));
            const auto size = aggregate.batch_size;
            options.batch_size(static_cast<std::int32_t>(size ? size : default_batch_size));
            if (aggregate.allow_disk_use)
                options.allow_disk_use(*aggregate.allow_disk_use);
            if (aggregate.bypass_document_validation)
                options.bypass_document_validation(*aggregate.bypass_document_validation);
            if (aggregate.comment)
                options.comment(bsoncxx::v1::types::value{bsoncxx::v1::types::b_string{*aggregate.comment}});
            if (!aggregate.collation.Bytes().empty()) {
                auto view = ViewOf(aggregate.collation, "aggregation collation");
                if (!view)
                    return result<MongoOpOutcome>::err(std::move(view).error());
                options.collation(bsoncxx::v1::document::value{view.value()});
            }
            if (!aggregate.let.Bytes().empty()) {
                auto view = ViewOf(aggregate.let, "aggregation let");
                if (!view)
                    return result<MongoOpOutcome>::err(std::move(view).error());
                options.let(bsoncxx::v1::document::value{view.value()});
            }
            if (const auto* name = std::get_if<std::string>(&aggregate.hint))
                options.hint(mongocxx::v1::hint{*name});
            if (const auto* keys = std::get_if<mongo::Document>(&aggregate.hint)) {
                auto view = ViewOf(*keys, "aggregation hint");
                if (!view)
                    return result<MongoOpOutcome>::err(std::move(view).error());
                options.hint(mongocxx::v1::hint{bsoncxx::v1::document::value{view.value()}});
            }
            state.lease.emplace(m_pool->Acquire());
            auto coll = (**state.lease)[op.m_target.database].collection(op.m_target.collection);
            state.cursor = std::make_unique<mongocxx::v1::cursor>(coll.aggregate(pipeline, options));
        } else {
            bsoncxx::v1::document::view filter;
            if (!state.filter.Bytes().empty()) {
                auto view = ViewOf(state.filter, "filter");
                if (!view)
                    return result<MongoOpOutcome>::err(std::move(view).error());
                filter = view.value();
            }
            mongocxx::v1::find_options options;
            if (state.find_options.limit)
                options.limit(static_cast<std::int64_t>(state.find_options.limit));
            if (state.find_options.skip)
                options.skip(static_cast<std::int64_t>(state.find_options.skip));
            options.max_time(m_config.socket_timeout);
            options.batch_size(default_batch_size);
            if (!state.find_options.sort.Bytes().empty()) {
                auto view = ViewOf(state.find_options.sort, "sort");
                if (!view)
                    return result<MongoOpOutcome>::err(std::move(view).error());
                options.sort(bsoncxx::v1::document::value{view.value()});
            }
            if (!state.find_options.projection.Bytes().empty()) {
                auto view = ViewOf(state.find_options.projection, "projection");
                if (!view)
                    return result<MongoOpOutcome>::err(std::move(view).error());
                options.projection(bsoncxx::v1::document::value{view.value()});
            }
            state.lease.emplace(m_pool->Acquire());
            auto coll = (**state.lease)[op.m_target.database].collection(op.m_target.collection);
            state.cursor = std::make_unique<mongocxx::v1::cursor>(coll.find(filter, options));
        }
        state.position.emplace(state.cursor->begin());
        state.initial_replies = capture.Take();
        if (state.initial_replies.empty())
            return result<MongoOpOutcome>::err(MakeError(ErrorCode::InternalError, "mongo: missing cursor reply"));
    } else {
        MongoReplyCapture capture{MongoReplyCapture::Kind::Cursor};
        if (!state.exhausted) {
            auto& position = *state.position;
            const auto end = state.cursor->end();
            const auto batch_size = op.m_cursor_batch_size ? op.m_cursor_batch_size : default_batch_size;
            std::size_t bytes = 0;
            while (position != end && out.docs.size() < batch_size) {
                const auto doc = *position;

                /**
             * 超出批次预算的下一条留在 worker 上，由后续读取取得。
             */
                if (!out.docs.empty() && doc.length() > mongo::kMongoLimitsMaxFindResultBytes - bytes)
                    break;
                out.docs.push_back(DocOf(doc));
                bytes += doc.length();
                ++position;
            }
        }
        auto replies = capture.Take();
        if (!state.initial_replies.empty()) {
            state.initial_replies.insert(
                state.initial_replies.end(),
                std::make_move_iterator(replies.begin()),
                std::make_move_iterator(replies.end()));
            replies.swap(state.initial_replies);
        }
        SetRawReplies(out, std::move(replies));
    }
    if (state.position)
        state.exhausted = *state.position == state.cursor->end();
    op.m_cursor_exhausted = state.exhausted;
    return result<MongoOpOutcome>::ok(std::move(out));
}

result<MongoOpOutcome> MongoRuntime::RunDriverCall(
    MongoOp& op,
    WorkerCursors& cursors,
    WorkerSessions& sessions,
    WorkerStreams& streams) noexcept
{
    MongoOpOutcome out;
#ifdef BBT_INFRA_STRINGENT_DEBUG
    bbt::infra::debug::MongoThreadEvidence evidence;
    evidence.worker_thread = g_worker_runtime == this ? g_worker_thread : std::thread::id{};

    /**
     * 运行中 driver 调用记账（验收「峰值 ≤ worker_threads」）。
     */
    class RunningGuard {
    public:
        explicit RunningGuard(bbt::infra::debug::MongoRuntimeObservation& observation) :
            m_observation(observation)
        {
            m_observation.EnterDriverCall();
        }

        RunningGuard(const RunningGuard&) = delete;
        RunningGuard& operator=(const RunningGuard&) = delete;

        ~RunningGuard() { m_observation.ExitDriverCall(); }

    private:
        bbt::infra::debug::MongoRuntimeObservation& m_observation;
    };
#endif
    try {

        /**
         * 谓词/文档视图：InsertMany 用 docs 列表，Find 允许空 filter
         * （空 bytes 以空文档视图表达「匹配全部」），其余沿用既有校验。
         */
        bsoncxx::v1::document::view empty_doc_v{};
        bsoncxx::v1::document::view doc_v{};
        if (op.m_kind != MongoOp::Kind::InsertMany && op.m_kind != MongoOp::Kind::BulkWrite
            && op.m_kind != MongoOp::Kind::ListCollections && op.m_kind != MongoOp::Kind::ListIndexes && !op.m_cursor
            && !op.m_session && !op.m_stream) {
            const bool empty_ok = op.m_kind == MongoOp::Kind::CountDocuments;
            if (empty_ok && op.m_doc.Bytes().empty()) {
                doc_v = empty_doc_v;
            } else {
                auto dv = ViewOf(op.m_doc, op.m_kind == MongoOp::Kind::InsertOne ? "document" : "filter");
                if (!dv)
                    return result<MongoOpOutcome>::err(std::move(dv).error());
                doc_v = dv.value();
            }
        }
        bsoncxx::v1::document::view upd_v;
        if (op.m_kind == MongoOp::Kind::UpdateOne || op.m_kind == MongoOp::Kind::UpdateMany) {
            auto uv = ViewOf(op.m_update, "update");
            if (!uv)
                return result<MongoOpOutcome>::err(std::move(uv).error());
            upd_v = uv.value();
        }

        /**
         * InsertMany 的文档视图列表：接纳侧已挡空/越界，这里做最终良构校验。
         */
        std::vector<bsoncxx::v1::document::view> insert_docs;
        if (op.m_kind == MongoOp::Kind::InsertMany) {
            insert_docs.reserve(op.m_docs.size());
            for (const auto& d : op.m_docs) {
                auto dv = ViewOf(d, "document");
                if (!dv)
                    return result<MongoOpOutcome>::err(std::move(dv).error());
                insert_docs.push_back(dv.value());
            }
        }

#ifdef BBT_INFRA_STRINGENT_DEBUG
        RunningGuard guard{m_obs};
#endif

        /**
         * 同一 worker 上 acquire/use/release：满足 client 单线程亲和；
         * acquire 由 waitQueueTimeoutMS 保底，不会无限等待。目标集合
         * 由发起句柄携带——同 worker 可为不同集合服务，不新建线程。
         */
        const auto& target = op.m_target;
#ifdef BBT_INFRA_STRINGENT_DEBUG
        bool acquired = false;

        struct EvidenceGuard {
            MongoRuntime* runtime;
            bbt::infra::debug::MongoThreadEvidence& evidence;
            bool& acquired;

            ~EvidenceGuard()
            {
                if (!acquired)
                    return;
                evidence.release_thread = std::this_thread::get_id();
                runtime->m_obs.Record(std::move(evidence));
            }
        } evidence_guard{this, evidence, acquired};
#endif

        /**
         * acquire / use / release 的真实顺序与语义不受观测影响：
         * 观测包裹仅在宏内，Release 下不存在 evidence/guard 等对象。
         */
        if (op.m_cursor)
            return RunCursorCall(op, cursors);
        if (op.m_session)
            return RunSessionCall(op, *this, *m_pool, sessions, g_worker_index);
        if (op.m_stream)
            return RunStreamCall(op, *this, *m_pool, streams, g_worker_index);

        auto entry = m_pool->Acquire();
#ifdef BBT_INFRA_STRINGENT_DEBUG
        acquired = true;
        evidence.acquire_thread = std::this_thread::get_id();
        evidence.database = target.database;
        evidence.collection = target.collection;
#endif
        auto db = (*entry)[target.database];
#ifdef BBT_INFRA_STRINGENT_DEBUG
        evidence.use_thread = std::this_thread::get_id();
#endif
        if (op.m_kind == MongoOp::Kind::RunCommand) {
            out.raw_reply = DocOf(db.run_command(doc_v).view());
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        if (op.m_kind == MongoOp::Kind::ListCollections || op.m_kind == MongoOp::Kind::ListIndexes) {
            MongoReplyCapture capture{
                op.m_kind == MongoOp::Kind::ListCollections ? MongoReplyCapture::Kind::ListCollections
                                                            : MongoReplyCapture::Kind::ListIndexes};
            auto cursor = op.m_kind == MongoOp::Kind::ListCollections
                              ? db.list_collections()
                              : db.collection(target.collection).indexes().list();
            std::size_t bytes = 0;
            for (const auto& item : cursor) {
                if (item.length() > mongo::kMongoLimitsMaxFindResultBytes - bytes)
                    return result<MongoOpOutcome>::err(
                        MakeError(ErrorCode::RemoteError, "mongo: listing exceeds BSON budget"));
                bytes += item.length();
                out.docs.push_back(DocOf(item));
            }
            out.raw_replies = capture.Take();
            if (out.raw_replies.empty())
                return result<MongoOpOutcome>::err(MakeError(ErrorCode::InternalError, "mongo: missing listing reply"));
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        auto coll = db.collection(target.collection);
        switch (op.m_kind) {
        case MongoOp::Kind::BulkWrite: {
            MongoReplyCapture capture{MongoReplyCapture::Kind::BulkWrite};
            auto written = RunBulkWrite(coll, op);
            if (!written || !written.value().acknowledged)
                return written;
            SetRawReplies(written.value(), capture.Take());
            if (!written.value().raw_reply)
                return result<MongoOpOutcome>::err(
                    MakeError(ErrorCode::OutcomeUnknown, "mongo: missing bulk write reply"));
            return written;
        }
        case MongoOp::Kind::InsertOne: {
            const auto r = coll.insert_one(doc_v);
            if (!r)
                return result<MongoOpOutcome>::ok(std::move(out));
            out.acknowledged = true;
            out.inserted = 1;
            out.inserted_ids.emplace(0, BsonOf(r->inserted_id()));
            out.raw_reply = RawWriteReply(r->result());
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        case MongoOp::Kind::InsertMany: {

            /**
             * 有序批量插入：ordered=true（v1 默认），首个写错误即中止；
             * 此前已写入的文档保留在服务端——部分成功由 outcome.inserted
             * 表达（bulk_write_exception 的 write_errors() 给出失败下标）。
             */
            const auto r = coll.insert_many(insert_docs);
            if (!r)
                return result<MongoOpOutcome>::ok(std::move(out));
            out.acknowledged = true;
            out.inserted = static_cast<std::uint64_t>(r->inserted_count());
            for (const auto& entry : r->inserted_ids())
                out.inserted_ids.emplace(static_cast<std::size_t>(entry.first), BsonOf(entry.second));
            out.raw_reply = RawWriteReply(r->result());
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        case MongoOp::Kind::FindOne: {
            mongocxx::v1::find_options fo;
            fo.max_time(m_config.socket_timeout);
            auto r = coll.find_one(doc_v, fo);
            if (!r) {
                out.doc = std::nullopt;
                return result<MongoOpOutcome>::ok(std::move(out));
            }
            out.doc = DocOf(r->view());
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        case MongoOp::Kind::UpdateOne: {
            const auto r = coll.update_one(doc_v, upd_v);
            if (!r)
                return result<MongoOpOutcome>::ok(std::move(out));
            out.acknowledged = true;
            out.matched = static_cast<std::uint64_t>(r->matched_count());
            out.modified = static_cast<std::uint64_t>(r->modified_count());
            out.upserted = static_cast<std::uint64_t>(r->upserted_count());
            for (const auto& entry : r->result().upserted_ids())
                out.upserted_ids.emplace(static_cast<std::size_t>(entry.first), BsonOf(entry.second));
            out.raw_reply = RawWriteReply(r->result());
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        case MongoOp::Kind::UpdateMany: {
            const auto r = coll.update_many(doc_v, upd_v);
            if (!r)
                return result<MongoOpOutcome>::ok(std::move(out));
            out.acknowledged = true;
            out.matched = static_cast<std::uint64_t>(r->matched_count());
            out.modified = static_cast<std::uint64_t>(r->modified_count());
            out.upserted = static_cast<std::uint64_t>(r->upserted_count());
            for (const auto& entry : r->result().upserted_ids())
                out.upserted_ids.emplace(static_cast<std::size_t>(entry.first), BsonOf(entry.second));
            out.raw_reply = RawWriteReply(r->result());
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        case MongoOp::Kind::DeleteOne: {
            const auto r = coll.delete_one(doc_v);
            if (!r)
                return result<MongoOpOutcome>::ok(std::move(out));
            out.acknowledged = true;
            out.deleted = static_cast<std::uint64_t>(r->deleted_count());
            out.raw_reply = RawWriteReply(r->result());
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        case MongoOp::Kind::DeleteMany: {
            const auto r = coll.delete_many(doc_v);
            if (!r)
                return result<MongoOpOutcome>::ok(std::move(out));
            out.acknowledged = true;
            out.deleted = static_cast<std::uint64_t>(r->deleted_count());
            out.raw_reply = RawWriteReply(r->result());
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        case MongoOp::Kind::CountDocuments: {
            out.counted = static_cast<std::int64_t>(coll.count_documents(doc_v));
            return result<MongoOpOutcome>::ok(std::move(out));
        }
        case MongoOp::Kind::CursorCreate:
        case MongoOp::Kind::CursorNext:
        case MongoOp::Kind::RunCommand:
        case MongoOp::Kind::ListCollections:
        case MongoOp::Kind::ListIndexes:
        case MongoOp::Kind::SessionCreate:
        case MongoOp::Kind::SessionStartTransaction:
        case MongoOp::Kind::SessionRunCommand:
        case MongoOp::Kind::SessionCommit:
        case MongoOp::Kind::SessionAbort:
        case MongoOp::Kind::StreamCreate:
        case MongoOp::Kind::StreamNext:
            return result<MongoOpOutcome>::err(MakeError(ErrorCode::InternalError, "mongo: operation dispatch error"));
        }
    } catch (const mongocxx::v_noabi::operation_exception& e) {

        /**
         * CRUD 服务端失败实际抛 v_noabi::operation_exception，不是 v1::exception 子类。
         */
        Error error = ClassifyOperationError(e, "mongo: driver call failed");
        if (e.raw_server_error()) {
            const auto raw = e.raw_server_error()->view();
            const bsoncxx::v1::document::view view{raw.data(), raw.length()};
            auto payload = DocOf(view).ToRawErrorPayload();
            if (payload)
                error.raw_payload = std::move(payload).value();
            if (op.m_kind == MongoOp::Kind::BulkWrite)
                AddBulkErrorDetails(error, view, op);
            if (op.m_session)
                AddTransactionErrorDetails(error, view);
        }
        return result<MongoOpOutcome>::err(std::move(error));
    } catch (const mongocxx::v1::server_error& e) {
        auto error = ClassifyDriverError(e, "mongo: driver call failed");
        if (op.m_kind == MongoOp::Kind::BulkWrite)
            AddBulkErrorDetails(error, e.raw(), op);
        if (op.m_session)
            AddTransactionErrorDetails(error, e.raw());
        return result<MongoOpOutcome>::err(std::move(error));
    } catch (const mongocxx::v1::exception& e) {
        return result<MongoOpOutcome>::err(ClassifyDriverError(e, "mongo: driver call failed"));
    } catch (const mongocxx::v_noabi::exception& e) {
        return result<MongoOpOutcome>::err(ClassifyVNoabiError(e, "mongo: driver call failed"));
    } catch (const bsoncxx::v1::exception& e) {
        return result<MongoOpOutcome>::err(ClassifyBsonError(e, "mongo: bson error"));
    } catch (const std::exception& e) {
        return result<MongoOpOutcome>::err(
            MakeError(ErrorCode::InternalError, std::string("mongo: driver call failed: ") + e.what()));
    } catch (...) {
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::InternalError, "mongo: unknown driver exception"));
    }
    return result<MongoOpOutcome>::err(MakeError(ErrorCode::InternalError, "mongo: unreachable op kind"));
}

void MongoRuntime::Publish(const std::shared_ptr<MongoOp>& op, result<MongoOpOutcome> r)
{

    /* 用 shared_ptr 承载结果，避免 TryPost 失败回退时对已移入闭包的对象再次 std::move。 */
    auto payload = std::make_shared<result<MongoOpOutcome>>(std::move(r));
    bool posted = m_engine.TryPost([op, payload]() mutable { op->Finish(std::move(*payload)); });
    if (!posted) {

        /**
         * 执行域不可达（引擎未启动/已封/post 分配失败）：worker 线程直接
         * 落定——CoWaiter::Notify 允许任意线程调用。
         */
        op->Finish(std::move(*payload));
    }
}

/**
 * 关闭链路
 */
void MongoRuntime::BeginClose(Error reason) noexcept
{
    {
        std::lock_guard<std::mutex> lock(m_publish_mtx);
        if (!m_reason)
            m_reason = std::move(reason);
    }

    /**
     * 取关闭权与关闭态迁移在生命周期锁内：与 Start 的 pool 发布互斥。
     * 仅首个取得关闭权者执行封口/唤醒；其余合法并发/重复调用直接进入
     * 同一 finalizer 等待。
     */
    bool first = false;
    {
        std::lock_guard<std::mutex> lk(m_lifecycle_mtx);
        const auto state = m_state.load();
        first = state != kClosing && state != kClosed;
        if (first)
            m_state.store(kClosing);
    }
    if (first)
        Teardown();
}

void MongoRuntime::RequestFinalization() noexcept
{
    /**
     * 前置 finalizer 由 Start 成功时创建：这里只投递收口请求，绝不在调用线程
     * 临时建线程。没有 finalizer 上下文 ⇒ 从未成功启动（无 worker/在途
     * driver），本线程同步完成同一幂等收口也是有界的、无 join 的。
     */
    if (!SignalFinalizer())
        Finalize();
}

std::optional<Error> MongoRuntime::CloseReason() const noexcept
{
    std::lock_guard<std::mutex> lock(m_publish_mtx);
    return m_reason;
}

result<void> MongoRuntime::Close(std::optional<Error> reason)
{
    BeginClose(bbt::infra::detail::SettleCloseError(reason, "mongo runtime closed by owner"));
    RequestFinalization();
    return result<void>::ok();
}

result<void> MongoRuntime::Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason)
{
    if (auto valid =
            bbt::infra::detail::ValidateShutdownDeadline(deadline, "mongo: Shutdown requires a finite deadline");
        !valid) {
        return valid;
    }
    if (g_worker_runtime == this
        || bbt::infra::detail::CurrentCloseWaitDomain() == bbt::infra::detail::CloseWaitDomain::Invalid) {
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "mongo: Shutdown cannot wait in this context"));
    }
    const auto self = shared_from_this();
    (void)self->Close(std::move(reason));
    return self->WaitPhysicalClose(deadline);
}

result<void> MongoRuntime::WaitPhysicalClose(bbt::coroutine::Deadline deadline)
{
    const auto self = shared_from_this();

    /**
     * finalizer 上下文由 Start 前置准备：本函数只等它的事实，不再按需建线程，
     * 因此 native 域也不会在超期后回落「本线程 Finalize」——等待严格受 deadline
     * 约束，不无限超过期限，也不假回收。
     */
    if (!m_finalizer_started.load(std::memory_order_acquire)) {

        /**
         * 从未成功启动（无 worker/在途 driver）：封口时已同步完成幂等收口，
         * 这里只确认终态；未封口属调用方前置条件错误。
         */
        if (m_state.load() != kClosed)
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "mongo: finalizer not prepared"));
        return result<void>::ok();
    }
    return WaitCloseProgress(
        m_publish_mtx, m_publish_cv, m_publish_waiters, deadline, "mongo: physical stop deadline expired", [self] {
            return self->m_state.load() == kClosed;
        });
}

bool MongoRuntime::StartFinalizerThread() noexcept
{
    try {

        /**
         * 测试注入：等价线程资源耗尽。抛点在任何 worker 创建之前，故失败时
         * 没有可 join 的线程，Start 返回有界。
         */
        if (m_finalizer_spawn_fail_for_test.load(std::memory_order_relaxed))
            throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again));
        std::thread([this] { FinalizerLoop(); }).detach();

        /**
         * 生命周期锁保证：调用方返回前不会有人投递封口请求，故本标志在
         * 线程开始等待之后发布即可。
         */
        m_finalizer_started.store(true, std::memory_order_release);
        return true;
    } catch (...) {
        return false;
    }
}

bool MongoRuntime::SignalFinalizer() noexcept
{
    if (!m_finalizer_started.load(std::memory_order_acquire))
        return false;
    {
        std::lock_guard<std::mutex> lk(m_finalize_mtx);
        m_finalize_requested = true;
    }
    m_finalize_cv.notify_one();
    return true;
}

void MongoRuntime::FinalizerLoop() noexcept
{
    {
        std::unique_lock<std::mutex> lk(m_finalize_mtx);
        m_finalize_cv.wait(lk, [this] { return m_finalize_requested || m_dispose_requested; });
    }
    Finalize();

    /**
     * 测试接缝：只对「被观察的 owner」在交接前一刻停靠，让最后引用归零与交接阶段
     * 确定重叠；其它 owner 与生产路径都不停靠（两次原子读）。
     */
    {
        auto& gate = HandoffGate();
        if (gate.paused.load(std::memory_order_acquire) && gate.watched.load(std::memory_order_acquire) == this)
            ParkFinalizerHandoffForTest();
    }

    /**
     * 完成事实与 delete 责任在同一临界区交接：Dispose 先到则本线程 delete；
     * 本线程先到则 Dispose 看到 done 后自行 delete。两方都不会重复释放；
     * 交权之后本线程不再触碰任何成员（回收记账用的是静态观察点）。
     */
    bool delete_self = false;
    {
        std::lock_guard<std::mutex> lk(m_finalize_mtx);
        m_finalize_done = true;
        delete_self = m_dispose_requested;
    }
    if (delete_self) {
        const bool observe = BeginReclaimObservationForTest(this);
        delete this;
        EndReclaimObservationForTest(observe);
    }
}

void MongoRuntime::SetFinalizerHandoffPauseForTest(bool pause) noexcept
{
    auto& gate = HandoffGate();
    {
        std::lock_guard<std::mutex> lk(gate.mtx);
        gate.paused.store(pause, std::memory_order_release);
        if (!pause)
            gate.at_stage = false;
    }
    gate.cv.notify_all();
}

bool MongoRuntime::WaitFinalizerHandoffStageForTest(int budget_ms) noexcept
{
    auto& gate = HandoffGate();
    std::unique_lock<std::mutex> lk(gate.mtx);
    return gate.cv.wait_for(lk, std::chrono::milliseconds{budget_ms}, [&] { return gate.at_stage; });
}

void MongoRuntime::WatchFinalizerReclaimForTest(const MongoRuntime* owner) noexcept
{
    auto& gate = HandoffGate();
    gate.reclaim_count.store(0, std::memory_order_release);
    gate.reclaim_thread.store(std::thread::id{}, std::memory_order_release);
    gate.watched.store(owner, std::memory_order_release);
}

MongoRuntime::FinalizerReclaimForTest MongoRuntime::ObservedFinalizerReclaimForTest() noexcept
{
    auto& gate = HandoffGate();
    FinalizerReclaimForTest out;
    out.count = gate.reclaim_count.load(std::memory_order_acquire);
    out.thread = gate.reclaim_thread.load(std::memory_order_acquire);
    return out;
}

void MongoRuntime::WakePublishWaiters() noexcept
{
    std::vector<bbt::coroutine::sync::CoWaiter::SPtr> woken;
    {
        std::lock_guard<std::mutex> lock(m_publish_mtx);
        woken.swap(m_publish_waiters);
    }
    m_publish_cv.notify_all();
    for (auto& waiter : woken)
        waiter->Notify();
}

void MongoRuntime::JoinWorkers() noexcept
{
    std::lock_guard<std::mutex> jl(m_join_mtx);

    /**
     * 在 m_workers_mtx 下摘走线程组，避免与 Start 的 spawn 竞争同一向量；
     * m_join_mtx 使并发 Close 串行、后来者观察到同一 join 事实。
     */
    std::vector<std::thread> workers;
    {
        std::lock_guard<std::mutex> lk(m_workers_mtx);
        workers.swap(m_workers);
    }
    for (auto& t : workers) {
        if (!t.joinable())
            continue;

        /**
         * owner 线程非 worker；若异常地从 worker 自身调用则不能 join 自己。
         */
        if (t.get_id() == std::this_thread::get_id()) {
            t.detach();
            continue;
        }
        t.join();
    }
}

void MongoRuntime::Teardown() noexcept
{
    std::vector<std::shared_ptr<MongoOp>> snapshot;
    std::deque<std::shared_ptr<MongoOp>> queued;
    {
        std::lock_guard<std::mutex> lk(m_ops_mtx);
        if (m_io_dead)
            return;
        m_io_dead = true;
        snapshot.assign(m_ops.begin(), m_ops.end());
    }
    m_waiters.Seal();
    {
        std::lock_guard<std::mutex> lk(m_queue_mtx);
        m_queue_stopping = true;
        queued.swap(m_queue);
    }
    m_queue_cv.notify_all();
    m_engine.Seal();

    /**
     * 未派发 op：置 kDone 后以 Closed 落定（从未接触 driver）；
     * 派发中 op：先发布逻辑 Closed，物理收口由 worker 完成路径继续
     * ——op、client lease 与 payload 保活到 driver 调用返回。
     */
    for (auto& op : queued) {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        _EndOpCapture(*op, diagnostic_detail::RelationPhase::Retired);
#endif
        op->m_phase.store(MongoOp::Phase::kDone);
        op->Finish(result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo runtime closed")));
    }
    for (auto& op : snapshot)
        op->Finish(result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo runtime closed")));
    DrainNotify();
    WakePublishWaiters();
}

void MongoRuntime::DrainNotify() noexcept
{
    bool drained;
    {
        std::lock_guard<std::mutex> lk(m_ops_mtx);
        drained = m_io_dead && m_ops.empty() && m_live_workers.load() == 0;
    }
    if (drained)
        m_drain_cv.notify_all();
}

void MongoRuntime::Finalize() noexcept
{

    /**
     * 唯一配对 finalizer：call_once 使首个调用者执行，并发后来者阻塞等待
     * 同一事实——返回时 join、lease 归还、Closed 均已落定，不重复执行。
     */
    std::call_once(m_finalize_once, [this] { FinalizeOnce(); });
}

void MongoRuntime::FinalizeOnce() noexcept
{

    /**
     * 封口：保证在册/排队 op 被终态收口（幂等；Close 已封口则不重复动作，
     * Start 失败/析构路径也从这里补齐）。关闭态先于排空发布，避免新提交。
     */
    BeginClose(MakeError(ErrorCode::Closed, "mongo runtime closed by owner"));
    Teardown();

    /**
     * 真实物理落定：在途 driver 调用返回（自身超时上界）+ op 清空 +
     * worker 全退。条件满足只唤醒，不预先发布终态。
     */
    {
        std::unique_lock<std::mutex> lk(m_ops_mtx);
        m_drain_cv.wait(lk, [this] { return m_io_dead && m_ops.empty() && m_live_workers.load() == 0; });
    }

    /**
     * join：worker 线程真正退出后才返回；此后不再有触 this 的收尾。
     */
    JoinWorkers();

    /**
     * 归还本 owner 的 pool lease：只释放本 owner 的引用；进程级 instance
     * 强持于 ProcessState、同 URI 其他 owner 的 lease 引用不受影响。
     */
    {
        std::lock_guard<std::mutex> lk(m_lifecycle_mtx);
        m_pool.reset();
        m_state.store(kClosed);
    }

    /**
     * 终态发布：join 与 lease 归还之后才 Closed。
     */
    m_finalized.store(true, std::memory_order_release);

    /**
     * 自有 worker 已 join 且 lease 已归还，通知 Shutdown。
     */
    WakePublishWaiters();
}

// clang-format off
}
// clang-format on

namespace bbt::infra::mongo_detail {

MongoRuntime::MongoRuntime(mongo::MongoClientOptions config, bbt::coroutine::CoObjectInfo info) :
    m_config(std::move(config)),
    m_info(std::move(info))
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    ,
    m_diag_flag(0)
#endif
{
}

bbt::coroutine::CoObjectInfo MongoRuntime::GetObjectInfo() const
{
    return m_info;
}

bool MongoRuntime::RegisterOp(const std::shared_ptr<MongoOp>& op)
{
    std::lock_guard<std::mutex> lk(m_ops_mtx);
    if (m_io_dead)
        return false;
    m_ops.insert(op);
    return true;
}

void MongoRuntime::UnregisterOp(const std::shared_ptr<MongoOp>& op)
{
    bool drained = false;
    {
        std::lock_guard<std::mutex> lk(m_ops_mtx);
        m_ops.erase(op);
        drained = m_io_dead && m_ops.empty() && m_live_workers.load() == 0;
    }

    /**
     * 只唤醒排空等待者；终态发布归唯一 finalizer（join 之后），
     * 不在此处提前 MarkClosed。
     */
    if (drained)
        m_drain_cv.notify_all();
}

std::size_t MongoRuntime::QueuedOpsForTest() const noexcept
{
    std::lock_guard<std::mutex> lk(m_queue_mtx);
    return m_queue.size();
}

mongo::MongoStats MongoRuntime::Stats() const noexcept
{
    mongo::MongoStats stats;
    const auto state = m_state.load();
    stats.running = state == kRunning;
    stats.closed = state == kClosed;
    stats.configured_workers = m_config.worker_threads;
    stats.queue_capacity = m_config.max_queue;
    {
        std::lock_guard lock(m_queue_mtx);
        stats.queued_ops = m_queue.size();
    }
    {
        std::lock_guard lock(m_ops_mtx);

        /**
         * 复用 worker 和完成仲裁的真实状态，不在各收尾路径维护镜像计数。
         */
        for (const auto& op : m_ops) {
            const auto phase = op->m_phase.load();
            const bool finishing = op->IsFinishing();
            if (finishing && phase != MongoOp::Phase::kDone)
                ++stats.pending_reclaim_ops;
            else if (!finishing && phase == MongoOp::Phase::kRunning)
                ++stats.inflight_ops;
        }
    }
    stats.live_workers = static_cast<std::size_t>(m_live_workers.load());
    stats.busy_workers = m_busy_workers.load(std::memory_order_relaxed);
    stats.submitted_total = m_submitted_total.load(std::memory_order_relaxed);
    stats.completed_total = m_completed_total.load(std::memory_order_relaxed);
    stats.failed_total = m_failed_total.load(std::memory_order_relaxed);
    stats.timed_out_total = m_timed_out_total.load(std::memory_order_relaxed);
    stats.cancelled_total = m_cancelled_total.load(std::memory_order_relaxed);
    stats.rejected_overloaded_total = m_rejected_overloaded_total.load(std::memory_order_relaxed);
    stats.rejected_closed_total = m_rejected_closed_total.load(std::memory_order_relaxed);
    stats.late_driver_reclaimed_total = m_late_driver_reclaimed_total.load(std::memory_order_relaxed);
    return stats;
}

std::size_t MongoRuntime::DriverCallsInFlightForTest() const noexcept
{
    std::lock_guard<std::mutex> lk(m_ops_mtx);
    std::size_t n = 0;
    for (const auto& op : m_ops)
        if (op->m_phase.load() == MongoOp::Phase::kRunning)
            ++n;
    return n;
}

bool MongoRuntime::IoDeadForTest() const noexcept
{
    std::lock_guard<std::mutex> lk(m_ops_mtx);
    return m_io_dead;
}

// clang-format off
}
// clang-format on

namespace bbt::infra::mongo_detail {
#ifdef BBT_INFRA_STRINGENT_DEBUG
std::optional<bbt::infra::debug::MongoThreadEvidence> MongoRuntime::LastDriverThreadEvidenceForTest() const
{
    return m_obs.LastEvidence();
}
#endif
// clang-format off
}
// clang-format on
