/**
 * 单条 link 的收发泵、写终态和退役。
 */
#include <bbt/infra/rpc/detail/SessionState.hpp>
#include <bbt/infra/rpc/detail/Session.hpp>
#include <bbt/infra/rpc/detail/SessionCodecInternal.hpp>

#include <algorithm>
#include <cassert>
#include <functional>
#include <utility>
#include <vector>
#include <bbt/coroutine/syntax/SyntaxMacro.hpp>

namespace bbt::infra::rpc {

using namespace std::chrono_literals;
using bbt::co::WaitStatus;
using bbt::co::sync::CoWaiter;

namespace {

std::size_t LaneCap(const ClientOptions& options, TrafficClass traffic)
{
    switch (traffic) {
    case TrafficClass::System:
        return options.SystemQueueBytes();
    case TrafficClass::Service:
        return options.ServiceQueueBytes();
    case TrafficClass::Actor:
        return options.ActorQueueBytes();
    }
    return options.ServiceQueueBytes();
}

// clang-format off
}
// clang-format on

/**
 * Only the task's exit (or failed registration) returns its responsibility.
 */
bool SessionCore::Submit(std::size_t stack, std::function<void()> fn)
{
    auto session = shared_from_this();
    responsibilities.fetch_add(1);
    bool registered = false;
    try {
        // NOLINTNEXTLINE(coroutine-sugar) -- session tasks use the caller-selected stack size
        g_scheduler->RegistCoroutineTask(
            stack,
            [session, fn = std::move(fn)]() mutable {
                try {
                    fn();
                } catch (...) {
                    session->Kill({});
                }
                session->ExitDone();
            },
            registered);
    } catch (...) {
        ExitDone();
        throw;
    }
    if (!registered) {
        ExitDone();
    }
    return registered;
}

result<void> SessionCore::Enqueue(OutItem item)
{
    const auto lane = LaneIndex(item.lane);
    {
        std::lock_guard<std::mutex> lock(out_mu);
        if (out_sealed || dead.load()) {
            return ErrV(ErrorCode::Closed, "session sealed");
        }
        auto& stats = out_lanes[lane];
        const auto cap = LaneCap(owner->options, item.lane);
        const auto bytes = item.bytes.size();
        if (stats.bytes_queued + bytes > cap) {
            ++stats.dropped;

            /**
             * 满队列隔离：只拒本 lane 本条，不阻其他 lane。
             */
            return ErrV(ErrorCode::Overloaded, "lane queue full");
        }
        out_q[lane].push_back(std::move(item));
        ++stats.queued;
        stats.bytes_queued += bytes;
        writes_outstanding.fetch_add(1);
    }
    if (out_signal) {
        out_signal->Notify();
    }
    return result<void>::ok();
}

SessionCore::OutItem SessionCore::TakeQueuedLocked(std::size_t lane)
{
    auto item = std::move(out_q[lane].front());
    out_q[lane].pop_front();
    auto& stats = out_lanes[lane];
    --stats.queued;
    stats.bytes_queued -= item.bytes.size();
    return item;
}

void SessionCore::OutItem::Settle::Publish(result<void> outcome)
{
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_outcome) {
            return;
        }
        m_outcome.emplace(std::move(outcome));
    }
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    m_reply_diag.Finish();
#endif
    m_ready.Notify();
}

result<void> SessionCore::OutItem::Settle::Wait(bbt::co::Deadline deadline)
{
    const auto status = m_ready.Wait({deadline});
    switch (status) {
    case WaitStatus::Completed: {
        std::lock_guard<std::mutex> lock(m_mutex);
        assert(m_outcome.has_value());
        return *m_outcome;
    }
    case WaitStatus::Cancelled:
        return ErrV(ErrorCode::Cancelled, "reply write wait cancelled");
    case WaitStatus::TimedOut:
        return ErrV(ErrorCode::TimedOut, "reply write not settled in budget");
    default:
        return result<void>::err(WaitFailure(status, "reply write wait failed"));
    }
}

/**
 * 队列或 writer 中的写责任在真实终态归还一次。等待方超时不会代为出账。
 */
void SessionCore::NoteWriteSettled(OutItem& item, result<void> outcome)
{
    if (item.settle) {
        item.settle->Publish(std::move(outcome));
    }
    const auto previous = writes_outstanding.fetch_sub(1);
    assert(previous > 0);
    if (previous == 1) {
        if (auto server = this->server.lock()) {
            std::lock_guard<std::mutex> lock(server->mu);
            server->close_signal->Notify();
        }
    }
}

void SessionCore::SettleItemPending(const OutItem& item, const std::optional<Error>& failure)
{
    if (!item.pending) {
        return;
    }
    std::shared_ptr<CoWaiter> waiter;
    {
        std::lock_guard<std::mutex> lock(pending_mu);
        if (!failure) {
            item.pending->phase = PendingWrite::Phase::Committed;
        }
        const auto settle = [&](auto& table) {
            const auto it = table.find(item.key);
            if (it == table.end() || it->second != item.pending) {
                return false;
            }
            auto& pending = *it->second;
            const bool committed = !failure || failure->request_phase == RequestPhase::RequestCommitted;
            if (!(committed && pending.reply_ready)) {
                if (failure) {
                    pending.outcome = decltype(pending.outcome)::err(*failure);
                } else if (dead.load()) {
                    pending.outcome = decltype(pending.outcome)::err(ErrPhase(
                        ErrorCode::OutcomeUnknown, "session lost after commit", RequestPhase::RequestCommitted));
                } else {
                    return true;
                }
            }
            pending.done = true;
            waiter = pending.waiter;
            table.erase(it);
            return true;
        };
        if (!settle(calls)) {
            settle(sends);
        }
    }
    item.pending->write_settled.Notify();
    if (waiter) {
        waiter->Notify();
    }
}

bool SessionCore::Dequeue(OutItem& out)
{
    std::lock_guard<std::mutex> lock(out_mu);

    /**
     * 调度顺序：System 保留容量优先；Service/Actor 按权重轮询。
     */
    auto pop = [&](std::size_t lane) -> bool {
        if (out_q[lane].empty()) {
            return false;
        }
        out = TakeQueuedLocked(lane);
        ++out_lanes[lane].dequeued;
        return true;
    };
    if (pop(0)) {
        return true;
    }
    const std::uint32_t weights[kLaneCount - 1] = {owner->options.ServiceWeight(), owner->options.ActorWeight()};

    /**
     * 权重轮询：rr_credit[lane]=剩余可出队次数，两侧都耗尽时按
     * 权重整体重载。Service 连续取满自身份额后 credit=0，下一条落到还有
     * credit 的 Actor——Service 恒有流量也不会饿死 Actor。某 lane 队列空
     * 时 credit 保留但不消费；本条两侧都无有效 pop 走兜底任取。
     */
    if (rr_credit[1] == 0 && rr_credit[2] == 0) {
        rr_credit[1] = weights[0];
        rr_credit[2] = weights[1];
    }
    for (unsigned attempt = 0; attempt != 2; ++attempt) {
        const std::size_t lane = 1 + attempt;
        if (rr_credit[lane] != 0 && pop(lane)) {
            --rr_credit[lane];
            return true;
        }
    }

    /**
     * 两 lane 都无有效出队（空队列或 credit 耗尽且空）：兜底任取一条，
     * 不重置 credit——credit 描述的是份额，不是队列是否有货。
     */
    return pop(1) || pop(2);
}

void SessionCore::WriterLoop()
{
    for (;;) {
        OutItem item;
        if (!Dequeue(item)) {
            if (dead.load()) {
                return;
            }
            const auto status = out_signal->WaitWithCallback({}, [this] {
                bool ready;
                {
                    std::lock_guard<std::mutex> lock(out_mu);
                    ready = dead.load() || std::any_of(std::begin(out_q), std::end(out_q), [](const auto& queue) {
                                return !queue.empty();
                            });
                }
                if (ready) {
                    out_signal->Notify();
                }
                return true;
            });
            if (dead.load()) {
                return;
            }
            if (status != WaitStatus::Completed) {

                /**
                 * 唯一 writer 无法继续等候，沿 link 终态路径归还队列和 pending。
                 */
                Kill({});
                return;
            }
            continue;
        }
        auto deadline = item.deadline == RpcClock::time_point::max() ? RpcClock::now() + 30s : item.deadline;

        /*
         * Kill 不能代为结算已出队项的写责任。检查点、socket 写入或结果映射失败，
         * 都须由 writer 发布写终态并归还 writes_outstanding。
         */
        std::optional<Error> failure;
        bool write_attempted = false;
        const auto wire_bytes = item.bytes.size();
        try {

            /**
             * 固定动作检查点：未注册直接通过；Pause 在库内等待，不执行
             * 任何用户代码。失败（期限/取消/封口/注入）都是提交前确定失败。
             */
            const auto gate = detail::RunHookCheckpoint(
                *owner->hooks,
                HookPoint::BeforeWrite,
                HookGate{owner.get(), nullptr, this, connection.get(), deadline});
            if (item.pending) {
                bool withdrawn;
                {
                    std::lock_guard<std::mutex> lock(pending_mu);
                    withdrawn = item.pending->phase == PendingWrite::Phase::Withdrawn || item.pending->done;
                    if (!withdrawn && gate) {
                        item.pending->phase = PendingWrite::Phase::Writing;
                    }
                }
                if (withdrawn) {
                    NoteFrameDropped(item.lane);
                    NoteWriteSettled(item, ErrV(ErrorCode::Cancelled, "request withdrawn before write"));
                    continue;
                }
            }
            if (!gate) {
                failure = gate.error();
            } else {
                write_attempted = true;
                const auto settled =
                    detail::WriteFrameBytes(*connection, std::move(item.bytes), deadline, "frame write failed");
                if (!settled) {
                    failure = settled.error();
                }
            }
        } catch (...) {

            /**
             * 写路径异常没有可靠字节数，不冒充已提交或确定未提交。
             */
            failure = write_attempted ? Err(ErrorCode::OutcomeUnknown, "write path threw without a byte count")
                                      : Err(ErrorCode::InternalError, "write path threw before commit");
        }

        /**
         * 完整写出后才能发布回复或已提交失联；writer 始终交还已出队项的写责任。
         */
        if (!failure) {
            NoteFrameTransferred(item.lane, wire_bytes);
        }
        SettleItemPending(item, failure);
        NoteWriteSettled(item, failure ? result<void>::err(*failure) : result<void>::ok());
        if (failure) {
            Kill(std::make_error_code(std::errc::io_error));
            return;
        }
    }
}

void SessionCore::FailPendingOnLinkLoss()
{
    std::vector<std::shared_ptr<CoWaiter>> wake;
    std::vector<std::shared_ptr<PendingWrite>> settled_writes;
    {
        std::lock_guard<std::mutex> lock(pending_mu);
        const auto fail_all = [&wake, &settled_writes](auto& table) {
            for (auto it = table.begin(); it != table.end();) {
                auto& pending = it->second;
                Error error;
                if (pending->phase == PendingWrite::Phase::Committed) {
                    error = ErrPhase(
                        ErrorCode::OutcomeUnknown, "session lost after commit", RequestPhase::RequestCommitted);
                } else if (pending->phase == PendingWrite::Phase::Writing) {
                    if (pending->reply_ready) {

                        /**
                         * 可信回复已暂存；保留登记交由 writer 按真实写出字节数完成最终仲裁。
                         */
                        ++it;
                        continue;
                    }

                    /**
                     * 写协程仍在 socket 写调用内：不能阻塞 Close，也无法证明整帧已提交或未提交。
                     */
                    error = Err(ErrorCode::OutcomeUnknown, "session lost while writing");
                    settled_writes.push_back(pending);
                } else {
                    error = Err(ErrorCode::Closed, "session closed before commit");
                }
                pending->outcome = decltype(pending->outcome)::err(std::move(error));
                pending->done = true;
                wake.push_back(pending->waiter);
                it = table.erase(it);
            }
        };
        fail_all(calls);
        fail_all(sends);
    }
    for (const auto& pending : settled_writes) {
        pending->write_settled.Notify();
    }
    for (auto& waiter : wake) {
        waiter->Notify();
    }
}

void SessionCore::Kill(std::error_code reason)
{
    if (dead.exchange(true)) {
        return;
    }
    std::vector<OutItem> dropped_items;
    {
        std::lock_guard<std::mutex> lock(out_mu);
        out_sealed = true;
        for (std::size_t lane = 0; lane != kLaneCount; ++lane) {
            while (!out_q[lane].empty()) {
                dropped_items.push_back(TakeQueuedLocked(lane));
                ++out_lanes[lane].dropped;
            }
        }
    }
    for (auto& item : dropped_items) {

        /**
         * 队列项被 Kill 丢弃：锁外发布 Closed 终态并结算写责任，避免持 out_mu 嵌套取 server->mu。
         */
        NoteWriteSettled(item, result<void>::err(Err(ErrorCode::Closed, "session killed before reply write")));
    }

    /**
     * 先于底层 connection->Close 结算在途 pending：已提交 → OutcomeUnknown+RequestCommitted，
     * 无暂存回复的写中 → OutcomeUnknown（不带 RequestCommitted，也不阻塞等待 event loop），
     * 已有暂存回复的写中保留给 writer 按真实写出字节数仲裁，未认领 → Closed。
     */
    FailPendingOnLinkLoss();

    if (out_signal) {
        out_signal->Notify();
    }
    if (connection) {
        (void)connection->Close(reason == std::error_code{} ? std::make_error_code(std::errc::io_error) : reason);
    }

    /**
     * reader 观察到底层关闭也会走 Kill；先发布 dead 和连接封口，再唤醒写前 Pause。
     */
    detail::SessionHookAccess::NotifyClosing(*owner->hooks, nullptr, this);

    if (auto server = this->server.lock()) {
        std::lock_guard<std::mutex> lock(server->mu);
        server->close_signal->Notify();
    }

    /**
     * 只结算本 link 的关闭请求；reader/writer 仍各自结算退出责任。
     */
    ExitDone();
}

bool SessionCore::ExitDone()
{
    {

        /**
         * Keep owner snapshots and reaping on one side of the lane counter transfer.
         */
        std::lock_guard<std::mutex> owner_lock(owner->mu);
        if (responsibilities.fetch_sub(1) != 1) {
            return false;
        }
        std::lock_guard<std::mutex> out_lock(out_mu);
        for (std::size_t i = 0; i != kLaneCount; ++i) {
            auto& retired = owner->retired_lanes[i];
            const auto& lane = out_lanes[i];
            retired.dequeued += lane.dequeued;
            retired.finished += lane.finished;
            retired.dropped += lane.dropped;
            retired.bytes_transferred += lane.bytes_transferred;
        }
    }
    owner->close_signal->Notify();
    if (auto server = this->server.lock()) {
        server->close_signal->Notify();
    }
    return true;
}

void SessionCore::TakeHandshakeReadAhead(detail::HandshakeReadAhead&& read_ahead)
{
    decoder = std::move(read_ahead.decoder);
    handshake_tail = std::move(read_ahead.tail);
}

void SessionCore::NoteOperationStarted(TrafficClass traffic)
{
    std::lock_guard<std::mutex> lock(out_mu);
    ++out_lanes[LaneIndex(traffic)].inflight;
}

void SessionCore::NoteEnqueueFailed(TrafficClass traffic)
{
    std::lock_guard<std::mutex> lock(out_mu);
    --out_lanes[LaneIndex(traffic)].inflight;
}

void SessionCore::NoteOperationFinished(TrafficClass traffic)
{

    /**
     * The caller can settle after both pumps have returned their link responsibilities.
     */
    std::lock_guard<std::mutex> owner_lock(owner->mu);
    std::lock_guard<std::mutex> out_lock(out_mu);
    const auto i = LaneIndex(traffic);
    --out_lanes[i].inflight;
    auto& lane = responsibilities.load() == 0 ? owner->retired_lanes[i] : out_lanes[i];
    ++lane.finished;
}

void SessionCore::AccumulateOutboundStats(ClientStats& stats) const
{
    std::lock_guard<std::mutex> lock(out_mu);
    for (std::size_t i = 0; i != kLaneCount; ++i) {
        auto& dst = i == 0 ? stats.system : i == 1 ? stats.service : stats.actor;
        const auto& src = out_lanes[i];
        dst.queued += src.queued;
        dst.dequeued += src.dequeued;
        dst.inflight += src.inflight;
        dst.finished += src.finished;
        dst.dropped += src.dropped;
        dst.bytes_queued += src.bytes_queued;
        dst.bytes_transferred += src.bytes_transferred;
    }
}

void SessionCore::NoteFrameDropped(TrafficClass traffic)
{
    std::lock_guard<std::mutex> lock(out_mu);
    ++out_lanes[LaneIndex(traffic)].dropped;
}

void SessionCore::NoteFrameTransferred(TrafficClass traffic, std::size_t bytes)
{
    const auto lane = LaneIndex(traffic);
    {
        std::lock_guard<std::mutex> lock(out_mu);
        out_lanes[lane].bytes_transferred += bytes;
    }
    if (auto state = server.lock()) {
        state->bytes_transferred[lane].fetch_add(bytes, std::memory_order_relaxed);
    }
}

WaitStatus SessionCore::WaitPending(const PendingWrite& pending, bbt::co::Deadline deadline)
{

    /**
     * 登记后复查持久终态，补发早于 waiter 登记的通知。
     */
    return pending.waiter->WaitWithCallback({deadline}, [&] {
        std::lock_guard<std::mutex> lock(pending_mu);
        if (pending.done) {
            pending.waiter->Notify();
        }
        return true;
    });
}

void SessionCore::ReaderLoop()
{
    const auto drain = [&] {
        while (!dead.load()) {
            const auto pending_bytes = decoder.PendingBytes();
            auto next = decoder.Next();
            if (!next) {
                RejectProtocol("inbound frame decode rejected");
                return false;
            }
            if (!next.value().has_value()) {
                return true;
            }
            DispatchInbound(*next.value(), pending_bytes - decoder.PendingBytes());
        }
        return false;
    };
    const auto pending_limit = detail::FramePendingLimit(owner->options.MaxFrameBytes(), false);

    /* drain 后至多留一帧的未完成前缀，剩余容量始终能继续推进。 */
    constexpr std::size_t kReadChunkBytes = 32 * 1024;
    const auto consume = [&](const std::uint8_t* data, std::size_t size) {
        while (size != 0) {
            const auto take = std::min({size, kReadChunkBytes, pending_limit - decoder.PendingBytes()});
            if (!decoder.Feed(data, take)) {
                RejectProtocol("inbound frame feed rejected");
                return false;
            }
            data += take;
            size -= take;
            if (!drain()) {
                return false;
            }
        }
        return true;
    };

    /**
     * 握手同批余字节先于后续 CoRead；保留单 reader 的流序。
     */
    {
        const auto tail = std::exchange(handshake_tail, {});
        if (!drain() || !consume(tail.data(), tail.size())) {
            return;
        }
    }
    while (!dead.load()) {
        auto [read_data, read_error] = connection->CoRead({RpcClock::time_point::max()});
        if (!read_error) {
            for (const auto& seg : read_data.Segments()) {
                if (!consume(reinterpret_cast<const std::uint8_t*>(seg.data), seg.size)) {
                    return;
                }
            }
            continue;
        }
        if (read_error == bbt::infra::net::make_error_code(bbt::infra::net::NetErrc::Eof)) {
            Kill(std::make_error_code(std::errc::connection_reset));
        } else {
            Kill(read_error);
        }
        return;
    }
}

// clang-format off
}
// clang-format on
