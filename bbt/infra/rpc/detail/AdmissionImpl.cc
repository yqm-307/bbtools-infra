/**
 * RPC admission 公共类型的不透明实现：AdmissionQueue 单 FIFO worker、
 * ReplyCompletion 写终态、AdmissionLease 单次释放与 AdmissionAccess 构造
 * 接缝。impl 类型见 detail/RpcSessionState.hpp；会话内使用点（reader 的
 * AdmitInbound/拒绝路径）在 detail/RpcInbound.cc。
 */
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/rpc/Admission.hpp>
#include <bbt/infra/rpc/detail/RpcSessionState.hpp>
#include <bbt/infra/rpc/detail/Session.hpp>

#include <algorithm>
#include <chrono>
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
#include <cstring>
#include <string_view>
#endif
#include <memory>
#include <mutex>
#include <utility>

namespace bbt::infra::rpc {

using namespace std::chrono_literals;
using bbt::coroutine::WaitStatus;

namespace {

constexpr auto kReplyWriteBudget = 30s;
constexpr std::size_t kAdmissionWorkerStackBytes = 128 * 1024;

#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS

/**
 * @brief 只从已注册路由名生成标签；未匹配时使用固定回退，避免回显请求内容。
 */
std::string_view SelectInboundTag(
    const std::shared_ptr<ServerState>& server,
    const Request& request,
    char (&tag)[48]) noexcept
{
    constexpr std::string_view kFallback = "rpc-inbound";
    if (!server || request.Reply() != ReplyMode::Required) {
        std::memcpy(tag, kFallback.data(), kFallback.size());
        return std::string_view(tag, kFallback.size());
    }
    const auto& service = request.Service();
    const auto& method = request.Method();
    std::lock_guard<std::mutex> lock(server->mu);
    for (const auto& entry : server->routes) {
        const auto& name = entry.first;
        if (name.size() != service.size() + 1 + method.size()) {
            continue;
        }
        if (name.compare(0, service.size(), service) != 0 || name[service.size()] != '/'
            || name.compare(service.size() + 1, method.size(), method) != 0) {
            continue;
        }
        const auto size = std::min(name.size(), sizeof(tag) - 1);
        std::memcpy(tag, name.data(), size);
        return std::string_view(tag, size);
    }
    std::memcpy(tag, kFallback.data(), kFallback.size());
    return std::string_view(tag, kFallback.size());
}
#endif

/**
 * 回复写终态前保持 server 的排空责任：admission lease 可能在回复入队后立即
 * 归还，Graceful 不能据此提前 Seal。作用域覆盖 Complete/Fail 的全部退出路径。
 */
class OpenReplyGuard {
public:
    explicit OpenReplyGuard(const std::weak_ptr<ServerState>& server) :
        server(server)
    {
    }

    ~OpenReplyGuard()
    {
        if (auto state = server.lock()) {
            std::lock_guard<std::mutex> lock(state->mu);
            state->NoteReplySettledLocked();
            if (state->close_signal) {
                state->close_signal->Notify();
            }
        }
    }

private:
    std::weak_ptr<ServerState> server;
};

// clang-format off
}
// clang-format on

#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
detail::ReplyDiagSettlement::ReplyDiagSettlement(const ReplyCompletionImpl& reply) noexcept :
    m_diag(reply.diag)
{
    if (m_diag) {
        m_diag->MarkReplying(bbt::coroutine::GetLocalCoroutineId());
    }
}

void detail::ReplyDiagSettlement::Finish() noexcept
{
    if (const auto diag = std::move(m_diag)) {
        diag->FinishResponsibility();
    }
}
#endif

bbt_co_async void detail::AdmissionQueueImpl::Work(std::shared_ptr<AdmissionQueueImpl> impl)
{
    for (;;) {
        AdmissionItem item;
        bool have = false;
        {
            std::lock_guard<std::mutex> lock(impl->mu);
            if (!impl->queue.empty()) {
                item = std::move(impl->queue.front());
                impl->queue.pop_front();
                const auto lane = LaneIndex(item.request.Traffic());
                impl->bytes -= detail::AdmissionQueueImpl::ItemBytes(item);
                --impl->queued_items[lane];
                impl->queued_bytes[lane] -= detail::AdmissionQueueImpl::ItemBytes(item);
                have = true;
            }
        }
        if (!have) {
            {
                std::lock_guard<std::mutex> lock(impl->mu);
                if (impl->closed && impl->queue.empty()) {
                    if (auto server = impl->server.lock()) {
                        if (server->close_signal) {
                            server->close_signal->Notify();
                        }
                    }
                    return;
                }
            }
            const auto status = impl->signal->WaitWithCallback({}, [impl] {
                bool ready;
                {
                    std::lock_guard<std::mutex> lock(impl->mu);
                    ready = impl->closed || !impl->queue.empty();
                }
                if (ready) {
                    impl->signal->Notify();
                }
                return true;
            });
            if (status != WaitStatus::Completed) {

                /**
                 * 无法继续等待时拒新，但已进 FIFO 的项仍由本 worker 归还。
                 */
                std::lock_guard<std::mutex> lock(impl->mu);
                impl->closed = true;
            }
            continue;
        }
        const auto lane = LaneIndex(item.request.Traffic());
        const auto is_call = item.request.Reply() == ReplyMode::Required;
        auto reply = item.reply;
        auto lease = item.lease;
        result<void> handled = result<void>::ok();
        try {
            handled = impl->handler(std::move(item));
        } catch (...) {
            handled = ErrV(ErrorCode::InternalError, "admission handler threw");
        }
        auto server = impl->server.lock();
        if (server) {
            std::lock_guard<std::mutex> lock(server->mu);
            ++server->callbacks;
        }
        if (handled) {
            if (reply && reply->ForSendAcceptance()) {

                /**
                 * Send + RequireRemoteAcceptance：mailbox 接纳成功由 infra
                 * 写一次 SendAccepted 终态；Complete({}) 产成功确认。
                 */
                (void)(bbt_co_await reply->Complete(Response{}));
            }
            if (!is_call && lease) {

                /**
                 * Send：mailbox 接纳即结束 infra 投递责任（ADR §4.2）。
                 */
                lease->Release();
            }

            /**
             * Call：reply/lease 归 framework，worker 不发布、不减 inflight。
             */
            continue;
        }

        /**
         * 未接纳：infra 发布一次终态（Call → Response error；带确认 Send →
         * SendAccepted error），item 未转移（handler 契约：失败即未转移）。
         */
        if (reply && !reply->IsTerminal()) {
            auto error = handled.error();
            if (reply->ForSendAcceptance() || is_call) {
                (void)(bbt_co_await reply->Fail(std::move(error)));
            }
        }

        /**
         * lease 单次结算——Release 内部已完成 inflight-1 与 finished+1，
         * 这里不再重复 NoteInflight（下溢 UINT64_MAX 会让 Drain 假超时）。
         */
        if (lease) {
            lease->Release();
        }
        if (server) {
            std::lock_guard<std::mutex> lock(server->mu);
            ++server->dropped[lane];
        }
    }
}

/**
 * --- AdmissionQueue 公共方法 -------------------------------------------------
 */
result<std::shared_ptr<AdmissionQueue>> AdmissionQueue::Create(
    std::size_t max_items,
    std::size_t max_bytes,
    AdmissionHandler handler)
{
    using R = result<std::shared_ptr<AdmissionQueue>>;
    if (max_items == 0 || max_bytes == 0 || !handler) {
        return R::err(Err(ErrorCode::InvalidArgument, "admission queue requires bounds and handler"));
    }
    if (!g_scheduler || !g_scheduler->IsInitialized()) {
        return R::err(Err(ErrorCode::RuntimeUnavailable, "coroutine scheduler not running"));
    }
    auto impl = std::make_shared<detail::AdmissionQueueImpl>();
    impl->max_items = max_items;
    impl->max_bytes = max_bytes;
    impl->handler = std::move(handler);
    bool registered = false;
    // NOLINTNEXTLINE(coroutine-sugar) -- admission worker needs the explicit 128 KiB stack
    g_scheduler->RegistCoroutineTask(
        kAdmissionWorkerStackBytes, [impl] { bbt_co_await detail::AdmissionQueueImpl::Work(impl); }, registered);
    if (!registered) {
        return R::err(Err(ErrorCode::RuntimeUnavailable, "admission worker registration failed"));
    }
    return R::ok(detail::AdmissionAccess::MakeQueue(std::move(impl)));
}

/**
 * --- detail::AdmissionAccess：不透明实现的唯一构造/收口入口 -------------------
 */
std::shared_ptr<AdmissionQueue> detail::AdmissionAccess::MakeQueue(std::shared_ptr<detail::AdmissionQueueImpl> impl)
{
    return std::shared_ptr<AdmissionQueue>(new AdmissionQueue(std::move(impl)));
}

std::shared_ptr<ReplyCompletion> detail::AdmissionAccess::MakeReply(std::shared_ptr<detail::ReplyCompletionImpl> impl)
{
    return std::shared_ptr<ReplyCompletion>(new ReplyCompletion(std::move(impl)));
}

std::shared_ptr<AdmissionLease> detail::AdmissionAccess::MakeLease(std::shared_ptr<detail::AdmissionLeaseImpl> impl)
{
    return std::shared_ptr<AdmissionLease>(new AdmissionLease(std::move(impl)));
}

std::shared_ptr<detail::ReplyCompletionImpl> detail::AdmissionAccess::ClaimTerminal(ReplyCompletion& reply) noexcept
{
    return reply.MarkTerminalForReject();
}

void detail::AdmissionAccess::AttachQueue(
    const std::shared_ptr<AdmissionQueue>& queue,
    const std::shared_ptr<ServerState>& server)
{
    if (!queue || !queue->m_impl) {
        return;
    }
    queue->m_impl->server = server;
}

result<void> AdmissionQueue::Admit(AdmissionItem item)
{
    if (!m_impl) {
        return ErrV(ErrorCode::Closed, "admission queue invalid");
    }
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    if (__builtin_expect(diagnostic_detail::CaptureEnabled(), false) && item.diag) {
        auto server = m_impl->server.lock();
        char tag[48]{};
        const auto tag_view = SelectInboundTag(server, item.request, tag);
        const auto resource_id = server ? server->m_diagId : 0;
        const auto token = diagnostic_detail::RecordRelationBegin(
            diagnostic_detail::RelationKind::RpcInboundAttempt,
            diagnostic_detail::RelationPhase::Queued,
            resource_id,
            resource_id,
            item.local_attempt_id,
            bbt::coroutine::GetLocalCoroutineId(),
            0,
            0,
            false,
            tag_view);
        item.diag->Begin(token, static_cast<bool>(item.reply));
    }
#endif
    const auto lane = LaneIndex(item.request.Traffic());
    const auto bytes = detail::AdmissionQueueImpl::ItemBytes(item);
    bool over_cap = false;
    {
        std::lock_guard<std::mutex> lock(m_impl->mu);
        if (m_impl->closed) {
            return ErrV(ErrorCode::Closed, "admission queue closed");
        }
        if (m_impl->queue.size() >= m_impl->max_items || m_impl->bytes + bytes > m_impl->max_bytes) {
            over_cap = true;
        } else {
            ++m_impl->queued_items[lane];
            m_impl->queued_bytes[lane] += bytes;
            m_impl->bytes += bytes;
            m_impl->queue.push_back(std::move(item));
        }
    }

    if (over_cap) {
        return ErrV(ErrorCode::Overloaded, "admission queue full");
    }
    m_impl->signal->Notify();
    return result<void>::ok();
}

void AdmissionQueue::Close() noexcept
{
    if (!m_impl) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(m_impl->mu);
        m_impl->closed = true;
    }
    m_impl->signal->Notify();
}

bool AdmissionQueue::IsClosed() const noexcept
{
    if (!m_impl) {
        return true;
    }
    std::lock_guard<std::mutex> lock(m_impl->mu);
    return m_impl->closed;
}

std::size_t AdmissionQueue::Queued() const noexcept
{
    if (!m_impl) {
        return 0;
    }
    std::lock_guard<std::mutex> lock(m_impl->mu);
    return m_impl->queue.size();
}

std::size_t AdmissionQueue::BytesQueued() const noexcept
{
    if (!m_impl) {
        return 0;
    }
    std::lock_guard<std::mutex> lock(m_impl->mu);
    return m_impl->bytes;
}

std::uint64_t AdmissionQueue::Queued(std::size_t lane) const noexcept
{
    if (!m_impl || lane >= kLaneCount) {
        return 0;
    }
    std::lock_guard<std::mutex> lock(m_impl->mu);
    return m_impl->queued_items[lane];
}

std::uint64_t AdmissionQueue::BytesQueued(std::size_t lane) const noexcept
{
    if (!m_impl || lane >= kLaneCount) {
        return 0;
    }
    std::lock_guard<std::mutex> lock(m_impl->mu);
    return m_impl->queued_bytes[lane];
}

/**
 * --- ReplyCompletion / AdmissionLease 公共方法 --------------------------------
 */
bbt_co_async result<void> ReplyCompletion::Complete(Response response)
{
    const auto impl = m_impl;
    if (!impl) {
        return ErrV(ErrorCode::InvalidArgument, "reply completion invalid");
    }

    /**
     * 契约要求受管协程挂起等写终态；非协程调用在 terminal/入队等任何
     * 副作用前拒绝——「无法等待」不得伪报成写成功（写责任唯一结算由
     * infra 完成，本条不产生任何写责任）。
     */
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return ErrV(ErrorCode::InvalidContext, "reply completion requires coroutine context");
    }
    if (impl->terminal.exchange(true)) {
        return ErrV(ErrorCode::InvalidArgument, "reply completion already terminal");
    }
    detail::ReplyDiagSettlement reply_diag{*impl};
    OpenReplyGuard reply_guard{impl->server};
    auto session = impl->session.lock();
    if (!session || session->dead.load()) {
        return ErrV(ErrorCode::Closed, "session closed before reply");
    }
    const auto write_deadline = impl->reply_deadline;

    /**
     * 回复写窗口已过：迟到回复对调用方已无交付意义，且把过期期限交给共享
     * stream 会在接纳后超时并把整条 link 退役。只发布本条终态，不产生写责任。
     */
    if (write_deadline != RpcClock::time_point::max() && write_deadline <= RpcClock::now()) {
        return ErrV(ErrorCode::TimedOut, "reply deadline expired before write");
    }
    SessionFrame frame;
    frame.session_epoch = session->epoch;
    frame.has_outcome = true;
    frame.success = true;
    if (impl->kind == FrameKind::SendAccepted) {
        frame.kind = FrameKind::SendAccepted;
        frame.traffic = TrafficClass::System;
        frame.message_id = impl->message_id;
    } else {

        /**
         * Response 关联字段必须与 Request 一致（ADR §2.4）；不一致
         * ProtocolError 并改写为错误终态，不让 handler 改写他人回复。
         */
        if (response.RequestId() != impl->request_id || response.Service() != impl->service
            || response.Method() != impl->method || response.RequestSchema() != impl->request_schema
            || response.ResponseSchema() != impl->response_schema) {
            frame.kind = FrameKind::Response;
            frame.traffic = impl->lane;
            frame.reply = ReplyMode::Required;
            frame.request_id = impl->request_id;
            frame.service = impl->service;
            frame.method = impl->method;
            frame.request_schema = impl->request_schema;
            frame.response_schema = impl->response_schema;
            frame.success = false;
            frame.error = Err(ErrorCode::ProtocolError, "response correlation mismatch");
            auto bytes = EncodeFramedSessionFrame(frame, session->owner->options.MaxFrameBytes());
            if (bytes) {
                SessionCore::OutItem item;
                item.bytes.assign(reinterpret_cast<const char*>(bytes.value().data()), bytes.value().size());
                item.lane = impl->lane;
                item.deadline = write_deadline;
                item.settle = std::make_shared<SessionCore::OutItem::Settle>(std::move(reply_diag));
                auto settle = item.settle;

                /*
                 * 关联错误终态同样是一条真实写责任：入队失败写责任从未
                 * 产生（Enqueue 只在成功时 +1）；入队成功则等真实写终态
                 * 再返回，写责任如实计入排空。
                 */
                auto enqueued = session->Enqueue(std::move(item));
                if (enqueued) {
                    const auto wait_deadline = write_deadline == RpcClock::time_point::max()
                                                   ? RpcClock::now() + kReplyWriteBudget
                                                   : std::min(write_deadline, RpcClock::now() + kReplyWriteBudget);
                    (void)settle->Wait(wait_deadline);
                }
            }

            /**
             * 调用方面前始终保留 ProtocolError 语义（关联违规的判定，
             * 不描述写终态本身）。
             */
            return ErrV(ErrorCode::ProtocolError, "response correlation mismatch");
        }
        auto built = ResponseToSessionFrame(response, session->epoch);
        if (!built) {
            return result<void>::err(built.error());
        }
        frame = std::move(built.value());
        frame.traffic = impl->lane;
    }
    auto bytes = EncodeFramedSessionFrame(frame, session->owner->options.MaxFrameBytes());
    if (!bytes) {
        return result<void>::err(bytes.error());
    }
    SessionCore::OutItem item;
    item.bytes.assign(reinterpret_cast<const char*>(bytes.value().data()), bytes.value().size());
    item.lane = frame.traffic;
    item.deadline = write_deadline;
    item.settle = std::make_shared<SessionCore::OutItem::Settle>(std::move(reply_diag));
    auto settle = item.settle;
    auto enqueued = session->Enqueue(std::move(item));
    if (!enqueued) {
        return enqueued;
    }

    /**
     * Complete 的成功终态对应 socket 真实写终态：等到 WriterLoop 结算
     * 而非入队即返回。等待与入队共用请求的有限预算（无界时封顶 30s），
     * 不另起计时。
     */
    const auto wait_deadline = write_deadline == RpcClock::time_point::max()
                                   ? RpcClock::now() + kReplyWriteBudget
                                   : std::min(write_deadline, RpcClock::now() + kReplyWriteBudget);
    return settle->Wait(wait_deadline);
}

bbt_co_async result<void> ReplyCompletion::Fail(Error error)
{
    const auto impl = m_impl;
    if (!impl) {
        return ErrV(ErrorCode::InvalidArgument, "reply completion invalid");
    }
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return ErrV(ErrorCode::InvalidContext, "reply completion requires coroutine context");
    }
    if (impl->terminal.exchange(true)) {
        return ErrV(ErrorCode::InvalidArgument, "reply completion already terminal");
    }
    detail::ReplyDiagSettlement reply_diag{*impl};
    OpenReplyGuard reply_guard{impl->server};
    auto session = impl->session.lock();
    if (!session || session->dead.load()) {
        return ErrV(ErrorCode::Closed, "session closed before reply");
    }
    const auto write_deadline = impl->reply_deadline;

    /**
     * 回复写窗口已过：迟到回复对调用方已无交付意义，且把过期期限交给共享
     * stream 会在接纳后超时并把整条 link 退役。只发布本条终态，不产生写责任。
     */
    if (write_deadline != RpcClock::time_point::max() && write_deadline <= RpcClock::now()) {
        return ErrV(ErrorCode::TimedOut, "reply deadline expired before write");
    }
    SessionFrame frame;
    frame.session_epoch = session->epoch;
    frame.has_outcome = true;
    frame.success = false;
    frame.error = std::move(error);

    /**
     * wire 约束：Call/Response 必 Required
     */
    frame.reply = ReplyMode::Required;
    if (impl->kind == FrameKind::SendAccepted) {
        frame.kind = FrameKind::SendAccepted;
        frame.traffic = TrafficClass::System;
        frame.message_id = impl->message_id;

        /**
         * 非 Call/Response kind 必 None
         */
        frame.reply = ReplyMode::None;
    } else {
        frame.kind = FrameKind::Response;
        frame.traffic = impl->lane;
        frame.request_id = impl->request_id;
        frame.service = impl->service;
        frame.method = impl->method;
        frame.request_schema = impl->request_schema;
        frame.response_schema = impl->response_schema;
    }
    auto bytes = EncodeFramedSessionFrame(frame, session->owner->options.MaxFrameBytes());
    if (!bytes) {
        return result<void>::err(bytes.error());
    }
    SessionCore::OutItem item;
    item.bytes.assign(reinterpret_cast<const char*>(bytes.value().data()), bytes.value().size());
    item.lane = frame.traffic;
    item.deadline = write_deadline;
    item.settle = std::make_shared<SessionCore::OutItem::Settle>(std::move(reply_diag));
    auto settle = item.settle;
    auto enqueued = session->Enqueue(std::move(item));
    if (!enqueued) {
        return enqueued;
    }

    /**
     * Fail 同 Complete——成功终态对应 socket 真实写终态。
     */
    const auto wait_deadline = write_deadline == RpcClock::time_point::max()
                                   ? RpcClock::now() + kReplyWriteBudget
                                   : std::min(write_deadline, RpcClock::now() + kReplyWriteBudget);
    return settle->Wait(wait_deadline);
}

bool ReplyCompletion::IsTerminal() const noexcept
{
    return !m_impl || m_impl->terminal.load();
}

std::shared_ptr<detail::ReplyCompletionImpl> ReplyCompletion::MarkTerminalForReject() noexcept
{
    if (!m_impl || m_impl->terminal.exchange(true)) {
        return nullptr;
    }
    return m_impl;
}

bool ReplyCompletion::ForSendAcceptance() const noexcept
{
    return m_impl && m_impl->kind == FrameKind::SendAccepted;
}

bool AdmissionLease::Release() noexcept
{
    auto impl = m_impl;
    if (!impl || impl->released.exchange(true)) {
        return false;
    }
    if (auto server = impl->server.lock()) {
        std::lock_guard<std::mutex> lock(server->mu);
        server->NoteInflight(LaneIndex(impl->lane), -1);
        ++server->finished[LaneIndex(impl->lane)];
    }
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    impl->diag.FinishResponsibility();
#endif
    return true;
}

bool AdmissionLease::IsReleased() const noexcept
{
    return !m_impl || m_impl->released.load();
}

// clang-format off
}
// clang-format on
