/**
 * RPC 检查点（SessionHooks）的实现：未注册直过、Pause 等待终态、ThrowOnce
 * 固定标签抛出。挂起只在库自己的 CoWaiter 上，不执行用户代码。
 */
#include <bbt/infra/rpc/detail/RpcSessionState.hpp>
#include <bbt/infra/rpc/detail/Session.hpp>

#include <algorithm>

namespace bbt::infra::rpc {
namespace detail {

namespace {

const char* HookPointLabel(HookPoint point) noexcept
{
    switch (point) {
    case HookPoint::BeforeWrite:
        return "before_write";
    case HookPoint::OutboundBeforeHandshake:
        return "outbound_handshake";
    case HookPoint::InboundBeforeHandshake:
        return "inbound_handshake";
    case HookPoint::InboundBeforePublish:
        return "inbound_publish";
    }
    return "unknown";
}

} // namespace

/**
 * 把库内部固定标签转成可见错误：四个调用点都只处理 result，各自完成
 * pending/记录/额度/连接的收尾，异常不越过各自的责任边界。
 */
result<void> RunHookCheckpoint(SessionHooks& hooks, HookPoint point, const HookGate& gate)
{
    try {
        return SessionHookAccess::Checkpoint(hooks, point, gate);
    } catch (const HookInjectedFailure&) {
        return ErrV(
            ErrorCode::InternalError, std::string("hook checkpoint injected failure: ") + HookPointLabel(point));
    }
}

result<void> SessionHookAccess::Checkpoint(SessionHooks& hooks, HookPoint point, const HookGate& gate)
{
    const auto index = SessionHooks::IndexOf(point);
    if (index == SessionHooks::kHookPointCount) {
        return ErrV(ErrorCode::InvalidArgument, "unknown hook point");
    }
    std::uint64_t generation = 0;
    HookAction action = HookAction::Pause;
    bbt::coroutine::Deadline expires = bbt::coroutine::Deadline::max();
    std::optional<SessionHooks::PauseWaits::iterator> pause;
    std::shared_ptr<bbt::coroutine::sync::CoWaiter> waiter;
    {
        std::lock_guard<std::mutex> lock(hooks.m_mu);
        if (hooks.m_closed) {
            return ErrV(ErrorCode::Closed, "hook owner closed");
        }
        auto& state = hooks.m_points[index];
        if (state.armed && RpcClock::now() >= state.expires_at) {

            /**
             * 过期未命中的注册（含 ThrowOnce）失效
             */
            state.armed = false;
        }
        if (!state.armed) {
            return result<void>::ok();
        }
        generation = state.generation;
        action = state.action;
        expires = state.expires_at;
        if (action == HookAction::Pause) {
            waiter = bbt::coroutine::sync::CoWaiter::Create();
            pause = state.pauses.insert(state.pauses.end(), {generation, gate.server, gate.session, waiter});
        }
        ++state.entered;
        ++state.in_flight;
    }

    /**
     * 所有出口（正常、超时、取消、封口、抛出）都归还 in_flight。
     */
    Flight flight{hooks, index, pause};
    if (action == HookAction::ThrowOnce) {
        {
            std::lock_guard<std::mutex> lock(hooks.m_mu);
            auto& state = hooks.m_points[index];
            if (!state.armed || state.generation != generation) {

                /**
                 * 已被替换/注销：本次通过
                 */
                return result<void>::ok();
            }

            /**
             * 锁内唯一认领并消费
             */
            state.armed = false;
        }
        throw HookInjectedFailure{};
    }
    return PauseUntil(hooks, index, generation, expires, *waiter, gate);
}

void SessionHookAccess::Close(SessionHooks& hooks) noexcept
{
    std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>> waiters;
    {
        std::lock_guard<std::mutex> lock(hooks.m_mu);
        hooks.m_closed = true;
        for (auto& state : hooks.m_points) {
            state.armed = false;
            for (const auto& pause : state.pauses) {
                waiters.push_back(pause.waiter);
            }
        }
    }
    for (auto& waiter : waiters)
        waiter->Notify();
}

void SessionHookAccess::NotifyClosing(
    SessionHooks& hooks,
    const ServerState* server,
    const SessionCore* session) noexcept
{
    std::vector<std::shared_ptr<bbt::coroutine::sync::CoWaiter>> waiters;
    {
        std::lock_guard<std::mutex> lock(hooks.m_mu);
        for (const auto& state : hooks.m_points) {
            for (const auto& pause : state.pauses) {
                if ((!server || pause.server == server) && (!session || pause.session == session)) {
                    waiters.push_back(pause.waiter);
                }
            }
        }
    }
    for (auto& waiter : waiters)
        waiter->Notify();
}

SessionHookAccess::Flight::~Flight()
{
    std::lock_guard<std::mutex> lock(hooks.m_mu);
    auto& state = hooks.m_points[index];
    if (pause) {
        state.pauses.erase(*pause);
    }
    --state.in_flight;
}

result<void> SessionHookAccess::PauseUntil(
    SessionHooks& hooks,
    std::size_t index,
    std::uint64_t generation,
    bbt::coroutine::Deadline expires,
    bbt::coroutine::sync::CoWaiter& waiter,
    const HookGate& gate)
{

    /**
     * 库对象终态：任一所属边界关闭都直接退出，不等注册被 Clear。
     */
    const auto closed_reason = [&gate]() -> const char* {
        if (gate.owner && SessionOwnerClosed(*gate.owner)) {
            return "hook pause: owner closed";
        }
        if (gate.server && ServerClosed(*gate.server)) {
            return "hook pause: server closed";
        }
        if (gate.session && gate.session->dead.load()) {
            return "hook pause: session closed";
        }
        if (gate.connection && gate.connection->IsClosed()) {
            return "hook pause: connection closed";
        }
        return nullptr;
    };
    const auto still_paused = [&] {
        std::lock_guard<std::mutex> lock(hooks.m_mu);
        auto& state = hooks.m_points[index];
        if (state.armed && state.generation == generation && RpcClock::now() >= expires) {
            state.armed = false;
        }
        return !hooks.m_closed && state.armed && state.generation == generation;
    };
    for (;;) {
        if (const char* reason = closed_reason()) {
            return ErrV(ErrorCode::Closed, reason);
        }
        if (!still_paused()) {
            break;
        }
        const auto now = RpcClock::now();
        if (now >= gate.deadline) {
            return ErrV(ErrorCode::TimedOut, "hook pause: operation deadline");
        }
        auto deadline = std::min(gate.deadline, expires);
        if (gate.connection && !gate.session) {
            deadline = std::min(deadline, now + SessionHooks::kHandshakeProgressSlice);
        }
        const auto status = waiter.WaitWithCallback({deadline}, [&] {
            if (closed_reason() || !still_paused()) {
                waiter.Notify();
            }
            return true;
        });
        switch (status) {
        case bbt::coroutine::WaitStatus::Completed:
        case bbt::coroutine::WaitStatus::TimedOut:
            break;
        case bbt::coroutine::WaitStatus::Cancelled:
            return ErrV(ErrorCode::Cancelled, "hook pause: cancelled");
        case bbt::coroutine::WaitStatus::InvalidContext:
            return ErrV(ErrorCode::InvalidContext, "hook pause requires coroutine context");
        case bbt::coroutine::WaitStatus::AlreadyWaiting:
        case bbt::coroutine::WaitStatus::RuntimeUnavailable:
            return ErrV(ErrorCode::RuntimeUnavailable, "hook pause: wait unavailable");
        }
    }

    /**
     * 解除后再次检查关闭与操作期限，随后才允许提交 I/O 或发布 link。
     */
    if (const char* reason = closed_reason()) {
        return ErrV(ErrorCode::Closed, reason);
    }
    {
        std::lock_guard<std::mutex> lock(hooks.m_mu);
        if (hooks.m_closed) {
            return ErrV(ErrorCode::Closed, "hook owner closed");
        }
    }
    if (RpcClock::now() >= gate.deadline) {
        return ErrV(ErrorCode::TimedOut, "hook pause: operation deadline");
    }
    return result<void>::ok();
}

// clang-format off
}
// clang-format on
// clang-format off
}
// clang-format on
