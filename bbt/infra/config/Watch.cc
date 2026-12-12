#include <bbt/infra/config/Watch.hpp>

#include <algorithm>

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "bbt/infra/config/detail/CloseSupport.hpp"

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/Scheduler.hpp>

#include <bbt/infra/detail/CloseWait.hpp>

namespace bbt::infra::config {

namespace {

/**
 * native 宿主的退出记号：由轮询任务的捕获对象析构时落定，不由逻辑封口或
 * 协程内 RunWatchLoop 返回前落定。记号独立于 Impl 的生命周期。
 */
class LoopExitSignal {
public:
    void Signal() noexcept
    {
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            m_stopped = true;
        }
        m_cv.notify_all();
    }

    /**
     * 等待退出记号落定；到期未落定返回 false，不冒充完成。
     */
    bool WaitStopped(bbt::coroutine::Deadline deadline)
    {
        std::unique_lock<std::mutex> lk(m_mtx);
        return m_cv.wait_until(lk, deadline, [&] { return m_stopped; });
    }

private:
    std::mutex m_mtx;
    std::condition_variable m_cv;

    /* 由 m_mtx 保护。 */
    bool m_stopped{false};
};

/**
 * 受管协程与已登记 Processer 域都不是合法宿主——在这些域内做有界 native
 * 等待会挂起调度线程（回调内调用即等待自身）。
 */
bool IsNativeHost()
{
    return bbt::coroutine::GetLocalCoroutineId() == 0
           && bbt::coroutine::detail::Processer::TryGetLocalProcesser() == nullptr;
}

// clang-format off
}
// clang-format on

class Watcher::Impl {
public:
    SourcePtr source;
    WatchCallback callback;
    std::chrono::milliseconds poll_interval{100};
    bool deliver_initial{true};

    bbt::coroutine::CoObjectInfo info;

    /* 逻辑封口态 Open→Closing→Closed 不归本对象重复解释，见 config_detail::ManagedCloseState。 */
    config_detail::ManagedCloseState close;

    /*
     * 回调起点与封口的线性化门：Deliver 的「open 检查 + 置在途标记」与
     * _BeginClose 的「发布首因 + 封口」在同一把门下，_BeginClose 返回即不可能再有
     * 新回调起点。门不跨回调持有——回调执行期间 Close 仍能立即返回，不会被用户回调
     * 阻塞（回调不得阻塞仍是契约前置）。本不变量只有这一处完整说明。
     */
    std::mutex gate;

    /* 在途回调（同一时刻最多一个，轮询协程内联执行）；Close(Graceful) 等它归零。 */
    bool callback_inflight{false};

    /* 由 gate 保护；用于拒绝回调自等待。 */
    std::uint64_t poll_co_id{0};

    /* 首个关闭原因，gate 保护。 */
    std::optional<Error> reason;

    /* Co 域 Graceful 等待者的分片等待位，gate 保护。 */
    std::vector<bbt::coroutine::sync::CoWaiter::SPtr> inflight_waiters;

    /* native 宿主的在途回调归零通知，gate 保护。 */
    std::condition_variable callback_done;

    /*
     * 关闭是一次性事实，轮询任务持有信号，在 Impl 释放后仍能安全完成等待。
     */
    std::shared_ptr<bbt::coroutine::sync::CoSignal> close_signal;

    /* 轮询协程退出记号，与协程帧共享、独立寿命，见 LoopExitSignal。 */
    std::shared_ptr<LoopExitSignal> exit_signal;

    void BeginClose(Error close_reason) noexcept
    {
        {
            std::lock_guard<std::mutex> lk(gate);
            if (!reason)
                reason = std::move(close_reason);
            close.BeginClose();
        }
        close_signal->Notify();
    }

    void PollTick()
    {
        auto read = source->Read();
        if (!read) {
            WatchEvent event;
            event.kind = WatchEventKind::Failed;
            event.error = std::move(read).error();
            if (!failed) {

                /**
                 * 失败去重：持续失败期间不重复通知。
                 */
                failed = true;
                Deliver(event);
            }
            return;
        }

        Snapshot snapshot = std::move(read).value();
        WatchEvent event;
        event.snapshot = snapshot;

        if (failed) {
            event.kind = WatchEventKind::Recovered;
            failed = false;
            has_last = true;
            last_version = snapshot.version;
            last_revision = snapshot.revision;
            Deliver(event);
            return;
        }
        if (!has_last) {
            has_last = true;
            last_version = snapshot.version;
            last_revision = snapshot.revision;
            if (deliver_initial) {
                event.kind = WatchEventKind::Initial;
                Deliver(event);
            }
            return;
        }

        /**
         * version 与 revision 都未变即重复版本：去重，不通知。
         */
        if (snapshot.version != last_version || snapshot.revision != last_revision) {
            last_version = snapshot.version;
            last_revision = snapshot.revision;
            event.kind = WatchEventKind::Updated;
            Deliver(event);
        }
    }

    /**
     * 在途回调是否已归零（gate 保护）。供 Close(Graceful) 复查谓词。
     */
    bool CallbackIdle()
    {
        std::lock_guard<std::mutex> lk(gate);
        return !callback_inflight;
    }

private:
    /**
     * 投递与封口的线性化：open 检查与置在途标记在 gate 内完成，见 gate 不变量。
     * 回调本身在 gate 外执行：封口不等用户代码，等待归 Close(Graceful)。
     */
    void Deliver(const WatchEvent& event)
    {
        {
            std::lock_guard<std::mutex> lk(gate);
            if (!close.IsOpen())
                return;
            callback_inflight = true;
        }
        try {
            callback(event);
        } catch (...) {
            FinishCallback();
            throw;
        }
        FinishCallback();
    }

    void FinishCallback() noexcept
    {
        std::vector<bbt::coroutine::sync::CoWaiter::SPtr> woken;
        {
            std::lock_guard<std::mutex> lk(gate);
            callback_inflight = false;
            woken.swap(inflight_waiters);
        }
        callback_done.notify_all();
        for (auto& waiter : woken)
            waiter->Notify();
    }

    /* 轮询循环专属状态：仅轮询协程访问，单线程。 */
    bool has_last{false};
    std::uint64_t last_version{0};
    std::string last_revision;
    bool failed{false};
};

namespace {

class PollTaskExit {
public:
    explicit PollTaskExit(std::shared_ptr<LoopExitSignal> signal) :
        m_signal(std::move(signal))
    {
    }

    ~PollTaskExit() { m_signal->Signal(); }

private:
    std::shared_ptr<LoopExitSignal> m_signal;
};

void RunWatchLoop(const std::weak_ptr<Watcher::Impl>& weak, bbt::coroutine::sync::CoSignal& close_signal)
{

    /**
     * 自等待判定依据：Close(Graceful) 在本协程内（即回调内）调用时等的是自己。
     */
    if (auto self = weak.lock()) {
        std::lock_guard<std::mutex> lk(self->gate);
        self->poll_co_id = bbt::coroutine::GetLocalCoroutineId();
    }

    for (;;) {
        std::chrono::milliseconds interval{0};
        {
            auto self = weak.lock();

            /**
             * Impl 已释放：直接退出。
             */
            if (!self)
                break;

            /**
             * 已封口：不再读源/投递。
             */
            if (!self->close.IsOpen())
                break;
            self->PollTick();
            interval = self->poll_interval;

            /**
             * 强引用在此释放：挂起期间不持有 Impl。
             */
        }

        using bbt::coroutine::WaitStatus;
        const auto status = close_signal.Wait({std::chrono::steady_clock::now() + interval});
        if (status == WaitStatus::TimedOut)
            continue;
        if (status != WaitStatus::Completed) {
            if (auto self = weak.lock()) {
                self->BeginClose(MakeError(
                    status == WaitStatus::Cancelled ? ErrorCode::Cancelled : ErrorCode::RuntimeUnavailable,
                    "config watcher: poll wait ended without close notification"));
            }
        }
        break;
    }
}

// clang-format off
}
// clang-format on

Watcher::Watcher(std::shared_ptr<Impl> impl) :
    m_impl(std::move(impl))
{
}

Watcher::~Watcher()
{

    /**
     * 句柄析构只请求封口、不等待；Impl 随最后一个句柄销毁，轮询协程下一拍
     * 见 weak 失效即退出，退出记号的落定与句柄寿命无关（见 LoopExitSignal）。
     */
    if (m_impl)
        _BeginClose();
}

bbt::coroutine::CoObjectInfo Watcher::GetObjectInfo() const
{
    return m_impl->info;
}

result<Watcher::SPtr> Watcher::Create(SourcePtr source, WatchCallback callback, WatchOptions options)
{
    if (!source)
        return result<SPtr>::err(MakeError(ErrorCode::InvalidArgument, "config watcher: null source"));
    if (!callback)
        return result<SPtr>::err(MakeError(ErrorCode::InvalidArgument, "config watcher: null callback"));
    if (options.poll_interval.count() <= 0)
        return result<SPtr>::err(
            MakeError(ErrorCode::InvalidArgument, "config watcher: poll_interval must be positive"));

    /**
     * 睡眠走协程定时器（int 毫秒口径）：超过上限不挂定时器、会永久挂起，
     * 因此按非法参数拒绝，不静默退化。
     */
    if (options.poll_interval > std::chrono::milliseconds{std::numeric_limits<int>::max()})
        return result<SPtr>::err(
            MakeError(ErrorCode::InvalidArgument, "config watcher: poll_interval exceeds coroutine timer range"));
    if (!g_scheduler->IsInitialized())
        return result<SPtr>::err(
            MakeError(ErrorCode::RuntimeUnavailable, "config watcher: coroutine runtime not initialized"));

    auto impl = std::make_shared<Impl>();
    try {
        impl->info = bbt::coroutine::CreateObjectInfo("config", "Watcher");
    } catch (const std::logic_error&) {

        /**
         * 运行时在检查与创建之间停止初始化：映射为 RuntimeUnavailable，
         * 不泄漏异常（错误通过 result 返回）。
         */
        return result<SPtr>::err(
            MakeError(ErrorCode::RuntimeUnavailable, "config watcher: coroutine runtime unavailable"));
    }
    impl->close_signal = std::make_shared<bbt::coroutine::sync::CoSignal>();
    impl->exit_signal = std::make_shared<LoopExitSignal>();
    impl->source = std::move(source);
    impl->callback = std::move(callback);

    /**
     * CoSignal 将达到 int 毫秒上限的等待视为无限；最大合法间隔最多提前 1ms。
     */
    impl->poll_interval =
        std::min(options.poll_interval, std::chrono::milliseconds{std::numeric_limits<int>::max() - 1});
    impl->deliver_initial = options.deliver_initial;

    const std::weak_ptr<Impl> weak = impl;
    const auto close_signal = impl->close_signal;

    /* Context 在终态让出后析构任务闭包；闭包只弱持有 Impl，不钉住 source/callback。 */
    const auto exit = std::make_shared<PollTaskExit>(impl->exit_signal);
    bool registered = false;
    bbtco_noexcept(&registered) [exit, weak, close_signal]() {
        (void)exit;
        try {
            RunWatchLoop(weak, *close_signal);
        } catch (...) {
            if (auto self = weak.lock())
                self->BeginClose(MakeError(ErrorCode::InternalError, "config watcher: poll loop threw"));
        }
        if (auto self = weak.lock())
            self->close.MarkClosed();
    };
    if (!registered)
        return result<SPtr>::err(
            MakeError(ErrorCode::RuntimeUnavailable, "config watcher: failed to register poll coroutine"));

    return result<SPtr>::ok(SPtr(new Watcher(std::move(impl))));
}

void Watcher::_BeginClose(Error reason) noexcept
{
    m_impl->BeginClose(std::move(reason));
}

std::optional<Error> Watcher::CloseReason() const noexcept
{
    auto* impl = m_impl.get();
    if (impl == nullptr)
        return std::nullopt;
    std::lock_guard<std::mutex> lk(impl->gate);
    return impl->reason;
}

static result<void> WaitReleasedOn(const std::shared_ptr<Watcher::Impl>& impl, bbt::coroutine::Deadline deadline)
{

    /**
     * 仅 native 宿主控制域：受管协程/Processer 域内等待会挂起调度线程；回调内
     * 调用是等待自身（回调在轮询协程内联执行，Close 的自等待检查已覆盖该情形）。
     */
    if (!IsNativeHost())
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "config watcher: wait_release requires native host"));

    auto exit_signal = impl->exit_signal;

    /**
     * 前置：先封口——未封口的等待没有意义（轮询协程不会自行退出；运行时取消/
     * Impl 失效的退出路径也由记号兑现，同样要求显式封口，保持「关闭决定归
     * owner」的单一入口）。
     */
    if (impl->close.IsOpen())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "config watcher: close before wait_release"));

    if (!exit_signal->WaitStopped(deadline))
        return result<void>::err(
            MakeError(ErrorCode::TimedOut, "config watcher: poll coroutine stop deadline expired"));
    return result<void>::ok();
}

result<void> Watcher::Close(const CloseOptions& options)
{
    auto valid = detail::ValidateCloseOptions(options);
    if (!valid)
        return valid;

    const bool waits = options.mode == CloseMode::Graceful || options.wait_release;
    const auto domain = detail::CurrentCloseWaitDomain();
    if (waits && domain == detail::CloseWaitDomain::Invalid)
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "config watcher: Close requires coroutine or native host"));

    /**
     * 物理凭据只由 wait_release 提供：Co 域请求该组合属于模块不支持的组合，
     * 在封口/首因之前按 InvalidArgument 拒绝。
     */
    if (options.wait_release && domain != detail::CloseWaitDomain::NativeHost)
        return result<void>::err(
            MakeError(ErrorCode::InvalidArgument, "config watcher: wait_release requires native host"));

    auto impl = m_impl;
    auto wait_released = [impl](bbt::coroutine::Deadline deadline) -> result<void> {
        return WaitReleasedOn(impl, deadline);
    };

    /**
     * 自等待：回调在轮询协程内联执行，回调内 Close(Graceful) 等的是自己；
     * 在任何副作用（封口/首因发布）之前拒绝。Immediate 不等待，回调内合法。
     */
    if (waits) {
        std::lock_guard<std::mutex> lk(impl->gate);
        if (impl->callback_inflight && bbt::coroutine::GetLocalCoroutineId() == impl->poll_co_id)
            return result<void>::err(
                MakeError(ErrorCode::InvalidContext, "config watcher: Close from callback waits on itself"));
    }

    _BeginClose(detail::SettleCloseError(options.reason, "config watcher: closed by owner"));
    if (options.mode == CloseMode::Immediate)
        return detail::FinishCloseWithRelease(options, wait_released);

    /**
     * Graceful：等已获准的这一次回调返回。到期只报 TimedOut 并保留封口与在途责任，
     * 不自动升级为 Immediate。
     */
    if (domain == detail::CloseWaitDomain::NativeHost) {
        std::unique_lock<std::mutex> lk(impl->gate);
        if (!impl->callback_done.wait_until(lk, options.deadline, [&] { return !impl->callback_inflight; }))
            return result<void>::err(MakeError(ErrorCode::TimedOut, "config watcher: graceful close deadline expired"));
        lk.unlock();
        return detail::FinishCloseWithRelease(options, wait_released);
    }

    for (;;) {
        if (impl->CallbackIdle())
            break;
        const auto now = std::chrono::steady_clock::now();
        if (now >= options.deadline)
            return result<void>::err(MakeError(ErrorCode::TimedOut, "config watcher: graceful close deadline expired"));

        auto waiter = bbt::coroutine::sync::CoWaiter::Create();
        if (!waiter)
            return result<void>::err(
                MakeError(ErrorCode::RuntimeUnavailable, "config watcher: close wait unavailable"));
        {
            std::lock_guard<std::mutex> lk(impl->gate);
            if (!impl->callback_inflight)
                break;
            impl->inflight_waiters.push_back(waiter);
        }
        auto slice = detail::WaitCloseSlice(waiter, detail::NextCloseSlice(options.deadline));
        {
            std::lock_guard<std::mutex> lk(impl->gate);
            auto& waiters = impl->inflight_waiters;
            waiters.erase(std::remove(waiters.begin(), waiters.end(), waiter), waiters.end());
        }
        if (!slice)
            return result<void>::err(std::move(slice).error());
    }
    return detail::FinishCloseWithRelease(options, wait_released);
}

result<void> Watcher::_WaitReleased(bbt::coroutine::Deadline deadline)
{
    return WaitReleasedOn(m_impl, deadline);
}

bool Watcher::IsClosed() const noexcept
{
    auto* impl = m_impl.get();

    /**
     * 逻辑封口投影：Closing（已 Close）与 Closed（协程已退出）都算
     * 「不再打开」，不区分物理退出与否。
     */
    return impl == nullptr || !impl->close.IsOpen();
}

// clang-format off
}
// clang-format on
