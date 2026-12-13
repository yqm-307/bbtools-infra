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

#include "bbt/infra/config/detail/CloseSupport.hpp"

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/infra/detail/CloseWait.hpp>

namespace bbt::infra::config {

class Watcher::Impl {
    friend class Watcher;

public:
    Impl() = default;
    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;

private:
    static void RunWatchLoop(const std::weak_ptr<Impl>& weak, bbt::coroutine::sync::CoSignal& close_signal);

    SourcePtr source;
    WatchCallback callback;
    std::chrono::milliseconds poll_interval{100};
    bool deliver_initial{true};

    bbt::coroutine::CoObjectInfo info;

    /* 逻辑封口态 Open→Closing→Closed 不归本对象重复解释，见 config_detail::ManagedCloseState。 */
    config_detail::ManagedCloseState close;

    /*
     * 回调起点与封口的线性化门：Deliver 的「open 检查 + 置在途标记」与
     * 封口和发布首因同样在 gate 内；Close 返回即不可能再有
     * 新回调起点。门不跨回调持有——回调执行期间 Close 仍能立即返回，不会被用户回调
     * 阻塞（回调不得阻塞仍是契约前置）。本不变量只有这一处完整说明。
     */
    std::mutex gate;

    /* 在途回调（同一时刻最多一个，轮询协程内联执行）；Shutdown 等它归零。 */
    bool callback_inflight{false};

    /* 由 gate 保护；用于拒绝回调自等待。 */
    std::uint64_t poll_co_id{0};

    /* 首个关闭原因，gate 保护。 */
    std::optional<Error> reason;

    /* 立即关闭显式打断正在进行的 Shutdown，由 gate 保护。 */
    bool immediate{false};

    /* 协程等待回调结算或中止；多个等待者通过同一谓词分片复查。 */
    std::shared_ptr<bbt::coroutine::sync::CoWaiter> callback_signal = bbt::coroutine::sync::CoWaiter::Create();

    /* native 宿主的在途回调归零通知，gate 保护。 */
    std::condition_variable callback_done;

    /*
     * 关闭是一次性事实，轮询任务持有信号，在 Impl 释放后仍能安全完成等待。
     */
    std::shared_ptr<bbt::coroutine::sync::CoSignal> close_signal;

    void BeginClose(Error close_reason, bool interrupted = false) noexcept
    {
        {
            std::lock_guard<std::mutex> lk(gate);
            SealLocked(std::move(close_reason));
            immediate |= interrupted;
        }
        close_signal->Notify();
        NotifyCallback();
    }

    void SealLocked(Error close_reason) noexcept
    {
        if (!reason) {
            reason = std::move(close_reason);
        }
        close.BeginClose();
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

private:
    /**
     * 投递与封口的线性化：open 检查与置在途标记在 gate 内完成，见 gate 不变量。
     * 回调本身在 gate 外执行：封口不等用户代码，等待归 Shutdown。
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
        {
            std::lock_guard<std::mutex> lk(gate);
            callback_inflight = false;
        }
        NotifyCallback();
    }

    void NotifyCallback() noexcept
    {
        callback_done.notify_all();
        callback_signal->Notify();
    }

    /* 轮询循环专属状态：仅轮询协程访问，单线程。 */
    bool has_last{false};
    std::uint64_t last_version{0};
    std::string last_revision;
    bool failed{false};
};

void Watcher::Impl::RunWatchLoop(const std::weak_ptr<Impl>& weak, bbt::coroutine::sync::CoSignal& close_signal)
{

    /**
     * 自等待判定依据：Shutdown 在本协程内（即回调内）调用时等的是自己。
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

Watcher::Watcher(std::shared_ptr<Impl> impl) :
    m_impl(std::move(impl))
{
}

Watcher::~Watcher()
{

    /**
     * 句柄析构只请求封口、不等待；Impl 随最后一个句柄销毁，轮询协程下一拍
     * 见 weak 失效即退出。
     */
    if (m_impl)
        (void)Close();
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
    bool registered = false;
    bbtco_noexcept(&registered) [weak, close_signal]() {
        try {
            Impl::RunWatchLoop(weak, *close_signal);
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

result<void> Watcher::Close(std::optional<Error> reason)
{
    m_impl->BeginClose(detail::SettleCloseError(reason, "config watcher: closed by owner"), true);
    return result<void>::ok();
}

std::optional<Error> Watcher::CloseReason() const noexcept
{
    auto* impl = m_impl.get();
    if (impl == nullptr)
        return std::nullopt;
    std::lock_guard<std::mutex> lk(impl->gate);
    return impl->reason;
}

result<void> Watcher::Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason)
{
    if (auto valid = bbt::infra::detail::ValidateShutdownDeadline(
            deadline, "config watcher: Shutdown requires a finite deadline");
        !valid) {
        return valid;
    }
    const auto domain = detail::CurrentCloseWaitDomain();
    if (domain == detail::CloseWaitDomain::Invalid) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "config watcher: Shutdown requires coroutine or native host"));
    }
    const auto impl = m_impl;
    std::unique_lock<std::mutex> lk(impl->gate);
    if (impl->callback_inflight && bbt::coroutine::GetLocalCoroutineId() == impl->poll_co_id) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "config watcher: Shutdown from callback waits on itself"));
    }
    const bool already_immediate = impl->immediate;
    impl->SealLocked(detail::SettleCloseError(reason, "config watcher: closed by owner"));
    impl->close_signal->Notify();
    for (;;) {
        if (impl->immediate && !already_immediate) {
            return result<void>::err(*impl->reason);
        }
        if (!impl->callback_inflight) {
            return result<void>::ok();
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return result<void>::err(MakeError(ErrorCode::TimedOut, "config watcher: Shutdown deadline expired"));
        }
        if (domain == detail::CloseWaitDomain::NativeHost) {
            impl->callback_done.wait_until(lk, deadline);
        } else {
            lk.unlock();
            auto waited = detail::WaitCloseSlice(impl->callback_signal, detail::NextCloseSlice(deadline));
            if (!waited) {
                return result<void>::err(std::move(waited).error());
            }
            lk.lock();
        }
    }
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
