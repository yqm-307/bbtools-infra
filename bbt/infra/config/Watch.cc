#include <bbt/infra/config/Watch.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/infra/common/detail/CloseWait.hpp>
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
#include <bbt/infra/diagnostic/detail/RelationScope.hpp>
#endif

namespace bbt::infra::config {

class Watcher::Impl {
    friend class Watcher;

public:
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    Impl() :
        m_diag_flag(0)
    {
    }
#else
    Impl() = default;
#endif
    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;

private:
    static void RunWatchLoop(const std::weak_ptr<Impl>& weak, bbt::coroutine::sync::CoSignal& close_signal);

    SourcePtr source;
    WatchCallback callback;
    std::chrono::milliseconds poll_interval{100};
    bool deliver_initial{true};
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    [[maybe_unused]] std::uint8_t m_diag_flag : 1;
    const std::uint64_t m_diagId{diagnostic_detail::NextResourceGen()};
#endif

    bbt::coroutine::CoObjectInfo info;

    /* 封口独立于回调结算和轮询退出；轮询与 IsClosed() 无需持 gate 读取。 */
    std::atomic<bool> closed{false};

    /*
     * 回调起点与封口的线性化门：Deliver 的「open 检查 + 置在途标记」与
     * 封口和发布首因同样在 gate 内；Close 后不会再准许新回调。
     * 门不跨回调持有，已获准的回调不阻碍 Close 返回。
     */
    std::mutex gate;

    /* 在途回调（同一时刻最多一个，轮询协程内联执行）；Shutdown 等它归零。 */
    bool callback_inflight{false};

    /* 轮询结果与投递计数由 gate 保护；不在持锁时调用源或回调。 */
    WatchStats stats;

    /* 由 gate 保护；用于拒绝回调自等待。 */
    std::uint64_t poll_co_id{0};

    /* 首个关闭原因，gate 保护。 */
    std::optional<Error> reason;

    /* 立即关闭显式打断正在进行的 Shutdown，由 gate 保护。 */
    bool immediate{false};

    /* 协程等待回调结算或中止；多个等待者通过同一谓词分片复查。 */
    std::shared_ptr<bbt::coroutine::sync::CoWaiter> callback_signal = bbt::coroutine::sync::CoWaiter::Create();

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
        callback_signal->Notify();
    }

    void SealLocked(Error close_reason) noexcept
    {
        if (!reason) {
            reason = std::move(close_reason);
            closed.store(true);
        }
    }

    void PollTick()
    {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        auto relation = CapturePoll(diagnostic_detail::RelationPhase::Active, "poll");
#endif
        auto read = source->Read();
        bool was_failing;
        {
            std::lock_guard<std::mutex> lk(gate);
            ++stats.polls_total;
            was_failing = stats.source_failing;
            stats.source_failing = !read;
            if (!read)
                ++stats.poll_failures_total;
        }
        if (!read) {
            WatchEvent event;
            event.kind = WatchEventKind::Failed;
            event.error = std::move(read).error();
            if (!was_failing) {

                /**
                 * 失败去重：持续失败期间不重复通知。
                 */
                Deliver(event);
            }
            return;
        }

        Snapshot snapshot = std::move(read).value();
        WatchEvent event;
        event.snapshot = snapshot;

        if (was_failing) {
            event.kind = WatchEventKind::Recovered;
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
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    diagnostic_detail::RelationScope CapturePoll(diagnostic_detail::RelationPhase phase, std::string_view tag)
        const noexcept
    {
        if (__builtin_expect(diagnostic_detail::CaptureEnabled(), false)) {
            return diagnostic_detail::RelationScope{diagnostic_detail::RecordRelationBegin(
                diagnostic_detail::RelationKind::ConfigWatchPoll,
                phase,
                m_diagId,
                m_diagId,
                0,
                bbt::coroutine::GetLocalCoroutineId(),
                0,
                0,
                false,
                tag)};
        }
        return {};
    }
#endif

    /**
     * 投递与封口的线性化：open 检查与置在途标记在 gate 内完成，见 gate 不变量。
     * 回调本身在 gate 外执行：封口不等用户代码，等待归 Shutdown。
     */
    void Deliver(const WatchEvent& event)
    {
        {
            std::lock_guard<std::mutex> lk(gate);
            if (closed.load())
                return;
            callback_inflight = true;
            ++stats.deliveries_total;
            switch (event.kind) {
            case WatchEventKind::Initial:
                ++stats.initial_delivered;
                break;
            case WatchEventKind::Updated:
                ++stats.updates_delivered;
                break;
            case WatchEventKind::Failed:
                ++stats.failures_delivered;
                break;
            case WatchEventKind::Recovered:
                ++stats.recoveries_delivered;
                break;
            }
        }
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        auto relation = CapturePoll(diagnostic_detail::RelationPhase::Handling, "deliver");
#endif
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
        callback_signal->Notify();
    }

    /* 轮询循环专属状态：仅轮询协程访问，单线程。 */
    bool has_last{false};
    std::uint64_t last_version{0};
    std::string last_revision;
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
            if (self->closed.load())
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

Watcher::~Watcher() noexcept
{

    /**
     * 句柄析构只请求封口；若轮询仍在执行本拍，Impl 由该拍暂时保活。
     */
    if (m_impl)
        m_impl->BeginClose(MakeError(ErrorCode::Closed, "config watcher: closed by owner"), true);
}

bbt::coroutine::CoObjectInfo Watcher::GetObjectInfo() const
{
    return m_impl->info;
}

result<Watcher::SPtr> Watcher::Create(SourcePtr source, WatchCallback callback, WatchOptions options)
{
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return result<SPtr>::err(
            MakeError(ErrorCode::InvalidContext, "config watcher: Create requires coroutine context"));
    }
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
    };
    if (!registered)
        return result<SPtr>::err(
            MakeError(ErrorCode::RuntimeUnavailable, "config watcher: failed to register poll coroutine"));

    return result<SPtr>::ok(SPtr(new Watcher(std::move(impl))));
}

result<void> Watcher::Close(std::optional<Error> reason)
{
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "config watcher: Close requires coroutine context"));
    }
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

bbt_co_async result<void> Watcher::Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason)
{
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "config watcher: Shutdown requires coroutine context"));
    }
    if (auto valid = bbt::infra::detail::ValidateShutdownDeadline(
            deadline, "config watcher: Shutdown requires a finite deadline");
        !valid) {
        return valid;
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
        lk.unlock();
        auto waited = detail::WaitCloseSlice(impl->callback_signal, detail::NextCloseSlice(deadline));
        if (!waited) {
            return result<void>::err(std::move(waited).error());
        }
        lk.lock();
    }
}

bool Watcher::IsClosed() const noexcept
{
    auto* impl = m_impl.get();
    return impl == nullptr || impl->closed.load();
}

WatchStats Watcher::Stats() const noexcept
{
    std::lock_guard<std::mutex> lk(m_impl->gate);
    auto stats = m_impl->stats;
    stats.closed = m_impl->closed.load();
    stats.callback_inflight = m_impl->callback_inflight;
    return stats;
}

// clang-format off
}
// clang-format on
