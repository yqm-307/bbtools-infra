#include <bbt/infra/common/detail/CloseWait.hpp>

#include <algorithm>
#include <chrono>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/Processer.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

namespace bbt::infra::detail {

CloseWaitDomain CurrentCloseWaitDomain() noexcept
{
    if (bbt::coroutine::IsInCoroutineContext()) {
        return CloseWaitDomain::Co;
    }
    if (bbt::coroutine::detail::Processer::TryGetLocalProcesser() == nullptr) {
        return CloseWaitDomain::NativeHost;
    }
    return CloseWaitDomain::Invalid;
}

bool IsCurrentCoroutineCancelRequested() noexcept
{
    const auto* current = g_bbt_tls_coroutine_co;
    return current && current->IsCancelRequested();
}

std::uint64_t CurrentRuntimeWorkerId() noexcept
{
    const auto local = bbt::coroutine::detail::Processer::TryGetLocalProcesser();
    return local ? local->GetId() : 0;
}

bbt::coroutine::Deadline NextCloseSlice(bbt::coroutine::Deadline deadline) noexcept
{
    const auto now = std::chrono::steady_clock::now();
    if (deadline == bbt::coroutine::Deadline::max()) {
        return now + std::chrono::milliseconds(50);
    }
    return std::min(deadline, now + std::chrono::milliseconds(50));
}

result<bool> WaitCloseSlice(
    const std::shared_ptr<bbt::coroutine::sync::CoWaiter>& signal,
    bbt::coroutine::Deadline until)
{
    using bbt::coroutine::WaitStatus;
    if (!signal) {
        return result<bool>::err(MakeError(ErrorCode::RuntimeUnavailable, "close wait signal missing"));
    }
    switch (signal->Wait({until})) {
    case WaitStatus::Completed:
        return result<bool>::ok(true);
    case WaitStatus::TimedOut:
        return result<bool>::ok(false);
    case WaitStatus::AlreadyWaiting:
        bbtco_sleep(5);
        return result<bool>::ok(false);
    case WaitStatus::Cancelled:
        return result<bool>::err(MakeError(ErrorCode::Cancelled, "close wait cancelled"));
    case WaitStatus::InvalidContext:
        return result<bool>::err(MakeError(ErrorCode::InvalidContext, "close wait requires coroutine context"));
    case WaitStatus::RuntimeUnavailable:
        return result<bool>::err(MakeError(ErrorCode::RuntimeUnavailable, "close wait unavailable"));
    }
    return result<bool>::err(MakeError(ErrorCode::RuntimeUnavailable, "close wait unavailable"));
}

result<void> ValidateShutdownDeadline(bbt::coroutine::Deadline deadline, const char* message)
{
    if (deadline == bbt::coroutine::Deadline::max())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, message));
    return result<void>::ok();
}

Error SettleCloseError(const std::optional<Error>& reason, const char* default_message)
{
    if (reason) {
        return *reason;
    }
    return MakeError(ErrorCode::Closed, default_message);
}

// clang-format off
}
// clang-format on
