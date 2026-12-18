#pragma once

#include <cstdint>
#include <memory>
#include <optional>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/infra/common/Result.hpp>

namespace bbt::coroutine::sync {
class CoWaiter;
}

namespace bbt::infra::detail {

/**
 * 关闭调用的执行域。
 */
enum class CloseWaitDomain {

    /**
     * 受管协程：必须用 CoWaiter 分片等待。
     */
    Co,

    /**
     * native 宿主：允许同一谓词的有界 native 等待。
     */
    NativeHost,

    /**
     * Processer 线程上但不在协程：不允许阻塞等待。
     */
    Invalid
};

CloseWaitDomain CurrentCloseWaitDomain() noexcept;

bool IsCurrentCoroutineCancelRequested() noexcept;
std::uint64_t CurrentRuntimeWorkerId() noexcept;

/**
 * 下一片等待的绝对时间点：`min(deadline, now + 50ms)`；无期限时固定 50ms。
 */
bbt::coroutine::Deadline NextCloseSlice(bbt::coroutine::Deadline deadline) noexcept;

/**
 * @brief 单次 Co 分片等待。
 *
 * `Completed`/`TimedOut` 用 bool 区分是否命中唤醒；`AlreadyWaiting` 表示同一
 * 单等待位另有等待者，本片让出 5ms 后按未命中处理，由调用方复查谓词。
 * 取消、非法域与登记失败如实映射为错误。
 */
result<bool> WaitCloseSlice(
    const std::shared_ptr<bbt::coroutine::sync::CoWaiter>& signal,
    bbt::coroutine::Deadline until);

result<void> ValidateShutdownDeadline(bbt::coroutine::Deadline deadline, const char* message);

/**
 * @brief 首个关闭原因：仅未提供原因时补模块默认 `Closed`。
 */
Error SettleCloseError(const std::optional<Error>& reason, const char* default_message);

// clang-format off
}
// clang-format on
