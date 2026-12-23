/**
 * @file Pipeline.hpp
 * @brief Ordered commands submitted on one physical Redis session.
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/redis/Types.hpp>

namespace bbt::infra::redis {

/**
 * @brief 流水线中单条命令的执行结果与阶段状态。
 */
struct RedisPipelineItem {

    /**
     * @brief 单条流水线命令的终态或中断状态。
     */
    enum class State { Reply, Error, Writing, Unknown, NotStarted };

    State state = State::NotStarted;
    std::optional<RespValue> reply;
    std::optional<Error> error;
    RequestPhase phase = RequestPhase::NotStarted;
    std::uint64_t transferred_bytes = 0;
};

/**
 * @brief 流水线批量执行的整体结果，按提交顺序包含各命令项及可选终结错误。
 */
struct RedisPipelineResult {
    std::vector<RedisPipelineItem> items;
    std::optional<Error> terminal_error;
};

namespace detail {
class RedisPipelineState;
}

/**
 * @brief 绑定到单个物理 RedisSession 的有序命令流水线（仅可移动，只可执行一次）。
 */
class RedisPipeline final {
public:
    RedisPipeline(const RedisPipeline&) = delete;
    RedisPipeline& operator=(const RedisPipeline&) = delete;

    /**
     * @brief 移动构造，转移未执行的流水线状态所有权。
     */
    RedisPipeline(RedisPipeline&&) noexcept = default;

    /**
     * @brief 移动赋值，转移未执行的流水线状态所有权。
     */
    RedisPipeline& operator=(RedisPipeline&&) noexcept = default;

    BBT_INFRA_API ~RedisPipeline() noexcept;

    /**
     * @brief 向尚未封口的流水线追加一条二进制安全命令。
     *
     * @param args 命令名及参数列表，不得为空且首项不得为空串。
     * @return 流水线已封口返回 Closed；命令为空返回 InvalidArgument。
     */
    BBT_INFRA_API result<void> Append(std::vector<std::string> args);

    /**
     * @brief 执行时封口并取走整批；只接纳一次。
     */
    BBT_INFRA_API bbt_co_async result<RedisPipelineResult> Execute(const CallOptions& options);

    /**
     * @brief 仅支持非等待 Immediate；丢弃未接纳的整批，不中断已接纳的操作。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

private:
    friend class RedisSession;

    explicit RedisPipeline(std::shared_ptr<detail::RedisPipelineState> state) noexcept :
        state_(std::move(state))
    {
    }

    std::shared_ptr<detail::RedisPipelineState> state_;
};

// clang-format off
}
// clang-format on
