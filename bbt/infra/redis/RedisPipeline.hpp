/**
 * @file RedisPipeline.hpp
 * @brief Ordered commands submitted on one physical Redis session.
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/infra/CloseOptions.hpp>
#include <bbt/infra/NetworkTypes.hpp>
#include <bbt/infra/Result.hpp>
#include <bbt/infra/redis/RedisTypes.hpp>

namespace bbt::infra::redis {

struct RedisPipelineItem {
    enum class State { Reply, Error, Writing, Unknown, NotStarted };

    State state = State::NotStarted;
    std::optional<RespValue> reply;
    std::optional<Error> error;
    RequestPhase phase = RequestPhase::NotStarted;
    std::uint64_t transferred_bytes = 0;
};

struct RedisPipelineResult {
    std::vector<RedisPipelineItem> items;
    std::optional<Error> terminal_error;
};

namespace detail {
struct RedisPipelineState;
}

class RedisPipeline final {
public:
    RedisPipeline(const RedisPipeline&) = delete;
    RedisPipeline& operator=(const RedisPipeline&) = delete;
    RedisPipeline(RedisPipeline&&) noexcept = default;
    RedisPipeline& operator=(RedisPipeline&&) noexcept = default;
    ~RedisPipeline() noexcept;

    result<void> Append(std::vector<std::string> args);
    bbt_co_async(result<RedisPipelineResult>) Execute(const CallOptions& options);
    result<void> Close(const CloseOptions& options = {});

private:
    friend class RedisSession;

    explicit RedisPipeline(std::shared_ptr<detail::RedisPipelineState> state) noexcept
        : state_(std::move(state))
    {
    }

    std::shared_ptr<detail::RedisPipelineState> state_;
};

// clang-format off
}
// clang-format on
