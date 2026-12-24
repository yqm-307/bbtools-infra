/**
 * @file Subscription.hpp
 * @brief Move-only owner of an RESP3 channel subscription on one physical Session.
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <memory>
#include <string>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/redis/Types.hpp>

namespace bbt::infra::redis {

class RedisSession;

/**
 * @brief 独占单个物理 RedisSession 的 RESP3 频道订阅句柄（仅可移动）。
 */
class RedisSubscription final {
public:
    RedisSubscription(const RedisSubscription&) = delete;
    RedisSubscription& operator=(const RedisSubscription&) = delete;

    /**
     * @brief 移动构造，转移订阅及其底层 Session 所有权。
     */
    BBT_INFRA_API RedisSubscription(RedisSubscription&&) noexcept;

    /**
     * @brief 移动赋值，转移订阅及其底层 Session 所有权。
     */
    BBT_INFRA_API RedisSubscription& operator=(RedisSubscription&&) noexcept;

    BBT_INFRA_API ~RedisSubscription() noexcept;

    /**
     * Read an owning Push (including attributes). Wait timeout is retryable; cancellation retires the stream.
     */
    BBT_INFRA_API bbt_co_async result<RespValue> NextPush(const CallOptions& options);

    /**
     * Run an ordinary command on the subscribed connection; interleaved Push is queued for NextPush.
     */
    BBT_INFRA_API bbt_co_async result<RespValue> Execute(std::vector<std::string> args, const CallOptions& options);

    /**
     * Release the Session only after all unsubscribe acks. Previously queued Push remains readable.
     */
    BBT_INFRA_API bbt_co_async result<void> Unsubscribe(const CallOptions& options);

    /**
     * Close without sending UNSUBSCRIBE. An unsettled subscription retires; Close clears queued Push.
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * @brief 在协程域内于有限截止时间前排空并关闭订阅会话，成功后清空已排队的 Push。
     */
    BBT_INFRA_API result<void> Shutdown(bbt::co::Deadline deadline, std::optional<Error> reason = std::nullopt);

private:
    friend class RedisSession;
    explicit RedisSubscription(std::unique_ptr<RedisSession> session) noexcept;

    std::unique_ptr<RedisSession> session_;
};

// clang-format off
}
// clang-format on
