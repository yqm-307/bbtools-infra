/**
 * @file RedisSubscription.hpp
 * @brief Move-only owner of an RESP3 channel subscription on one physical Session.
 */
#pragma once

#include <memory>
#include <string>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/NetworkTypes.hpp>
#include <bbt/infra/Result.hpp>
#include <bbt/infra/redis/RedisTypes.hpp>

namespace bbt::infra::redis {

class RedisSession;

class RedisSubscription final {
public:
    RedisSubscription(const RedisSubscription&) = delete;
    RedisSubscription& operator=(const RedisSubscription&) = delete;
    RedisSubscription(RedisSubscription&&) noexcept;
    RedisSubscription& operator=(RedisSubscription&&) noexcept;
    ~RedisSubscription() noexcept;

    /**
     * Read an owning Push (including attributes). Wait timeout is retryable; cancellation retires the stream.
     */
    bbt_co_async(result<RespValue>) NextPush(const CallOptions& options);

    /**
     * Run an ordinary command on the subscribed connection; interleaved Push is queued for NextPush.
     */
    bbt_co_async(result<RespValue>) Execute(std::vector<std::string> args, const CallOptions& options);

    /**
     * Release the Session only after all unsubscribe acks. Previously queued Push remains readable.
     */
    bbt_co_async(result<void>) Unsubscribe(const CallOptions& options);

    /**
     * Close without sending UNSUBSCRIBE. An unsettled subscription retires; Close clears queued Push.
     */
    result<void> Close(std::optional<Error> reason = std::nullopt);
    result<void> Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason = std::nullopt);

private:
    friend class RedisSession;
    explicit RedisSubscription(std::unique_ptr<RedisSession> session) noexcept;

    std::unique_ptr<RedisSession> session_;
};

// clang-format off
}
// clang-format on
