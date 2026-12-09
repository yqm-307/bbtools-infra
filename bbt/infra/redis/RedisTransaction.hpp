/**
 * @file RedisTransaction.hpp
 * @brief Exclusive transaction steps on one physical Redis Session.
 */
#pragma once

#include <memory>
#include <string>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/CloseOptions.hpp>
#include <bbt/infra/NetworkTypes.hpp>
#include <bbt/infra/Result.hpp>
#include <bbt/infra/redis/RedisTypes.hpp>

namespace bbt::infra::redis {

class RedisSession;

class RedisTransaction final {
public:
    RedisTransaction(const RedisTransaction&) = delete;
    RedisTransaction& operator=(const RedisTransaction&) = delete;
    RedisTransaction(RedisTransaction&&) noexcept = default;
    RedisTransaction& operator=(RedisTransaction&& other) noexcept;
    ~RedisTransaction() noexcept;

    bbt_co_async(result<void>) Watch(std::vector<std::string> keys, const CallOptions& options);
    bbt_co_async(result<void>) Multi(const CallOptions& options);
    bbt_co_async(result<void>) Queue(std::vector<std::string> args, const CallOptions& options);

    /**
     * Array replies own every item, including Redis Errors. Nil is a WATCH abort.
     */
    bbt_co_async(result<RespValue>) Exec(const CallOptions& options);
    bbt_co_async(result<void>) Discard(const CallOptions& options);

    /**
     * Abandoning server-side transaction state retires the Session's connection.
     */
    result<void> Close(const CloseOptions& options = {});

private:
    friend class CoRedisCli;
    friend class RedisSession;
    struct State;
    enum class Step { Watch, Multi, Queue, Exec, Discard };

    explicit RedisTransaction(std::shared_ptr<State> state) noexcept;
    static bbt_co_async(result<RespValue>)
        Execute(std::shared_ptr<State> state, Step step, std::vector<std::string> args, CallOptions options);
    bbt_co_async(result<void>) ExecuteStatus(Step step, std::vector<std::string> args, CallOptions options);

    std::shared_ptr<State> state_;
};

// clang-format off
}
// clang-format on
