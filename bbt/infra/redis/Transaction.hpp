/**
 * @file Transaction.hpp
 * @brief Exclusive transaction steps on one physical Redis Session.
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <memory>
#include <string>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/redis/Types.hpp>

namespace bbt::infra::redis {

class RedisSession;

/**
 * @brief 独占单个物理 RedisSession 的事务流程句柄（仅可移动），按序推进 WATCH/MULTI/入队与 EXEC/DISCARD。
 */
class RedisTransaction final {
public:
    RedisTransaction(const RedisTransaction&) = delete;
    RedisTransaction& operator=(const RedisTransaction&) = delete;

    /**
     * @brief 移动构造，转移事务状态所有权。
     */
    RedisTransaction(RedisTransaction&&) noexcept = default;

    /**
     * @brief 移动赋值，先关闭当前事务状态再接管目标所有权。
     */
    BBT_INFRA_API RedisTransaction& operator=(RedisTransaction&& other) noexcept;

    BBT_INFRA_API ~RedisTransaction() noexcept;

    /**
     * @brief 发送 WATCH 监视指定键以启用乐观锁。
     */
    BBT_INFRA_API bbt_co_async result<void> Watch(std::vector<std::string> keys, const CallOptions& options);

    /**
     * @brief 发送 MULTI 开启服务端事务块。
     */
    BBT_INFRA_API bbt_co_async result<void> Multi(const CallOptions& options);

    /**
     * @brief 在事务块内按序入队一条二进制安全命令。
     */
    BBT_INFRA_API bbt_co_async result<void> Queue(std::vector<std::string> args, const CallOptions& options);

    /**
     * Array replies own every item, including Redis Errors. Nil is a WATCH abort.
     */
    BBT_INFRA_API bbt_co_async result<RespValue> Exec(const CallOptions& options);

    /**
     * @brief 发送 DISCARD 放弃已入队命令并结束事务，释放底层 Session。
     */
    BBT_INFRA_API bbt_co_async result<void> Discard(const CallOptions& options);

    /**
     * Abandoning server-side transaction state retires the Session's connection.
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

private:
    friend class CoRedisCli;
    friend class RedisSession;
    struct State;
    enum class Step { Watch, Multi, Queue, Exec, Discard };

    explicit RedisTransaction(std::shared_ptr<State> state) noexcept;
    bbt_co_async static result<RespValue> Execute(
        std::shared_ptr<State> state,
        Step step,
        std::vector<std::string> args,
        CallOptions options);
    bbt_co_async result<void> ExecuteStatus(Step step, std::vector<std::string> args, CallOptions options);

    std::shared_ptr<State> state_;
};

// clang-format off
}
// clang-format on
