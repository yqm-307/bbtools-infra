/**
 * @file Session.hpp
 * @brief Mongo client 级 Session 句柄与显式事务控制面。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <memory>
#include <optional>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/mongo/Concern.hpp>
#include <bbt/infra/mongo/Types.hpp>

namespace bbt::infra::mongo_detail {
class MongoRuntime;
struct MongoSessionState;
// clang-format off
}
// clang-format on

namespace bbt::infra::mongo {

class MongoClient;

/**
 * @brief Session 装配选项；空字段表示继承 driver/服务端默认。
 *
 * default_transaction 是 session 层的默认事务 concern：StartTransaction 未显式
 * 给出的字段从这里继承，仍缺的字段再取 client 默认（覆盖规则见 Concern.hpp）。
 */
struct SessionOptions {
    std::optional<bool> causal_consistency{};
    std::optional<bool> snapshot{};
    ConcernOptions default_transaction{};
};

/**
 * @brief 显式事务控制面的单次 begin 选项。
 *
 * concerns 覆盖 session 默认与 client 默认；max_commit_time 是服务端
 * maxCommitTimeMS 上界。不提供任何自动重试语义。
 */
struct TransactionOptions {
    ConcernOptions concerns{};
    std::optional<std::chrono::milliseconds> max_commit_time{};
};

/**
 * @brief commitTransaction 的确认回执。
 *
 * driver 接口不透出 commit 命令的原始回复；acknowledged 表示事务提交确认
 * （含空事务的本地确认）。失败时结果为 Error：commit 的
 * UnknownTransactionCommitResult / TransientTransactionError 标签在
 * Error.details 的 error_labels 中原样暴露，完整服务端错误在 raw payload。
 */
struct CommitResult {
    bool acknowledged = false;
};

/**
 * @brief 拥有逻辑会话 ID 与 server session lease 的句柄。
 *
 * driver session 与 pool entry 由 detail 状态固定在一个 worker 上
 * （session 亲和），begin/commit/abort 走同一 operation 管线投递到该 worker；
 * 业务不接触 lease。Close 幂等封口并请求固定 worker 释放 lease；owner Close
 * 也在 worker 收口路径上释放全部 session。析构只请求释放，不等待。
 *
 * 不提供 WithTransaction 自动重试：commit 失败的标签交调用方决策。
 */
class Session final {
public:
    BBT_INFRA_API ~Session();
    Session(const Session&) = delete;
    Session& operator=(const Session&) = delete;

    /**
     * @brief 开始事务；空事务（无操作）由服务端契约在 commit 时本地确认。
     */
    BBT_INFRA_API bbt_co_async result<void> StartTransaction(
        const TransactionOptions& options,
        const CallOptions& call);

    /**
     * @brief 在指定数据库执行 session 绑定的原始命令，返回完整、独立拥有的服务端回复。
     *
     * 这是事务内真实服务端操作的入口：事务内的第一条 session 命令携带
     * startTransaction=true，之后的 commit/abort 才真正到达服务端；本入口
     * 同样用于无事务的 causal-consistency 读取。命令空文档或超
     * kMongoLimitsMaxInputDocBytes 为 InvalidArgument。
     */
    BBT_INFRA_API bbt_co_async result<Document> RunCommand(
        std::string database,
        const Document& command,
        const CallOptions& call);

    /**
     * @brief 提交当前事务；标签与 raw 错误见 CommitResult 说明。
     */
    BBT_INFRA_API bbt_co_async result<CommitResult> CommitTransaction(const CallOptions& call);

    /**
     * @brief 中止当前事务；对未开始的事务返回 InvalidArgument（driver 状态机）。
     */
    BBT_INFRA_API bbt_co_async result<void> AbortTransaction(const CallOptions& call);

    /**
     * @brief 封口并请求固定 worker 释放 server session lease，不等待资源释放；reason 保留接口一致性，不改变已接纳操作的结果。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * @brief 只读查询本 Session 是否已封口。
     */
    BBT_INFRA_API bool IsClosed() const noexcept;

private:
    friend class MongoClient;
    Session(
        std::shared_ptr<MongoClient> client,
        std::shared_ptr<mongo_detail::MongoRuntime> runtime,
        std::shared_ptr<mongo_detail::MongoSessionState> state);
    std::shared_ptr<MongoClient> m_client;
    std::shared_ptr<mongo_detail::MongoRuntime> m_runtime;
    std::shared_ptr<mongo_detail::MongoSessionState> m_state;
};

// clang-format off
}
// clang-format on
