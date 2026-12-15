/**
 * @brief Mongo 客户端及其资源生命周期。
 */
#pragma once

#include <memory>
#include <optional>
#include <string>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/Database.hpp>
#include <bbt/infra/mongo/MongoTypes.hpp>
#include <bbt/infra/mongo/Session.hpp>

namespace bbt::infra::mongo_detail {
class MongoCollImpl;
class MongoRuntime;
// clang-format off
}
// clang-format on

namespace bbt::infra::mongo {

/**
 * @brief 一个客户端拥有一个执行域，所有库和集合句柄共享其接纳与关闭状态。
 *
 * Create 只校验配置；Start 成功后才接受新句柄。句柄保活客户端，显式 Close
 * 封口整个层级。析构只封口，不等待 worker 退出。
 */
class MongoClient final : public std::enable_shared_from_this<MongoClient> {
public:
    /**
     * @brief 校验配置并装配客户端实例；不启动 worker、不发起网络连接。
     *
     * @param options 连接 URI、池限额与超时配置
     * @return 成功返回客户端实例；配置非法或对象信息初始化失败时返回错误
     */
    static result<std::shared_ptr<MongoClient>> Create(MongoClientOptions options);
    ~MongoClient();

    MongoClient(const MongoClient&) = delete;
    MongoClient& operator=(const MongoClient&) = delete;

    /**
     * @brief 启动客户端内部执行域与 worker；成功后才接受数据库与集合句柄。
     *
     * @return 已启动、已关闭或启动失败时返回错误
     */
    result<void> Start();

    /**
     * @brief 只校验名称和客户端状态，不发起网络操作。
     */
    result<std::shared_ptr<Database>> GetDatabase(std::string name);

    /**
     * @brief 创建 client 级 Session（调用前标记 bbt_co_await）。
     *
     * 创建在某个 worker 上完成并固定 session 亲和；concern 校验失败为
     * InvalidArgument，owner 未启动/关闭按句柄接纳拒绝；后端不可达时
     * session 池申请按 server selection 超时上界返回 Unavailable。
     */
    bbt_co_async result<std::shared_ptr<Session>> StartSession(const SessionOptions& options, const CallOptions& call);

    /**
     * @brief 创建 client 级 change stream，事件覆盖所有数据库（调用前标记 bbt_co_await）。
     */
    bbt_co_async result<std::shared_ptr<ChangeStream>> Watch(
        const ChangeStreamOptions& options,
        const CallOptions& call);

    /**
     * 立即封口并通知自有 worker 收尾，不等待 worker 或驱动调用退出。
     */
    result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * 封口并等待 native finalizer 完成 worker join 与 lease 归还，直到有限绝对期限。
     * 协程只等待完成信号；并发 Close 不打断此等待，首因固定。
     */
    result<void> Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason = std::nullopt);

    /**
     * @brief 只读查询客户端是否已逻辑封口。
     */
    bool IsClosed() const noexcept;

    /**
     * @brief 返回首个发布的关闭原因；尚未关闭时为空。
     */
    std::optional<Error> CloseReason() const noexcept;

private:
    friend class Database;
    friend class mongo_detail::MongoCollImpl;
    friend class mongo_detail::MongoRuntime;

    explicit MongoClient(std::shared_ptr<mongo_detail::MongoRuntime> runtime);

    const std::shared_ptr<mongo_detail::MongoRuntime> m_runtime;
};

// clang-format off
}
// clang-format on
