/**
 * @brief Mongo 客户端及其资源生命周期。
 */
#pragma once

#include <memory>
#include <optional>
#include <string>

#include <bbt/infra/CloseOptions.hpp>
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
 * 封口整个层级。析构只执行 Immediate 关闭，不等待物理回收。
 */
class MongoClient final : public std::enable_shared_from_this<MongoClient> {
public:
    static result<std::shared_ptr<MongoClient>> Create(MongoClientOptions options);
    ~MongoClient();

    MongoClient(const MongoClient&) = delete;
    MongoClient& operator=(const MongoClient&) = delete;

    result<void> Start();

    /**
     * @brief 只校验名称和客户端状态，不发起网络操作。
     */
    result<std::shared_ptr<Database>> GetDatabase(std::string name);

    /**
     * @brief 创建 client 级 Session（必须经 bbt_co_await 消费）。
     *
     * 创建在某个 worker 上完成并固定 session 亲和；concern 校验失败为
     * InvalidArgument，owner 未启动/关闭按句柄接纳拒绝；后端不可达时
     * session 池申请按 server selection 超时上界返回 Unavailable。
     */
    bbt_co_async(result<std::shared_ptr<Session>>) StartSession(const SessionOptions& options, const CallOptions& call);

    /**
     * @brief 创建 client 级 change stream，事件覆盖所有数据库（必须经 bbt_co_await 消费）。
     */
    bbt_co_async(result<std::shared_ptr<ChangeStream>>)
        Watch(const ChangeStreamOptions& options, const CallOptions& call);

    /**
     * @brief 默认只做逻辑关闭；需要物理回收时显式指定 wait_release。
     */
    result<void> Close(const CloseOptions& options = {});
    bool IsClosed() const noexcept;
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
