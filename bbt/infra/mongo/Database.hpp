/**
 * @brief 命名数据库句柄；集合接纳与资源生命周期由客户端负责。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <memory>
#include <string>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/Collection.hpp>

namespace bbt::infra::mongo {
class MongoClient;

/**
 * @brief ListCollectionNames 的返回结果：集合与视图名称列表及完整命令回执。
 */
struct ListCollectionNamesResult {
    std::vector<std::string> names;

    /* 完整 listCollections 和后续 getMore 回复，按接收顺序。 */
    std::vector<Document> raw_replies;
};

/**
 * @brief 只保留名称和客户端引用，不独占资源。
 */
class Database final {
public:
    /**
     * @brief 本地创建集合句柄；客户端关闭后返回 Closed。
     */
    BBT_INFRA_API result<std::shared_ptr<Collection>> GetCollection(std::string name);

    /**
     * @brief 执行原始命令，返回完整、独立拥有的服务端回复。
     */
    BBT_INFRA_API bbt_co_async result<Document> RunCommand(const Document& command, const CallOptions& call);

    /**
     * @brief 跨批次收集集合与视图名称，保留完整命令回复。
     */
    BBT_INFRA_API bbt_co_async result<ListCollectionNamesResult> ListCollectionNames(const CallOptions& call);

    /**
     * @brief 在当前数据库显式创建集合，返回完整命令回复。
     */
    BBT_INFRA_API bbt_co_async result<Document> CreateCollection(std::string name, const CallOptions& call);

    /**
     * @brief 删除当前数据库中的命名集合，返回完整命令回复。
     */
    BBT_INFRA_API bbt_co_async result<Document> DropCollection(std::string name, const CallOptions& call);

    /**
     * @brief 创建 database 级 change stream，事件覆盖本数据库的全部集合。
     */
    BBT_INFRA_API bbt_co_async result<std::shared_ptr<ChangeStream>> Watch(
        const ChangeStreamOptions& options,
        const CallOptions& call);

private:
    friend class MongoClient;
    Database(std::shared_ptr<MongoClient> client, std::string name);

    const std::shared_ptr<MongoClient> m_client;
    const std::string m_name;
};

// clang-format off
}
// clang-format on
