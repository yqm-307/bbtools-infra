/**
 * @brief 命名数据库句柄；集合接纳与资源生命周期由客户端负责。
 */
#pragma once

#include <memory>
#include <string>

#include <bbt/infra/Result.hpp>
#include <bbt/infra/mongo/Collection.hpp>

namespace bbt::infra::mongo {
class MongoClient;

/**
 * @brief 只保留名称和客户端引用，不独占资源。
 */
class Database final {
public:
    /**
     * @brief 本地创建集合句柄；客户端关闭后返回 Closed。
     */
    result<std::shared_ptr<Collection>> GetCollection(std::string name);

private:
    friend class MongoClient;
    Database(std::shared_ptr<MongoClient> client, std::string name);

    const std::shared_ptr<MongoClient> m_client;
    const std::string m_name;
};

// clang-format off
}
// clang-format on
