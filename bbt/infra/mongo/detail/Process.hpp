/**
 * 进程级驱动运行域：一个进程级 mongocxx::pool 注册表。
 * mongocxx::v1::instance 唯一实例 + 按生效 URI 划分的 pool 注册表
 * （上限 kMongoMaxPools）。client 经 MongoPoolLease 持有共享 pool；
 * lease 内 instance 成员先于 pool 声明，保证 pool 必然先于 instance
 * 销毁，不受注册表/静态对象析构顺序影响。
 *
 * 仅供 bbt/infra/mongo/detail/ 实现使用，允许出现 mongocxx 类型。
 */
#pragma once

#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <bsoncxx/v1/document/view.hpp>
#include <mongocxx/v1/instance.hpp>
#include <mongocxx/v1/pool.hpp>
#include <mongocxx/v1/uri.hpp>

#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/mongo/Bson.hpp>

namespace bbt::infra::mongo_detail {

/**
 * 进程内 distinct 生效 URI 数上限：防止注册表无界增长。
 */
inline constexpr std::size_t kMongoMaxPools = 8;

/**
 * @brief 仅在同步 driver 调用所在的 worker 上登记；池回调不持有任何 owner 或 op。
 */
class MongoReplyCapture {
public:
    enum class Kind { ListCollections, ListIndexes, BulkWrite, Cursor };

    explicit MongoReplyCapture(Kind kind) noexcept;
    ~MongoReplyCapture();
    MongoReplyCapture(const MongoReplyCapture&) = delete;
    MongoReplyCapture& operator=(const MongoReplyCapture&) = delete;

    static void Record(std::string_view command, bsoncxx::v1::document::view reply) noexcept;
    std::vector<mongo::Document> Take();

private:
    bool Matches(std::string_view command) const noexcept;

    Kind m_kind;
    MongoReplyCapture* m_previous;
    std::vector<mongo::Document> m_replies;
    std::size_t m_bytes = 0;
    std::exception_ptr m_error;
};

/**
 * pool lease：共享所有权的进程级 pool。成员顺序即析构顺序——
 * pool 先于 instance 释放，满足 mongoc 清理约束。
 */
class MongoPoolLease {
public:
    MongoPoolLease(std::shared_ptr<mongocxx::v1::instance> inst, mongocxx::v1::uri u);
    MongoPoolLease(const MongoPoolLease&) = delete;
    MongoPoolLease& operator=(const MongoPoolLease&) = delete;

    mongocxx::v1::pool::entry Acquire();

private:
    std::shared_ptr<mongocxx::v1::instance> instance;
    mongocxx::v1::pool pool;
};

/**
 * 取生效 URI 对应的进程级共享 pool：首个 client 建立 instance+pool，
 * 同 URI 后续 client 复用同一 lease；distinct URI 超过 kMongoMaxPools
 * 返回 InvalidArgument。URI 语法错误或 instance 冲突映射为相应 Error。
 */
result<std::shared_ptr<MongoPoolLease>> AcquireMongoPool(const std::string& effective_uri);

// clang-format off
}
// clang-format on
