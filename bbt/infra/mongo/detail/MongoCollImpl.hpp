/**
 * Mongo 集合命令提交与句柄接纳。
 */
#pragma once

#include <atomic>

#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>

#include <bbt/infra/mongo/detail/MongoRuntime.hpp>

namespace bbt::infra::mongo_detail {

/**
 * MongoCollImpl：集合句柄——携带 db/collection 目标值与 owner 共享
 * 指针，不持有 worker/队列/pool。句柄关闭只影响自身接纳与新命令
 * 前置校验；owner 的物理收口与在途 op 保活由 runtime 负责。
 */
class MongoCollImpl : public mongo::Collection, public std::enable_shared_from_this<MongoCollImpl> {
public:
    MongoCollImpl(std::shared_ptr<mongo::MongoClient> client, MongoTarget target);

    /**
     * 不拥有 worker/ops；析构前只做句柄级接纳封口（幂等）。
     */
    ~MongoCollImpl() override;

    bbt_co_async result<mongo::WriteResult> InsertOne(const mongo::Document& doc, const CallOptions& options) override;
    bbt_co_async result<std::optional<mongo::Document>> FindOne(
        const mongo::Document& filter,
        const CallOptions& options) override;
    bbt_co_async result<mongo::WriteResult> UpdateOne(
        const mongo::Document& filter,
        const mongo::Document& update,
        const CallOptions& options) override;
    bbt_co_async result<mongo::WriteResult> DeleteOne(
        const mongo::Document& filter,
        const CallOptions& options) override;

    bbt_co_async result<mongo::WriteResult> InsertMany(
        const std::vector<mongo::Document>& docs,
        const CallOptions& options) override;
    bbt_co_async result<std::shared_ptr<mongo::Cursor>> Find(
        const mongo::Document& filter,
        const mongo::FindOptions& find_options,
        const CallOptions& options) override;
    bbt_co_async result<mongo::WriteResult> UpdateMany(
        const mongo::Document& filter,
        const mongo::Document& update,
        const CallOptions& options) override;
    bbt_co_async result<mongo::WriteResult> DeleteMany(
        const mongo::Document& filter,
        const CallOptions& options) override;
    bbt_co_async result<std::uint64_t> CountDocuments(
        const mongo::Document& filter,
        const CallOptions& options) override;

    bbt_co_async result<mongo::DistinctResult> Distinct(
        std::string field,
        const mongo::Document& filter,
        const mongo::DistinctOptions& options,
        const CallOptions& call) override;
    bbt_co_async result<mongo::WriteResult> BulkWrite(
        const std::vector<mongo::WriteModel>& models,
        const mongo::BulkWriteOptions& options,
        const CallOptions& call) override;
    bbt_co_async result<mongo::CreateIndexResult> CreateIndex(
        const mongo::IndexModel& model,
        const CallOptions& call) override;
    bbt_co_async result<mongo::ListIndexesResult> ListIndexes(const CallOptions& call) override;
    bbt_co_async result<mongo::Document> DropIndex(std::string name, const CallOptions& call) override;
    bbt_co_async result<mongo::Document> DropIndexes(const CallOptions& call) override;

    bbt_co_async result<std::shared_ptr<mongo::Cursor>> Aggregate(
        const mongo::AggregateOptions& options,
        const CallOptions& call) override;
    bbt_co_async result<std::vector<mongo::Document>> FindAll(
        const mongo::Document& filter,
        const mongo::FindOptions& options,
        const CallOptions& call) override;

    bbt_co_async result<std::shared_ptr<mongo::ChangeStream>> Watch(
        const mongo::ChangeStreamOptions& options,
        const CallOptions& call) override;

    /**
     * 句柄关闭只做接纳门禁：封口后新命令前置校验返回 Closed；已提交的
     * 在途 op 已取得目标副本，物理收口归 runtime，句柄不等 owner drain。
     */
    void Close() noexcept override;

    bool IsClosed() const noexcept override { return m_closed.load(); }

    const MongoTarget& Target() const { return m_target; }

    std::shared_ptr<MongoRuntime> Runtime() const { return m_client->m_runtime; }

private:
    bbt_co_async result<MongoOpOutcome> SubmitCommand(
        MongoOp::Kind kind,
        mongo::Document command,
        const CallOptions& call);
    bbt_co_async result<mongo::Document> DropIndexByName(const std::string& name, const CallOptions& call);
    bbt_co_async result<std::shared_ptr<mongo::Cursor>> OpenCursor(
        std::shared_ptr<MongoCursorState> state,
        const CallOptions& call);
    const std::shared_ptr<mongo::MongoClient> m_client;
    const MongoTarget m_target;
    std::atomic<bool> m_closed{false};
};

// clang-format off
}
// clang-format on
