/**
 * 直接调用 Collection 和其他 Mongo 异步入口，均得到原生 result<T>。
 * bbt_co_await 是空标记，普通编译不检查它是否存在。
 * 只使用公开头与 -fsyntax-only，不链接、不需要后端。
 */
#include <type_traits>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/mongo/Collection.hpp>
#include <bbt/infra/mongo/Database.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/Session.hpp>

using namespace bbt::infra;

template <class Expected, class Actual> void ExpectNativeResult(const Actual&)
{
    static_assert(std::is_same_v<Actual, result<Expected>>);
}

bbt_co_async void Consume(
    mongo::MongoClient& client,
    mongo::Database& db,
    mongo::Collection& coll,
    const mongo::Document& doc,
    const CallOptions& options)
{
    auto found = bbt_co_await coll.FindOne(doc, options);
    auto inserted = bbt_co_await coll.InsertOne(doc, options);
    auto updated = bbt_co_await coll.UpdateOne(doc, doc, options);
    auto removed = bbt_co_await coll.DeleteOne(doc, options);
    ExpectNativeResult<std::optional<mongo::Document>>(found);
    ExpectNativeResult<mongo::WriteResult>(inserted);
    ExpectNativeResult<mongo::WriteResult>(updated);
    ExpectNativeResult<mongo::WriteResult>(removed);

    mongo::FindOptions fo;
    fo.limit = 10;
    const std::vector<mongo::Document> batch{doc};
    auto inserted_many = bbt_co_await coll.InsertMany(batch, options);
    auto page = bbt_co_await coll.FindAll(doc, fo, options);
    auto found_cursor = bbt_co_await coll.Find(doc, fo, options);
    ExpectNativeResult<std::shared_ptr<mongo::Cursor>>(found_cursor);
    auto aggregate_cursor = bbt_co_await coll.Aggregate({{doc}, 2}, options);
    ExpectNativeResult<std::shared_ptr<mongo::Cursor>>(aggregate_cursor);
    if (found_cursor) {
        auto first_batch = bbt_co_await found_cursor.value()->NextBatch({2}, options);
        ExpectNativeResult<mongo::CursorBatch>(first_batch);
        if (first_batch) {
            for (const auto& document : first_batch.value())
                (void)document;
        }
    }
    if (aggregate_cursor) {
        auto item = bbt_co_await aggregate_cursor.value()->Next({}, options);
        ExpectNativeResult<std::optional<mongo::Document>>(item);
        (void)aggregate_cursor.value()->Close();
    }
    auto updated_many = bbt_co_await coll.UpdateMany(doc, doc, options);
    auto removed_many = bbt_co_await coll.DeleteMany(doc, options);
    auto counted = bbt_co_await coll.CountDocuments(doc, options);
    ExpectNativeResult<mongo::WriteResult>(inserted_many);
    ExpectNativeResult<std::vector<mongo::Document>>(page);
    ExpectNativeResult<mongo::WriteResult>(updated_many);
    ExpectNativeResult<mongo::WriteResult>(removed_many);
    ExpectNativeResult<std::uint64_t>(counted);

    ExpectNativeResult<mongo::Document>(bbt_co_await db.RunCommand(doc, options));
    ExpectNativeResult<mongo::ListCollectionNamesResult>(bbt_co_await db.ListCollectionNames(options));
    ExpectNativeResult<mongo::Document>(bbt_co_await db.CreateCollection("items", options));
    ExpectNativeResult<mongo::Document>(bbt_co_await db.DropCollection("items", options));
    ExpectNativeResult<mongo::CreateIndexResult>(bbt_co_await coll.CreateIndex({doc, {}}, options));
    ExpectNativeResult<mongo::ListIndexesResult>(bbt_co_await coll.ListIndexes(options));
    ExpectNativeResult<mongo::Document>(bbt_co_await coll.DropIndex("item_1", options));
    ExpectNativeResult<mongo::Document>(bbt_co_await coll.DropIndexes(options));
    ExpectNativeResult<mongo::DistinctResult>(bbt_co_await coll.Distinct("item", doc, {}, options));
    ExpectNativeResult<mongo::WriteResult>(
        bbt_co_await coll.BulkWrite({{mongo::WriteModel::Kind::InsertOne, {}, doc}}, {}, options));

    auto session = bbt_co_await client.StartSession({}, options);
    ExpectNativeResult<std::shared_ptr<mongo::Session>>(session);
    if (session) {
        ExpectNativeResult<void>(bbt_co_await session.value()->StartTransaction({}, options));
        ExpectNativeResult<mongo::Document>(bbt_co_await session.value()->RunCommand("bbt", doc, options));
        auto committed = bbt_co_await session.value()->CommitTransaction(options);
        ExpectNativeResult<mongo::CommitResult>(committed);
        if (committed && committed.value().acknowledged) {
            ExpectNativeResult<void>(bbt_co_await session.value()->AbortTransaction(options));
        }
        (void)session.value()->Close();
    }
    auto cluster_stream = bbt_co_await client.Watch({}, options);
    auto database_stream = bbt_co_await db.Watch({}, options);
    auto collection_stream = bbt_co_await coll.Watch({}, options);
    ExpectNativeResult<std::shared_ptr<mongo::ChangeStream>>(collection_stream);
    if (collection_stream) {
        auto change = bbt_co_await collection_stream.value()->Next(options);
        ExpectNativeResult<mongo::ChangeEvent>(change);
        if (change && change.value().event)
            (void)change.value().resume_token;
        (void)collection_stream.value()->Close();
    }
    ExpectNativeResult<std::shared_ptr<mongo::ChangeStream>>(cluster_stream);
    ExpectNativeResult<std::shared_ptr<mongo::ChangeStream>>(database_stream);

    /**
     * BSON 入口是同步值操作，不需要 await。
     */
    auto built = mongo::Document::FromJson(R"({"a":1})");
    (void)built;
}
