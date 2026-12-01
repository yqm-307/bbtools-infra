/**
 * Mongo 新入口 async/await 正负编译门禁（与 tests/redis_net 同规约）：
 * - 正例：4 个 CRUD + 5 个多文档入口经 bbt_co_await 消费，必须可编译；
 * - 负例（-DBBT_NEGATIVE_ASYNC）：漏写 bbt_co_await、把 async 包装直接当
 * result 访问，必须编译失败（否则「标记」形同虚设）。
 * 只做 -fsyntax-only，不链接、不需要后端；包含面只有公开头，公开头出现的
 * coroutine 依赖是消费方本来就需要的（Async.hpp）。
 */
#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/mongo/Collection.hpp>
#include <bbt/infra/mongo/Database.hpp>

using namespace bbt::infra;

void Consume(mongo::Database& db, mongo::Collection& coll, const mongo::Document& doc, const CallOptions& options)
{
#ifdef BBT_NEGATIVE_ASYNC

    /**
     * 漏写 bbt_co_await：AsyncOperation 没有 result 的 value()，必须编译失败。
     */
    auto pending = coll.FindOne(doc, options);
    pending.value();
#else
    auto found = bbt_co_await coll.FindOne(doc, options);
    auto inserted = bbt_co_await coll.InsertOne(doc, options);
    auto updated = bbt_co_await coll.UpdateOne(doc, doc, options);
    auto removed = bbt_co_await coll.DeleteOne(doc, options);
    (void)found;
    (void)inserted;
    (void)updated;
    (void)removed;

    /**
     * 多文档数据面同走 bbt_co_async 标记。
     */
    mongo::FindOptions fo;
    fo.limit = 10;
    const std::vector<mongo::Document> batch{doc};
    auto inserted_many = bbt_co_await coll.InsertMany(batch, options);
    auto page = bbt_co_await coll.FindAll(doc, fo, options);
    auto found_cursor = bbt_co_await coll.Find(doc, fo, options);
    auto aggregate_cursor = bbt_co_await coll.Aggregate({{doc}, 2}, options);
    if (found_cursor) {
        auto first_batch = bbt_co_await found_cursor.value()->NextBatch({2}, options);
        if (first_batch) {
            for (const auto& document : first_batch.value())
                (void)document;
        }
    }
    if (aggregate_cursor) {
        auto item = bbt_co_await aggregate_cursor.value()->Next({}, options);
        (void)item;
        (void)aggregate_cursor.value()->Close();
    }
    auto updated_many = bbt_co_await coll.UpdateMany(doc, doc, options);
    auto removed_many = bbt_co_await coll.DeleteMany(doc, options);
    auto counted = bbt_co_await coll.CountDocuments(doc, options);
    (void)inserted_many;
    (void)page;
    (void)updated_many;
    (void)removed_many;
    (void)counted;

    (void)(bbt_co_await db.RunCommand(doc, options));
    (void)(bbt_co_await db.ListCollectionNames(options));
    (void)(bbt_co_await db.CreateCollection("items", options));
    (void)(bbt_co_await db.DropCollection("items", options));
    (void)(bbt_co_await coll.CreateIndex({doc, {}}, options));
    (void)(bbt_co_await coll.ListIndexes(options));
    (void)(bbt_co_await coll.DropIndex("item_1", options));
    (void)(bbt_co_await coll.DropIndexes(options));
    (void)(bbt_co_await coll.Distinct("item", doc, {}, options));
    (void)(bbt_co_await coll.BulkWrite({{mongo::WriteModel::Kind::InsertOne, {}, doc}}, {}, options));

    /**
     * BSON 入口是同步值操作，不需要 await。
     */
    auto built = mongo::Document::FromJson(R"({"a":1})");
    (void)built;
#endif
}
