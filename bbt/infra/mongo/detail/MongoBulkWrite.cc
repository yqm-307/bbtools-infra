#include <bbt/infra/mongo/detail/MongoBulkWrite.hpp>
#include <bbt/infra/mongo/detail/MongoRuntime.hpp>

#include <algorithm>
#include <bsoncxx/builder/concatenate.hpp>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/oid.hpp>
#include <bsoncxx/v1/array/view.hpp>
#include <bsoncxx/v1/element/view.hpp>
#include <mongocxx/v1/bulk_write.hpp>
#include <mongocxx/v1/collection.hpp>

namespace bbt::infra::mongo_detail {
namespace {

std::optional<std::int64_t> ReadCount(const bsoncxx::v1::element::view& element)
{
    if (element && element.type_id() == bsoncxx::v1::types::id::k_int32)
        return element.get_int32().value;
    if (element && element.type_id() == bsoncxx::v1::types::id::k_int64)
        return element.get_int64().value;
    return std::nullopt;
}

// clang-format off
}
// clang-format on

void AddBulkErrorDetails(Error& error, bsoncxx::v1::document::view raw, const MongoOp& op)
{
    const auto set = [&error](const char* key, std::optional<std::int64_t> value) {
        const auto old = std::find_if(
            error.details.begin(), error.details.end(), [key](const auto& item) { return item.first == key; });
        if (old != error.details.end())
            error.details.erase(old);
        if (value)
            error.details.emplace_back(key, std::to_string(*value));
    };
    set("requested_count", op.WriteModels().size());
    set("inserted_count", ReadCount(raw["nInserted"]));
    set("matched_count", ReadCount(raw["nMatched"]));
    set("modified_count", ReadCount(raw["nModified"]));
    set("deleted_count", ReadCount(raw["nRemoved"]));
    set("upserted_count", ReadCount(raw["nUpserted"]));
    const auto errors = raw["writeErrors"];
    std::optional<std::int64_t> first;
    if (errors && errors.type_id() == bsoncxx::v1::types::id::k_array) {
        for (const auto& item : errors.get_array().value) {
            if (item.type_id() != bsoncxx::v1::types::id::k_document)
                continue;
            const auto index = ReadCount(item.get_document().value["index"]);
            if (index && (!first || *index < *first))
                first = index;
        }
    }
    set("failed_index", first);
    if (op.BulkOptions().ordered && first) {

        /**
         * 有序写在首个写错误停止；不能把修改的文档数当作已完成的操作数。
         */
        set("completed_count", first);
    } else if (std::all_of(op.WriteModels().begin(), op.WriteModels().end(), [](const auto& model) {
                   return model.kind == mongo::WriteModel::Kind::InsertOne;
               })) {
        set("completed_count", ReadCount(raw["nInserted"]));
    }
}

result<MongoOpOutcome> RunBulkWrite(mongocxx::v1::collection& coll, const MongoOp& op)
{
    using Bulk = mongocxx::v1::bulk_write;
    using Kind = mongo::WriteModel::Kind;
    using Value = bsoncxx::v1::document::value;
    Bulk::options options;
    options.ordered(op.BulkOptions().ordered);
    if (op.BulkOptions().bypass_document_validation)
        options.bypass_document_validation(*op.BulkOptions().bypass_document_validation);
    auto bulk = coll.create_bulk_write(options);
    MongoOpOutcome out;
    for (std::size_t i = 0; i < op.WriteModels().size(); ++i) {
        const auto& model = op.WriteModels()[i];
        if (model.kind == Kind::InsertOne) {
            auto view = ViewOf(model.document, "bulk insert document");
            if (!view)
                return result<MongoOpOutcome>::err(std::move(view).error());
            const auto id = view.value()["_id"];
            if (id) {
                out.inserted_ids.emplace(i, BsonOf(id.type_view()));
                bulk.append(Bulk::insert_one{Value{view.value()}});
            } else {
                using namespace bsoncxx::builder::basic;
                document doc;
                doc.append(
                    kvp("_id", bsoncxx::oid{}), bsoncxx::builder::concatenate(bsoncxx::document::view{view.value()}));
                const auto owned = bsoncxx::v1::document::view{doc.view()};
                out.inserted_ids.emplace(i, BsonOf(owned["_id"].type_view()));
                bulk.append(Bulk::insert_one{Value{owned}});
            }
            continue;
        }
        auto filter = ViewOf(model.filter, "bulk filter");
        if (!filter)
            return result<MongoOpOutcome>::err(std::move(filter).error());
        if (model.kind == Kind::DeleteOne) {
            bulk.append(Bulk::delete_one{Value{filter.value()}});
        } else if (model.kind == Kind::DeleteMany) {
            bulk.append(Bulk::delete_many{Value{filter.value()}});
        } else {
            auto doc = ViewOf(model.document, "bulk update or replacement");
            if (!doc)
                return result<MongoOpOutcome>::err(std::move(doc).error());
            if (model.kind == Kind::UpdateOne)
                bulk.append(Bulk::update_one{Value{filter.value()}, Value{doc.value()}}.upsert(model.upsert));
            else if (model.kind == Kind::UpdateMany)
                bulk.append(Bulk::update_many{Value{filter.value()}, Value{doc.value()}}.upsert(model.upsert));
            else
                bulk.append(Bulk::replace_one{Value{filter.value()}, Value{doc.value()}}.upsert(model.upsert));
        }
    }
    const auto reply = bulk.execute();
    if (!reply)
        return result<MongoOpOutcome>::ok({});
    out.acknowledged = true;
    out.inserted = reply->inserted_count();
    out.matched = reply->matched_count();
    out.modified = reply->modified_count();
    out.deleted = reply->deleted_count();
    out.upserted = reply->upserted_count();
    for (const auto& entry : reply->upserted_ids())
        out.upserted_ids.emplace(static_cast<std::size_t>(entry.first), BsonOf(entry.second));
    return result<MongoOpOutcome>::ok(std::move(out));
}

// clang-format off
}
// clang-format on
