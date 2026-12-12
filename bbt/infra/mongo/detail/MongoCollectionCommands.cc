#include <bbt/infra/mongo/detail/MongoCollImpl.hpp>

#include <cmath>

#include <bsoncxx/builder/basic/array.hpp>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/v1/array/view.hpp>
#include <bsoncxx/v1/element/view.hpp>

namespace bbt::infra::mongo_detail {
namespace {

using bsoncxx::builder::basic::document;
using bsoncxx::builder::basic::kvp;
using bsoncxx::builder::basic::make_array;
using bsoncxx::builder::basic::make_document;

bool ValidName(const std::string& name)
{
    return !name.empty() && name.find('\0') == std::string::npos && name.size() <= mongo::kMongoLimitsMaxInputDocBytes;
}

result<void> AppendDocument(document& dst, const char* key, const mongo::Document& src)
{
    if (src.Bytes().empty())
        return result<void>::ok();
    if (src.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "mongo: option BSON exceeds limit"));
    auto view = ViewOf(src, key);
    if (!view)
        return result<void>::err(std::move(view).error());
    dst.append(kvp(bsoncxx::stdx::string_view{key}, bsoncxx::document::view{view.value()}));
    return result<void>::ok();
}

result<void> ValidateBulk(const std::vector<mongo::WriteModel>& models)
{
    using Kind = mongo::WriteModel::Kind;
    if (models.empty() || models.size() > mongo::kMongoLimitsMaxInsertDocs)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "mongo BulkWrite: invalid model count"));
    std::size_t bytes = 0;
    for (const auto& model : models) {
        switch (model.kind) {
        case Kind::InsertOne:
        case Kind::DeleteOne:
        case Kind::DeleteMany:
        case Kind::UpdateOne:
        case Kind::UpdateMany:
        case Kind::ReplaceOne:
            break;
        default:
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "mongo BulkWrite: unknown write model"));
        }
        const bool insert = model.kind == Kind::InsertOne;
        const bool erase = model.kind == Kind::DeleteOne || model.kind == Kind::DeleteMany;
        if ((!insert && model.filter.Bytes().empty()) || (!erase && model.document.Bytes().empty())
            || (insert && !model.filter.Bytes().empty()) || (erase && !model.document.Bytes().empty())
            || ((insert || erase) && model.upsert)
            || ((model.kind == Kind::UpdateMany || model.kind == Kind::DeleteMany) && IsEmptyBson(model.filter)))
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "mongo BulkWrite: invalid model arguments"));
        for (const auto* input : {&model.filter, &model.document}) {
            if (input->Bytes().size() > mongo::kMongoLimitsMaxInsertTotalBytes - bytes)
                return result<void>::err(MakeError(ErrorCode::InvalidArgument, "mongo BulkWrite: BSON exceeds limit"));
            bytes += input->Bytes().size();
        }
    }
    return result<void>::ok();
}

// clang-format off
}
// clang-format on

result<MongoOpOutcome> MongoCollImpl::SubmitCommand(
    MongoOp::Kind kind,
    mongo::Document command,
    const CallOptions& call)
{
    if (command.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes)
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::InvalidArgument, "mongo: command BSON exceeds limit"));
    if (!Accepting())
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo collection handle is closed"));
    return Runtime()->Submit(Target(), kind, std::move(command), {}, call);
}

bbt_co_async(result<mongo::DistinctResult>) MongoCollImpl::Distinct(
    std::string field,
    const mongo::Document& filter,
    const mongo::DistinctOptions& options,
    const CallOptions& call)
{
    return bbt_co_bind(
        [self = shared_from_this(), field = std::move(field), filter, options, call]()
            -> result<mongo::DistinctResult> {
            if (!ValidName(field))
                return result<mongo::DistinctResult>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo: invalid distinct field"));
            document command;
            command.append(kvp("distinct", self->Target().collection), kvp("key", field));
            auto valid = AppendDocument(command, "query", filter);
            if (!valid)
                return result<mongo::DistinctResult>::err(std::move(valid).error());
            valid = AppendDocument(command, "collation", options.collation);
            if (!valid)
                return result<mongo::DistinctResult>::err(std::move(valid).error());
            auto reply = self->SubmitCommand(
                MongoOp::Kind::RunCommand, DocOf(bsoncxx::v1::document::view{command.view()}), call);
            if (!reply)
                return result<mongo::DistinctResult>::err(std::move(reply).error());
            mongo::DistinctResult out;
            out.raw_reply = std::move(reply.value().raw_reply).value();
            const bsoncxx::v1::document::view raw{out.raw_reply.Bytes().data(), out.raw_reply.Bytes().size()};
            const auto values = raw["values"];
            if (!values || values.type_id() != bsoncxx::v1::types::id::k_array)
                return result<mongo::DistinctResult>::err(
                    MakeError(ErrorCode::ProtocolError, "mongo distinct: missing values array"));
            for (const auto& value : values.get_array().value)
                out.values.push_back(BsonOf(value.type_view()));
            return result<mongo::DistinctResult>::ok(std::move(out));
        });
}

bbt_co_async(result<mongo::WriteResult>) MongoCollImpl::BulkWrite(
    const std::vector<mongo::WriteModel>& models,
    const mongo::BulkWriteOptions& options,
    const CallOptions& call)
{
    return bbt_co_bind(
        [self = shared_from_this(), models = models, options, call]() mutable -> result<mongo::WriteResult> {
            auto valid = ValidateBulk(models);
            if (!valid)
                return result<mongo::WriteResult>::err(std::move(valid).error());
            if (!self->Accepting())
                return result<mongo::WriteResult>::err(
                    MakeError(ErrorCode::Closed, "mongo collection handle is closed"));
            auto reply = self->Runtime()->SubmitBulkWrite(self->Target(), std::move(models), options, call);
            if (!reply)
                return result<mongo::WriteResult>::err(std::move(reply).error());
            auto out = std::move(reply).value();
            return result<mongo::WriteResult>::ok(
                {out.acknowledged,
                 out.inserted,
                 out.matched,
                 out.modified,
                 out.deleted,
                 out.upserted,
                 std::move(out.inserted_ids),
                 std::move(out.upserted_ids),
                 std::move(out.raw_reply),
                 std::move(out.raw_replies)});
        });
}

bbt_co_async(result<mongo::CreateIndexResult>)
    MongoCollImpl::CreateIndex(const mongo::IndexModel& model, const CallOptions& call)
{
    return bbt_co_bind([self = shared_from_this(), model, call]() -> result<mongo::CreateIndexResult> {
        if (IsEmptyBson(model.keys) || model.keys.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes)
            return result<mongo::CreateIndexResult>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo: invalid index key pattern"));
        auto keys = ViewOf(model.keys, "index keys");
        if (!keys)
            return result<mongo::CreateIndexResult>::err(std::move(keys).error());
        const auto& options = model.options;
        std::string name;
        if (options.name) {
            name = *options.name;
        } else {
            using Id = bsoncxx::v1::types::id;
            for (const auto& key : keys.value()) {
                if (!name.empty())
                    name += '_';
                name.append(key.key().data(), key.key().size());
                name += '_';
                if (key.type_id() == Id::k_string) {
                    const auto type = key.get_string().value;
                    name.append(type.data(), type.size());
                } else if (key.type_id() == Id::k_int32) {
                    name += std::to_string(key.get_int32().value);
                } else if (key.type_id() == Id::k_int64) {
                    name += std::to_string(key.get_int64().value);
                } else if (key.type_id() == Id::k_double && std::abs(key.get_double().value) == 1.0) {
                    name += key.get_double().value < 0 ? "-1" : "1";
                } else {
                    return result<mongo::CreateIndexResult>::err(
                        MakeError(ErrorCode::InvalidArgument, "mongo: invalid index key type"));
                }
            }
        }
        if (!ValidName(name) || name == "*")
            return result<mongo::CreateIndexResult>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo: invalid index name"));
        document spec;
        spec.append(kvp("key", bsoncxx::document::view{keys.value()}), kvp("name", name));
        if (options.unique)
            spec.append(kvp("unique", *options.unique));
        if (options.sparse)
            spec.append(kvp("sparse", *options.sparse));
        if (options.expire_after_seconds)
            spec.append(kvp("expireAfterSeconds", static_cast<std::int64_t>(*options.expire_after_seconds)));
        if (options.default_language)
            spec.append(kvp("default_language", *options.default_language));
        if (options.language_override)
            spec.append(kvp("language_override", *options.language_override));
        auto valid = AppendDocument(spec, "partialFilterExpression", options.partial_filter_expression);
        if (!valid)
            return result<mongo::CreateIndexResult>::err(std::move(valid).error());
        valid = AppendDocument(spec, "weights", options.weights);
        if (!valid)
            return result<mongo::CreateIndexResult>::err(std::move(valid).error());
        const auto command =
            make_document(kvp("createIndexes", self->Target().collection), kvp("indexes", make_array(spec.view())));
        auto reply =
            self->SubmitCommand(MongoOp::Kind::RunCommand, DocOf(bsoncxx::v1::document::view{command.view()}), call);
        if (!reply)
            return result<mongo::CreateIndexResult>::err(std::move(reply).error());
        return result<mongo::CreateIndexResult>::ok({std::move(name), std::move(reply.value().raw_reply).value()});
    });
}

bbt_co_async(result<mongo::ListIndexesResult>) MongoCollImpl::ListIndexes(const CallOptions& call)
{
    return bbt_co_bind([self = shared_from_this(), call]() -> result<mongo::ListIndexesResult> {
        auto reply = self->SubmitCommand(MongoOp::Kind::ListIndexes, {}, call);
        if (!reply)
            return result<mongo::ListIndexesResult>::err(std::move(reply).error());
        std::vector<mongo::IndexInfo> indexes;
        for (auto& spec : reply.value().docs) {
            auto name = spec.Get<std::string>("name");
            if (!name)
                return result<mongo::ListIndexesResult>::err(
                    MakeError(ErrorCode::ProtocolError, "mongo listIndexes: missing name"));
            indexes.push_back({std::move(name).value(), std::move(spec)});
        }
        return result<mongo::ListIndexesResult>::ok({std::move(indexes), std::move(reply.value().raw_replies)});
    });
}

result<mongo::Document> MongoCollImpl::DropIndexByName(const std::string& name, const CallOptions& call)
{
    const auto command = make_document(kvp("dropIndexes", Target().collection), kvp("index", name));
    auto reply = SubmitCommand(MongoOp::Kind::RunCommand, DocOf(bsoncxx::v1::document::view{command.view()}), call);
    if (!reply)
        return result<mongo::Document>::err(std::move(reply).error());
    return result<mongo::Document>::ok(std::move(reply.value().raw_reply).value());
}

bbt_co_async(result<mongo::Document>) MongoCollImpl::DropIndex(std::string name, const CallOptions& call)
{
    return bbt_co_bind([self = shared_from_this(), name = std::move(name), call]() -> result<mongo::Document> {
        if (!ValidName(name) || name == "*")
            return result<mongo::Document>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo: invalid drop index name"));
        return self->DropIndexByName(name, call);
    });
}

bbt_co_async(result<mongo::Document>) MongoCollImpl::DropIndexes(const CallOptions& call)
{
    return bbt_co_bind([self = shared_from_this(), call] { return self->DropIndexByName("*", call); });
}

// clang-format off
}
// clang-format on
