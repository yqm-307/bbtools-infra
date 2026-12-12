#include <bbt/infra/mongo/detail/MongoCollImpl.hpp>
#include <bbt/infra/mongo/detail/MongoDetail.hpp>
#include <bbt/infra/mongo/detail/MongoSupport.hpp>
#include <bbt/infra/mongo/detail/MongoCursorState.hpp>

#include <bbt/infra/detail/CloseWait.hpp>

#include <limits>
#include <utility>

namespace bbt::infra::mongo_detail {

/**
 * MongoCollImpl
 */
namespace {

/**
 * 句柄命令公共路径：句柄接纳态校验（封口后不再收新命令）→ 目标集合由
 * 句柄携带进 op → runtime 提交。句柄关闭不取消在途 op：op 保留目标副本与 runtime，物理收口照常。
 */
result<MongoOpOutcome> CollSubmit(
    const std::shared_ptr<MongoCollImpl>& self,
    MongoOp::Kind kind,
    mongo::Document doc,
    mongo::Document update,
    const CallOptions& options,
    std::vector<mongo::Document> docs = {})
{
    if (!self->Accepting())
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo collection handle is closed"));
    return self->Runtime()->Submit(self->Target(), kind, std::move(doc), std::move(update), options, std::move(docs));
}

/**
 * 句柄命令执行体：句柄 shared_ptr 与参数副本在入口构造操作时就取得所有权，
 * 操作体执行前句柄已被保活（fire 后调用方丢弃句柄不再悬垂 shared_from_this）；
 * 零接纳校验先于 CollSubmit 的接纳检查，Submit 内部挂起，返回即终态。
 */

// clang-format off
}
// clang-format on

bbt_co_async(result<mongo::WriteResult>)
    MongoCollImpl::InsertOne(const mongo::Document& doc, const CallOptions& options)
{
    return bbt_co_bind([self = shared_from_this(), doc = doc, options]() mutable -> result<mongo::WriteResult> {
        if (doc.Bytes().empty())
            return result<mongo::WriteResult>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo InsertOne: empty document"));
        auto r = CollSubmit(self, MongoOp::Kind::InsertOne, std::move(doc), {}, options);
        if (!r)
            return result<mongo::WriteResult>::err(std::move(r).error());
        mongo::WriteResult out;
        out.acknowledged = r.value().acknowledged;
        out.inserted_count = r.value().inserted;
        out.inserted_ids = r.value().inserted_ids;
        out.raw_reply = r.value().raw_reply;
        return result<mongo::WriteResult>::ok(std::move(out));
    });
}

bbt_co_async(result<std::optional<mongo::Document>>)
    MongoCollImpl::FindOne(const mongo::Document& filter, const CallOptions& options)
{
    return bbt_co_bind(
        [self = shared_from_this(), filter = filter, options]() mutable -> result<std::optional<mongo::Document>> {
            if (filter.Bytes().empty())
                return result<std::optional<mongo::Document>>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo FindOne: empty filter"));
            auto r = CollSubmit(self, MongoOp::Kind::FindOne, std::move(filter), {}, options);
            if (!r)
                return result<std::optional<mongo::Document>>::err(std::move(r).error());
            return result<std::optional<mongo::Document>>::ok(std::move(r).value().doc);
        });
}

bbt_co_async(result<mongo::WriteResult>)
    MongoCollImpl::UpdateOne(const mongo::Document& filter, const mongo::Document& update, const CallOptions& options)
{
    return bbt_co_bind(
        [self = shared_from_this(), filter = filter, update = update, options]() mutable -> result<mongo::WriteResult> {
            if (filter.Bytes().empty())
                return result<mongo::WriteResult>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo UpdateOne: empty filter"));
            if (update.Bytes().empty())
                return result<mongo::WriteResult>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo UpdateOne: empty update"));
            auto r = CollSubmit(self, MongoOp::Kind::UpdateOne, std::move(filter), std::move(update), options);
            if (!r)
                return result<mongo::WriteResult>::err(std::move(r).error());
            mongo::WriteResult out;
            out.matched_count = r.value().matched;
            out.modified_count = r.value().modified;
            out.upserted_count = r.value().upserted;
            out.upserted_ids = r.value().upserted_ids;
            out.acknowledged = r.value().acknowledged;
            out.raw_reply = r.value().raw_reply;
            return result<mongo::WriteResult>::ok(out);
        });
}

bbt_co_async(result<mongo::WriteResult>)
    MongoCollImpl::DeleteOne(const mongo::Document& filter, const CallOptions& options)
{
    return bbt_co_bind([self = shared_from_this(), filter = filter, options]() mutable -> result<mongo::WriteResult> {
        if (filter.Bytes().empty())
            return result<mongo::WriteResult>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo DeleteOne: empty filter"));
        auto r = CollSubmit(self, MongoOp::Kind::DeleteOne, std::move(filter), {}, options);
        if (!r)
            return result<mongo::WriteResult>::err(std::move(r).error());
        mongo::WriteResult out;
        out.acknowledged = r.value().acknowledged;
        out.deleted_count = r.value().deleted;
        out.raw_reply = r.value().raw_reply;
        return result<mongo::WriteResult>::ok(std::move(out));
    });
}

/**
 * 多文档数据面
 */
bbt_co_async(result<mongo::WriteResult>)
    MongoCollImpl::InsertMany(const std::vector<mongo::Document>& docs, const CallOptions& options)
{
    return bbt_co_bind([self = shared_from_this(), docs = docs, options]() mutable -> result<mongo::WriteResult> {
        if (docs.empty())
            return result<mongo::WriteResult>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo InsertMany: empty docs"));
        if (docs.size() > mongo::kMongoLimitsMaxInsertDocs)
            return result<mongo::WriteResult>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo InsertMany: docs count exceeds limit"));
        std::size_t total = 0;
        for (const auto& d : docs) {
            if (d.Bytes().empty())
                return result<mongo::WriteResult>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo InsertMany: empty document in docs"));

            /**
             * checked-add：减法预算同时覆盖「单文档越界」与「累计溢出回绕」。
             */
            if (d.Bytes().size() > mongo::kMongoLimitsMaxInsertTotalBytes - total)
                return result<mongo::WriteResult>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo InsertMany: total bytes exceeds limit"));
            total += d.Bytes().size();
        }
        const auto requested_count = docs.size();
        auto r = CollSubmit(self, MongoOp::Kind::InsertMany, {}, {}, options, std::move(docs));
        if (!r) {
            Error e = std::move(r).error();

            /**
             * 部分成功的请求侧事实：requested_count 服务端回执里没有，
             * 由本层补齐；inserted_count/failed_index 来自服务端 raw reply。
             */
            e.details.emplace_back("requested_count", std::to_string(requested_count));
            return result<mongo::WriteResult>::err(std::move(e));
        }
        mongo::WriteResult out;
        out.acknowledged = r.value().acknowledged;
        out.inserted_count = r.value().inserted;
        out.inserted_ids = r.value().inserted_ids;
        out.raw_reply = r.value().raw_reply;
        return result<mongo::WriteResult>::ok(out);
    });
}

bbt_co_async(result<mongo::WriteResult>)
    MongoCollImpl::UpdateMany(const mongo::Document& filter, const mongo::Document& update, const CallOptions& options)
{
    return bbt_co_bind(
        [self = shared_from_this(), filter = filter, update = update, options]() mutable -> result<mongo::WriteResult> {
            /**
         * 空 filter（未初始化或 {}）一律拒绝：防止空谓词误改全集合；
         * 要全量更新须写显式匹配条件。
         */
            if (IsEmptyBson(filter))
                return result<mongo::WriteResult>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo UpdateMany: empty filter is not allowed"));
            if (update.Bytes().empty())
                return result<mongo::WriteResult>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo UpdateMany: empty update"));
            if (filter.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes
                || update.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes)
                return result<mongo::WriteResult>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo UpdateMany: input BSON exceeds limit"));
            auto r = CollSubmit(self, MongoOp::Kind::UpdateMany, std::move(filter), std::move(update), options);
            if (!r)
                return result<mongo::WriteResult>::err(std::move(r).error());
            mongo::WriteResult out;
            out.matched_count = r.value().matched;
            out.modified_count = r.value().modified;
            out.upserted_count = r.value().upserted;
            out.upserted_ids = r.value().upserted_ids;
            out.acknowledged = r.value().acknowledged;
            out.raw_reply = r.value().raw_reply;
            return result<mongo::WriteResult>::ok(out);
        });
}

bbt_co_async(result<mongo::WriteResult>)
    MongoCollImpl::DeleteMany(const mongo::Document& filter, const CallOptions& options)
{
    return bbt_co_bind([self = shared_from_this(), filter = filter, options]() mutable -> result<mongo::WriteResult> {
        if (IsEmptyBson(filter))
            return result<mongo::WriteResult>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo DeleteMany: empty filter is not allowed"));
        if (filter.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes)
            return result<mongo::WriteResult>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo DeleteMany: input BSON exceeds limit"));
        auto r = CollSubmit(self, MongoOp::Kind::DeleteMany, std::move(filter), {}, options);
        if (!r)
            return result<mongo::WriteResult>::err(std::move(r).error());
        mongo::WriteResult out;
        out.acknowledged = r.value().acknowledged;
        out.deleted_count = r.value().deleted;
        out.raw_reply = r.value().raw_reply;
        return result<mongo::WriteResult>::ok(std::move(out));
    });
}

bbt_co_async(result<std::uint64_t>)
    MongoCollImpl::CountDocuments(const mongo::Document& filter, const CallOptions& options)
{
    return bbt_co_bind([self = shared_from_this(), filter = filter, options]() mutable -> result<std::uint64_t> {
        /**
         * filter 空（未初始化或 {}）= 统计全集合，合法谓词。
         */
        if (filter.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes)
            return result<std::uint64_t>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo CountDocuments: input BSON exceeds limit"));
        auto r = CollSubmit(self, MongoOp::Kind::CountDocuments, std::move(filter), {}, options);
        if (!r)
            return result<std::uint64_t>::err(std::move(r).error());
        return result<std::uint64_t>::ok(static_cast<std::uint64_t>(r.value().counted < 0 ? 0 : r.value().counted));
    });
}

bbt_co_async(result<std::shared_ptr<mongo::Cursor>>)
    MongoCollImpl::Find(const mongo::Document& filter, const mongo::FindOptions& find_options, const CallOptions& call)
{
    return bbt_co_bind(
        [self = shared_from_this(), filter = filter, find_options = find_options, call]() mutable
            -> result<std::shared_ptr<mongo::Cursor>> {
            constexpr auto max_int64 = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
            if (find_options.skip > max_int64 || find_options.limit > max_int64)
                return result<std::shared_ptr<mongo::Cursor>>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo Find: skip or limit exceeds int64 range"));
            if (filter.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes
                || find_options.sort.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes
                || find_options.projection.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes)
                return result<std::shared_ptr<mongo::Cursor>>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo Find: input BSON exceeds limit"));
            auto state = std::make_shared<MongoCursorState>();
            state->filter = std::move(filter);
            state->find_options = std::move(find_options);
            return self->OpenCursor(std::move(state), call);
        });
}

bbt_co_async(result<std::shared_ptr<mongo::Cursor>>)
    MongoCollImpl::Aggregate(const mongo::AggregateOptions& aggregate_options, const CallOptions& call)
{
    return bbt_co_bind(
        [self = shared_from_this(),
         aggregate_options = aggregate_options,
         call]() mutable -> result<std::shared_ptr<mongo::Cursor>> {
            if (aggregate_options.batch_size > static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()))
                return result<std::shared_ptr<mongo::Cursor>>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo Aggregate: batch size exceeds int32 range"));
            if (aggregate_options.max_time
                && (aggregate_options.max_time->count() < 0
                    || *aggregate_options.max_time > mongo::kMongoLimitsMaxTimeout))
                return result<std::shared_ptr<mongo::Cursor>>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo Aggregate: invalid max_time"));
            const auto* hint_keys = std::get_if<mongo::Document>(&aggregate_options.hint);
            const auto* hint_name = std::get_if<std::string>(&aggregate_options.hint);
            if ((hint_keys && IsEmptyBson(*hint_keys))
                || (hint_name && (hint_name->empty() || hint_name->find('\0') != std::string::npos)))
                return result<std::shared_ptr<mongo::Cursor>>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo Aggregate: invalid hint"));
            const mongo::Document* const bson_options[] = {
                &aggregate_options.collation, &aggregate_options.let, hint_keys};
            for (const auto* option : bson_options) {
                if (option && option->Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes)
                    return result<std::shared_ptr<mongo::Cursor>>::err(
                        MakeError(ErrorCode::InvalidArgument, "mongo Aggregate: option BSON exceeds limit"));
            }
            if ((aggregate_options.comment && aggregate_options.comment->size() > mongo::kMongoLimitsMaxInputDocBytes)
                || (hint_name && hint_name->size() > mongo::kMongoLimitsMaxInputDocBytes))
                return result<std::shared_ptr<mongo::Cursor>>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo Aggregate: option string exceeds limit"));
            for (const auto& stage : aggregate_options.pipeline) {
                if (stage.Bytes().size() > mongo::kMongoLimitsMaxInputDocBytes)
                    return result<std::shared_ptr<mongo::Cursor>>::err(
                        MakeError(ErrorCode::InvalidArgument, "mongo Aggregate: stage BSON exceeds limit"));
            }
            auto state = std::make_shared<MongoCursorState>();
            state->aggregate = std::move(aggregate_options);
            return self->OpenCursor(std::move(state), call);
        });
}

result<std::shared_ptr<mongo::Cursor>> MongoCollImpl::OpenCursor(
    std::shared_ptr<MongoCursorState> state,
    const CallOptions& call)
{
    if (!Accepting())
        return result<std::shared_ptr<mongo::Cursor>>::err(
            MakeError(ErrorCode::Closed, "mongo collection handle is closed"));
    state->target = Target();
    auto runtime = Runtime();

    /* 取消可能先于 worker 发布；入队之前建立持有关闭责任的游标句柄。 */
    auto cursor = std::shared_ptr<mongo::Cursor>(new mongo::Cursor(m_client, runtime, state));
    auto created = runtime->SubmitCursor(state, MongoOp::Kind::CursorCreate, 0, call);
    if (!created)
        return result<std::shared_ptr<mongo::Cursor>>::err(std::move(created).error());
    return result<std::shared_ptr<mongo::Cursor>>::ok(std::move(cursor));
}

bbt_co_async(result<std::shared_ptr<mongo::ChangeStream>>)
    MongoCollImpl::Watch(const mongo::ChangeStreamOptions& options, const CallOptions& call)
{
    return bbt_co_bind([self = shared_from_this(), options, call]() -> result<std::shared_ptr<mongo::ChangeStream>> {
        if (!self->Accepting())
            return result<std::shared_ptr<mongo::ChangeStream>>::err(
                MakeError(ErrorCode::Closed, "mongo collection handle is closed"));
        auto runtime = self->Runtime();
        auto state = std::make_shared<MongoChangeStreamState>();
        state->target = self->Target();
        state->options = options;
        auto created = runtime->SubmitStream(state, MongoOp::Kind::StreamCreate, call);
        if (!created)
            return result<std::shared_ptr<mongo::ChangeStream>>::err(std::move(created).error());
        return result<std::shared_ptr<mongo::ChangeStream>>::ok(
            std::shared_ptr<mongo::ChangeStream>(new mongo::ChangeStream(self->m_client, runtime, std::move(state))));
    });
}

bbt_co_async(result<std::vector<mongo::Document>>) MongoCollImpl::FindAll(
    const mongo::Document& filter,
    const mongo::FindOptions& find_options,
    const CallOptions& call)
{
    return bbt_co_bind(
        [self = shared_from_this(), filter, find_options, call]() -> result<std::vector<mongo::Document>> {
            if (find_options.limit == 0 || find_options.limit > mongo::kMongoLimitsMaxFindLimit)
                return result<std::vector<mongo::Document>>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo FindAll: a bounded positive limit is required"));
            auto cursor = bbt_co_await self->Find(filter, find_options, call);
            if (!cursor)
                return result<std::vector<mongo::Document>>::err(std::move(cursor).error());
            std::vector<mongo::Document> documents;
            std::size_t bytes = 0;
            for (;;) {
                mongo::CursorOptions cursor_options;
                cursor_options.batch_size = find_options.limit - documents.size();
                auto batch = bbt_co_await cursor.value()->NextBatch(cursor_options, call);
                if (!batch)
                    return result<std::vector<mongo::Document>>::err(std::move(batch).error());
                for (auto& document : batch.value().documents) {
                    if (document.Bytes().size() > mongo::kMongoLimitsMaxFindResultBytes - bytes) {
                        auto error = MakeError(ErrorCode::RemoteError, "mongo: find result exceeds result-bytes cap");
                        error.domain_code = "result_too_large";
                        return result<std::vector<mongo::Document>>::err(std::move(error));
                    }
                    bytes += document.Bytes().size();
                    documents.push_back(std::move(document));
                }
                if (batch.value().exhausted || documents.size() == find_options.limit)
                    return result<std::vector<mongo::Document>>::ok(std::move(documents));
            }
        });
}

MongoCollImpl::MongoCollImpl(std::shared_ptr<mongo::MongoClient> client, MongoTarget target) :
    m_client(std::move(client)),
    m_target(std::move(target))
{
}

MongoCollImpl::~MongoCollImpl()
{
    (void)Close();
}

void MongoCollImpl::Close() noexcept
{
    m_close.BeginClose();
    m_close.MarkClosed();
}

// clang-format off
}
// clang-format on
