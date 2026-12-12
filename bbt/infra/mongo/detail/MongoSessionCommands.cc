#include <bbt/infra/mongo/detail/MongoSessionCommands.hpp>

#include <algorithm>
#include <string>
#include <utility>

#include <bsoncxx/builder/basic/array.hpp>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/v1/array/view.hpp>
#include <bsoncxx/v1/element/view.hpp>
#include <bsoncxx/v1/types/view.hpp>

#include <mongocxx/v1/client.hpp>
#include <mongocxx/v1/client_session.hpp>
#include <mongocxx/v1/collection.hpp>
#include <mongocxx/v1/database.hpp>
#include <mongocxx/v1/pipeline.hpp>
#include <mongocxx/v1/read_concern.hpp>
#include <mongocxx/v1/read_preference.hpp>
#include <mongocxx/v1/write_concern.hpp>

#include <bbt/infra/mongo/detail/MongoDetail.hpp>
#include <bbt/infra/mongo/detail/MongoRuntime.hpp>
#include <bbt/infra/mongo/detail/MongoProcess.hpp>

namespace bbt::infra::mongo_detail {
namespace {

mongocxx::v1::read_concern ToDriverReadConcern(const mongo::ReadConcern& concern)
{
    mongocxx::v1::read_concern out;
    using Level = mongocxx::v1::read_concern::level;
    switch (concern.level) {
    case mongo::ReadConcernLevel::Local:
        out.acknowledge_level(Level::k_local);
        break;
    case mongo::ReadConcernLevel::Available:
        out.acknowledge_level(Level::k_available);
        break;
    case mongo::ReadConcernLevel::Majority:
        out.acknowledge_level(Level::k_majority);
        break;
    case mongo::ReadConcernLevel::Linearizable:
        out.acknowledge_level(Level::k_linearizable);
        break;
    case mongo::ReadConcernLevel::Snapshot:
        out.acknowledge_level(Level::k_snapshot);
        break;
    }
    return out;
}

mongocxx::v1::write_concern ToDriverWriteConcern(const mongo::WriteConcern& concern)
{
    mongocxx::v1::write_concern out;
    if (concern.majority) {
        out.acknowledge_level(mongocxx::v1::write_concern::level::k_majority);
    } else if (concern.nodes) {

        /**
         * nodes 为 0 是 driver 契约里的 unacknowledged（w:0）。
         */
        out.nodes(static_cast<std::int32_t>(*concern.nodes));
    }
    if (concern.timeout)
        out.timeout(*concern.timeout);
    if (concern.journal)
        out.journal(*concern.journal);
    return out;
}

mongocxx::v1::read_preference ToDriverReadPreference(const mongo::ReadPreference& preference)
{
    mongocxx::v1::read_preference out;
    using Mode = mongocxx::v1::read_preference::read_mode;
    switch (preference.mode) {
    case mongo::ReadPreferenceMode::Primary:
        out.mode(Mode::k_primary);
        break;
    case mongo::ReadPreferenceMode::PrimaryPreferred:
        out.mode(Mode::k_primary_preferred);
        break;
    case mongo::ReadPreferenceMode::Secondary:
        out.mode(Mode::k_secondary);
        break;
    case mongo::ReadPreferenceMode::SecondaryPreferred:
        out.mode(Mode::k_secondary_preferred);
        break;
    case mongo::ReadPreferenceMode::Nearest:
        out.mode(Mode::k_nearest);
        break;
    }
    if (!preference.tags.empty()) {
        bsoncxx::builder::basic::array tags;
        for (const auto& tag : preference.tags)
            tags.append(bsoncxx::builder::basic::make_document(bsoncxx::builder::basic::kvp(tag.name, tag.value)));
        out.tags(bsoncxx::v1::array::view{tags.view().data(), tags.view().length()});
    }
    if (preference.max_staleness)
        out.max_staleness(*preference.max_staleness);
    return out;
}

void ApplyResolvedConcerns(mongocxx::v1::transaction_options& out, const mongo::ConcernOptions& resolved)
{
    if (resolved.read_concern)
        out.read_concern(ToDriverReadConcern(*resolved.read_concern));
    if (resolved.write_concern)
        out.write_concern(ToDriverWriteConcern(*resolved.write_concern));
    if (resolved.read_preference)
        out.read_preference(ToDriverReadPreference(*resolved.read_preference));
}

// clang-format off
}
// clang-format on

mongocxx::v1::transaction_options BuildTransactionOptions(
    const mongo::TransactionOptions& explicit_opts,
    const mongo::ConcernOptions& resolved)
{
    mongocxx::v1::transaction_options out;
    ApplyResolvedConcerns(out, resolved);
    if (explicit_opts.max_commit_time)
        out.max_commit_time_ms(*explicit_opts.max_commit_time);
    return out;
}

result<mongocxx::v1::change_stream::options> BuildChangeStreamOptions(const mongo::ChangeStreamOptions& options)
{
    auto make_value = [](const mongo::Document& doc, const char* what) -> result<bsoncxx::v1::document::value> {
        auto view = ViewOf(doc, what);
        if (!view)
            return result<bsoncxx::v1::document::value>::err(std::move(view).error());
        return result<bsoncxx::v1::document::value>::ok(bsoncxx::v1::document::value{view.value()});
    };

    mongocxx::v1::change_stream::options out;
    if (options.batch_size)
        out.batch_size(static_cast<std::int32_t>(options.batch_size));
    if (options.max_await_time)
        out.max_await_time(*options.max_await_time);
    if (options.full_document)
        out.full_document(*options.full_document);
    if (options.full_document_before_change)
        out.full_document_before_change(*options.full_document_before_change);
    if (!options.resume_after.Bytes().empty()) {
        auto value = make_value(options.resume_after, "change stream resume_after");
        if (!value)
            return result<mongocxx::v1::change_stream::options>::err(std::move(value).error());
        out.resume_after(std::move(value).value());
    }
    if (!options.start_after.Bytes().empty()) {
        auto value = make_value(options.start_after, "change stream start_after");
        if (!value)
            return result<mongocxx::v1::change_stream::options>::err(std::move(value).error());
        out.start_after(std::move(value).value());
    }
    if (!options.collation.Bytes().empty()) {
        auto value = make_value(options.collation, "change stream collation");
        if (!value)
            return result<mongocxx::v1::change_stream::options>::err(std::move(value).error());
        out.collation(std::move(value).value());
    }
    return result<mongocxx::v1::change_stream::options>::ok(std::move(out));
}

result<MongoOpOutcome> RunSessionCall(
    MongoOp& op,
    MongoRuntime& runtime,
    MongoPoolLease& pool,
    WorkerSessions& sessions,
    std::size_t worker_index)
{
    auto& state = *op.GetSession();
    MongoOpOutcome out;
    if (op.GetKind() == MongoOp::Kind::SessionCreate) {
        if (state.closed.load())
            return result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo session is closed"));

        /**
         * 先登记，保证创建失败或调用方取消时仍由本 worker 释放资源。
         */
        sessions.push_front(op.GetSession());
        state.worker_affinity = worker_index;
        mongocxx::v1::client_session::options opts;
        if (state.options.causal_consistency)
            opts.causal_consistency(*state.options.causal_consistency);
        if (state.options.snapshot)
            opts.snapshot(*state.options.snapshot);

        /**
         * session 默认事务 concern：session 层显式字段 > client 默认；
         * per-call 层在 StartTransaction 的 BuildTransactionOptions 再合成。
         */
        const auto resolved_default =
            ResolveConcernPrecedence(state.options.default_transaction, runtime.Config().concerns);
        opts.default_transaction_opts(BuildTransactionOptions(mongo::TransactionOptions{}, resolved_default));
        state.lease.emplace(pool.Acquire());
        state.session.emplace((*state.lease)->start_session(opts));
        return result<MongoOpOutcome>::ok(std::move(out));
    }
    if (state.closed.load())
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo session is closed"));
    if (!state.session)
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::InternalError, "mongo session is not created"));

    switch (op.GetKind()) {
    case MongoOp::Kind::SessionStartTransaction: {

        /**
         * 覆盖规则合成：StartTransaction 显式字段 > session 默认事务 > client 默认。
         */
        const auto resolved = ResolveConcernPrecedence(
            op.GetTransactionOptions().concerns,
            ResolveConcernPrecedence(state.options.default_transaction, runtime.Config().concerns));
        state.session->start_transaction(BuildTransactionOptions(op.GetTransactionOptions(), resolved));
        return result<MongoOpOutcome>::ok(std::move(out));
    }
    case MongoOp::Kind::SessionRunCommand: {
        auto view = ViewOf(op.GetDocument(), "command");
        if (!view)
            return result<MongoOpOutcome>::err(std::move(view).error());
        auto reply = (*state.lease)[op.GetTarget().database].run_command(*state.session, view.value());
        out.raw_reply = DocOf(reply.view());
        return result<MongoOpOutcome>::ok(std::move(out));
    }
    case MongoOp::Kind::SessionCommit: {
        state.session->commit_transaction();
        out.acknowledged = true;
        return result<MongoOpOutcome>::ok(std::move(out));
    }
    case MongoOp::Kind::SessionAbort: {
        state.session->abort_transaction();
        return result<MongoOpOutcome>::ok(std::move(out));
    }
    default:
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::InternalError, "mongo: session op dispatch error"));
    }
}

result<MongoOpOutcome> RunStreamCall(
    MongoOp& op,
    MongoRuntime& runtime,
    MongoPoolLease& pool,
    WorkerStreams& streams,
    std::size_t worker_index)
{
    (void)runtime;
    auto& state = *op.GetStream();
    MongoOpOutcome out;
    if (op.GetKind() == MongoOp::Kind::StreamCreate) {
        if (state.closed.load())
            return result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo change stream is closed"));

        /**
         * 先登记，保证创建失败或调用方取消时仍由本 worker 释放资源。
         */
        streams.push_front(op.GetStream());
        state.worker_affinity = worker_index;
        mongocxx::v1::pipeline pipeline;
        for (const auto& stage : state.options.pipeline) {
            auto view = ViewOf(stage, "change stream pipeline stage");
            if (!view)
                return result<MongoOpOutcome>::err(std::move(view).error());
            pipeline.append_stage(view.value());
        }
        const auto opts = BuildChangeStreamOptions(state.options);
        if (!opts)
            return result<MongoOpOutcome>::err(std::move(opts).error());
        state.lease.emplace(pool.Acquire());
        const auto& target = op.GetTarget();
        const auto& driver_opts = opts.value();
        if (target.database.empty()) {
            state.stream = std::make_unique<mongocxx::v1::change_stream>((*state.lease)->watch(pipeline, driver_opts));
        } else if (target.collection.empty()) {
            state.stream = std::make_unique<mongocxx::v1::change_stream>(
                (*state.lease)[target.database].watch(pipeline, driver_opts));
        } else {
            state.stream = std::make_unique<mongocxx::v1::change_stream>(
                (*state.lease)[target.database].collection(target.collection).watch(pipeline, driver_opts));
        }
        return result<MongoOpOutcome>::ok(std::move(out));
    }
    if (state.closed.load())
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::Closed, "mongo change stream is closed"));
    if (!state.stream)
        return result<MongoOpOutcome>::err(MakeError(ErrorCode::InternalError, "mongo change stream is not created"));

    /*
     * 单次 try_next：一轮等待内暂无事件返回空 event；change stream 不表达
     * 耗尽。resume token 在 worker 线程完成整字节 owning 拷贝，不借用 driver
     * 存储。
     */
    auto event = state.stream->try_next();
    if (event)
        out.doc = DocOf(*event);
    auto token = state.stream->get_resume_token();
    if (token)
        out.resume_token = BsonOf(bsoncxx::v1::types::view{bsoncxx::v1::types::b_document{*token}});
    return result<MongoOpOutcome>::ok(std::move(out));
}

void AddTransactionErrorDetails(Error& error, bsoncxx::v1::document::view raw)
{
    const auto labels = raw["errorLabels"];
    if (!labels || labels.type_id() != bsoncxx::v1::types::id::k_array)
        return;
    std::string joined;
    for (const auto& item : labels.get_array().value) {
        if (item.type_id() != bsoncxx::v1::types::id::k_string)
            continue;
        const auto text = item.get_string().value;

        /**
         * details 值受契约字节上限约束：超限截断而不是丢弃整个标签列表。
         */
        if (joined.size() + text.size() + 1 > kMaxValueBytes)
            break;
        if (!joined.empty())
            joined.push_back(',');
        joined.append(text.data(), text.size());
    }
    if (joined.empty())
        return;
    const auto old = std::find_if(
        error.details.begin(), error.details.end(), [](const auto& item) { return item.first == "error_labels"; });
    if (old != error.details.end())
        error.details.erase(old);
    error.details.emplace_back("error_labels", std::move(joined));
}

// clang-format off
}
// clang-format on
