#include <bbt/infra/mongo/Database.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/detail/MongoRuntime.hpp>

#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>

namespace bbt::infra::mongo {
namespace {

using bsoncxx::builder::basic::kvp;
using bsoncxx::builder::basic::make_document;
using mongo_detail::MongoOp;
using mongo_detail::MongoRuntime;

bbt_co_async result<Document> RunDatabaseCommand(
    const std::shared_ptr<MongoRuntime>& runtime,
    const std::string& database,
    Document command,
    const CallOptions& call)
{
    if (mongo_detail::IsEmptyBson(command) || command.Bytes().size() > kMongoLimitsMaxInputDocBytes)
        return result<Document>::err(MakeError(ErrorCode::InvalidArgument, "mongo: invalid command size"));
    auto reply = bbt_co_await runtime->Submit({database, {}}, MongoOp::Kind::RunCommand, std::move(command), {}, call);
    if (!reply)
        return result<Document>::err(std::move(reply).error());
    return result<Document>::ok(std::move(reply.value().raw_reply).value());
}

bbt_co_async result<Document> RunCollectionCommand(
    const std::shared_ptr<MongoRuntime>& runtime,
    const std::string& database,
    const char* verb,
    const std::string& collection,
    const CallOptions& call)
{
    if (collection.empty() || collection.find('\0') != std::string::npos
        || collection.size() > kMongoLimitsMaxInputDocBytes)
        return result<Document>::err(MakeError(ErrorCode::InvalidArgument, "invalid mongo collection name"));
    const auto command = make_document(kvp(bsoncxx::stdx::string_view{verb}, collection));
    return bbt_co_await RunDatabaseCommand(
        runtime, database, mongo_detail::DocOf(bsoncxx::v1::document::view{command.view()}), call);
}

// clang-format off
}
// clang-format on

bbt_co_async result<Document> Database::RunCommand(const Document& command, const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto client = m_client;
    const auto database = m_name;
    return bbt_co_await RunDatabaseCommand(client->m_runtime, database, command, call);
}

bbt_co_async result<Document> Database::CreateCollection(std::string name, const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto client = m_client;
    const auto database = m_name;
    return bbt_co_await RunCollectionCommand(client->m_runtime, database, "create", name, call);
}

bbt_co_async result<Document> Database::DropCollection(std::string name, const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto client = m_client;
    const auto database = m_name;
    return bbt_co_await RunCollectionCommand(client->m_runtime, database, "drop", name, call);
}

bbt_co_async result<ListCollectionNamesResult> Database::ListCollectionNames(const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto client = m_client;
    const auto database = m_name;
    auto reply = bbt_co_await client->m_runtime->Submit({database, {}}, MongoOp::Kind::ListCollections, {}, {}, call);
    if (!reply)
        return result<ListCollectionNamesResult>::err(std::move(reply).error());
    std::vector<std::string> names;
    names.reserve(reply.value().docs.size());
    for (const auto& item : reply.value().docs) {
        auto name = item.Get<std::string>("name");
        if (!name)
            return result<ListCollectionNamesResult>::err(
                MakeError(ErrorCode::ProtocolError, "mongo listCollections: missing name"));
        names.push_back(std::move(name).value());
    }
    return result<ListCollectionNamesResult>::ok({std::move(names), std::move(reply.value().raw_replies)});
}

bbt_co_async result<std::shared_ptr<ChangeStream>> Database::Watch(
    const ChangeStreamOptions& options,
    const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto client = m_client;
    const auto database = m_name;
    auto ready = client->m_runtime->CheckHandleAdmission();
    if (!ready)
        return result<std::shared_ptr<ChangeStream>>::err(std::move(ready).error());
    auto state = std::make_shared<mongo_detail::MongoChangeStreamState>();
    state->target = mongo_detail::MongoTarget{database, {}};
    state->options = options;
    auto outcome = bbt_co_await client->m_runtime->SubmitStream(state, MongoOp::Kind::StreamCreate, call);
    if (!outcome)
        return result<std::shared_ptr<ChangeStream>>::err(std::move(outcome).error());
    return result<std::shared_ptr<ChangeStream>>::ok(
        std::shared_ptr<ChangeStream>(new ChangeStream(client, client->m_runtime, std::move(state))));
}

// clang-format off
}
// clang-format on
