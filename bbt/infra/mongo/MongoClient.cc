#include <bbt/infra/mongo/MongoClient.hpp>

#include <utility>

#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/Session.hpp>
#include <bbt/infra/mongo/detail/MongoChangeStreamState.hpp>
#include <bbt/infra/mongo/detail/MongoCollImpl.hpp>
#include <bbt/infra/mongo/detail/MongoSessionState.hpp>

namespace bbt::infra::mongo {

result<std::shared_ptr<MongoClient>> MongoClient::Create(MongoClientOptions options)
{
    auto valid = ValidateMongoClientOptions(options);
    if (!valid)
        return result<std::shared_ptr<MongoClient>>::err(std::move(valid).error());
    auto info = mongo_detail::NewObjectInfo("infra.mongo_rt");
    if (!info)
        return result<std::shared_ptr<MongoClient>>::err(std::move(info).error());
    auto runtime = mongo_detail::MongoRuntime::Create(std::move(options), std::move(info).value());
    return result<std::shared_ptr<MongoClient>>::ok(std::shared_ptr<MongoClient>(new MongoClient(std::move(runtime))));
}

MongoClient::MongoClient(std::shared_ptr<mongo_detail::MongoRuntime> runtime) :
    m_runtime(std::move(runtime))
{
}

MongoClient::~MongoClient()
{
    (void)Close();
}

result<void> MongoClient::Start()
{
    return m_runtime->Start();
}

result<std::shared_ptr<Database>> MongoClient::GetDatabase(std::string name)
{
    if (name.empty() || name.find('\0') != std::string::npos)
        return result<std::shared_ptr<Database>>::err(
            MakeError(ErrorCode::InvalidArgument, "invalid mongo database name"));
    auto ready = m_runtime->CheckHandleAdmission();
    if (!ready)
        return result<std::shared_ptr<Database>>::err(std::move(ready).error());
    return result<std::shared_ptr<Database>>::ok(
        std::shared_ptr<Database>(new Database(shared_from_this(), std::move(name))));
}

result<void> MongoClient::Close(std::optional<Error> reason)
{
    return m_runtime->Close(std::move(reason));
}

result<void> MongoClient::Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason)
{
    return m_runtime->Shutdown(deadline, std::move(reason));
}

bool MongoClient::IsClosed() const noexcept
{
    return m_runtime->IsClosed();
}

std::optional<Error> MongoClient::CloseReason() const noexcept
{
    return m_runtime->CloseReason();
}

MongoStats MongoClient::Stats() const noexcept
{
    return m_runtime->Stats();
}

Database::Database(std::shared_ptr<MongoClient> client, std::string name) :
    m_client(std::move(client)),
    m_name(std::move(name))
{
}

result<std::shared_ptr<Collection>> Database::GetCollection(std::string name)
{
    if (name.empty() || name.find('\0') != std::string::npos)
        return result<std::shared_ptr<Collection>>::err(
            MakeError(ErrorCode::InvalidArgument, "invalid mongo collection name"));
    auto ready = m_client->m_runtime->CheckHandleAdmission();
    if (!ready)
        return result<std::shared_ptr<Collection>>::err(std::move(ready).error());
    return result<std::shared_ptr<Collection>>::ok(
        std::make_shared<mongo_detail::MongoCollImpl>(m_client, mongo_detail::MongoTarget{m_name, std::move(name)}));
}

bbt_co_async result<std::shared_ptr<Session>> MongoClient::StartSession(
    const SessionOptions& options,
    const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    auto client = shared_from_this();
    auto valid = ValidateConcernOptions(options.default_transaction);
    if (!valid)
        return result<std::shared_ptr<Session>>::err(std::move(valid).error());
    auto ready = client->m_runtime->CheckHandleAdmission();
    if (!ready)
        return result<std::shared_ptr<Session>>::err(std::move(ready).error());
    auto state = std::make_shared<mongo_detail::MongoSessionState>();
    state->options = options;
    auto outcome =
        bbt_co_await client->m_runtime->SubmitSession(state, mongo_detail::MongoOp::Kind::SessionCreate, {}, call);
    if (!outcome) {

        /**
         * 创建失败时 worker 已封口并释放该状态；错误原样上抛。
         */
        return result<std::shared_ptr<Session>>::err(std::move(outcome).error());
    }
    return result<std::shared_ptr<Session>>::ok(
        std::shared_ptr<Session>(new Session(client, client->m_runtime, std::move(state))));
}

bbt_co_async result<std::shared_ptr<ChangeStream>> MongoClient::Watch(
    const ChangeStreamOptions& options,
    const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    auto client = shared_from_this();
    auto ready = client->m_runtime->CheckHandleAdmission();
    if (!ready)
        return result<std::shared_ptr<ChangeStream>>::err(std::move(ready).error());
    auto state = std::make_shared<mongo_detail::MongoChangeStreamState>();
    state->target = mongo_detail::MongoTarget{};
    state->options = options;
    auto outcome = bbt_co_await client->m_runtime->SubmitStream(state, mongo_detail::MongoOp::Kind::StreamCreate, call);
    if (!outcome)
        return result<std::shared_ptr<ChangeStream>>::err(std::move(outcome).error());
    return result<std::shared_ptr<ChangeStream>>::ok(
        std::shared_ptr<ChangeStream>(new ChangeStream(client, client->m_runtime, std::move(state))));
}

// clang-format off
}
// clang-format on
