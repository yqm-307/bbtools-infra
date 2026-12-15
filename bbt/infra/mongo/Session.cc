#include <bbt/infra/mongo/Session.hpp>

#include <utility>

#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/detail/MongoRuntime.hpp>
#include <bbt/infra/mongo/detail/MongoSessionState.hpp>

namespace bbt::infra::mongo {

Session::Session(
    std::shared_ptr<MongoClient> client,
    std::shared_ptr<mongo_detail::MongoRuntime> runtime,
    std::shared_ptr<mongo_detail::MongoSessionState> state) :
    m_client(std::move(client)),
    m_runtime(std::move(runtime)),
    m_state(std::move(state))
{
}

Session::~Session()
{
    m_runtime->RequestSessionClose(*m_state);
}

bbt_co_async result<void> Session::StartTransaction(const TransactionOptions& options, const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto client = m_client;
    (void)client;
    const auto runtime = m_runtime;
    const auto state = m_state;
    auto valid = ValidateConcernOptions(options.concerns);
    if (!valid)
        return result<void>::err(std::move(valid).error());
    if (options.max_commit_time && *options.max_commit_time <= std::chrono::milliseconds{0})
        return result<void>::err(
            MakeError(ErrorCode::InvalidArgument, "mongo transaction: max_commit_time must be positive"));
    auto outcome =
        bbt_co_await runtime->SubmitSession(state, mongo_detail::MongoOp::Kind::SessionStartTransaction, options, call);
    if (!outcome)
        return result<void>::err(std::move(outcome).error());
    return result<void>::ok();
}

bbt_co_async result<Document> Session::RunCommand(
    std::string database,
    const Document& command,
    const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto client = m_client;
    (void)client;
    const auto runtime = m_runtime;
    const auto state = m_state;
    if (mongo_detail::IsEmptyBson(command) || command.Bytes().size() > kMongoLimitsMaxInputDocBytes)
        return result<Document>::err(MakeError(ErrorCode::InvalidArgument, "mongo: invalid command size"));
    if (database.empty() || database.find('\0') != std::string::npos)
        return result<Document>::err(MakeError(ErrorCode::InvalidArgument, "invalid mongo database name"));
    auto outcome = bbt_co_await runtime->SubmitSession(
        state,
        mongo_detail::MongoOp::Kind::SessionRunCommand,
        {},
        call,
        mongo_detail::MongoTarget{database, {}},
        command);
    if (!outcome)
        return result<Document>::err(std::move(outcome).error());
    return result<Document>::ok(std::move(outcome.value().raw_reply).value());
}

bbt_co_async result<CommitResult> Session::CommitTransaction(const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto client = m_client;
    (void)client;
    const auto runtime = m_runtime;
    const auto state = m_state;
    auto outcome = bbt_co_await runtime->SubmitSession(state, mongo_detail::MongoOp::Kind::SessionCommit, {}, call);
    if (!outcome)
        return result<CommitResult>::err(std::move(outcome).error());
    return result<CommitResult>::ok({outcome.value().acknowledged});
}

bbt_co_async result<void> Session::AbortTransaction(const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto client = m_client;
    (void)client;
    const auto runtime = m_runtime;
    const auto state = m_state;
    auto outcome = bbt_co_await runtime->SubmitSession(state, mongo_detail::MongoOp::Kind::SessionAbort, {}, call);
    if (!outcome)
        return result<void>::err(std::move(outcome).error());
    return result<void>::ok();
}

result<void> Session::Close(std::optional<Error>)
{
    m_runtime->RequestSessionClose(*m_state);
    return result<void>::ok();
}

bool Session::IsClosed() const noexcept
{
    return m_state->closed.load() || m_client->IsClosed();
}

// clang-format off
}
// clang-format on
