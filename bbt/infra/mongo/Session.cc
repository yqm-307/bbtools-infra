#include <bbt/infra/mongo/Session.hpp>

#include <utility>

#include <bbt/infra/detail/CloseWait.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/detail/MongoRuntime.hpp>
#include <bbt/infra/mongo/detail/MongoSessionState.hpp>

namespace bbt::infra::mongo {

Session::Session(
    std::shared_ptr<MongoClient> client,
    std::shared_ptr<mongo_detail::MongoRuntime> runtime,
    std::shared_ptr<mongo_detail::MongoSessionState> state)
    : m_client(std::move(client))
    , m_runtime(std::move(runtime))
    , m_state(std::move(state))
{
}

Session::~Session()
{
    m_runtime->RequestSessionClose(*m_state);
}

bbt_co_async(result<void>) Session::StartTransaction(const TransactionOptions& options, const CallOptions& call)
{
    return bbt_co_bind([client = m_client, runtime = m_runtime, state = m_state, options, call]() -> result<void> {
        (void)client;
        auto valid = ValidateConcernOptions(options.concerns);
        if (!valid)
            return result<void>::err(std::move(valid).error());
        if (options.max_commit_time && *options.max_commit_time <= std::chrono::milliseconds{0})
            return result<void>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo transaction: max_commit_time must be positive"));
        auto outcome =
            runtime->SubmitSession(state, mongo_detail::MongoOp::Kind::SessionStartTransaction, options, call);
        if (!outcome)
            return result<void>::err(std::move(outcome).error());
        return result<void>::ok();
    });
}

bbt_co_async(
    result<Document>) Session::RunCommand(std::string database, const Document& command, const CallOptions& call)
{
    return bbt_co_bind(
        [client = m_client, runtime = m_runtime, state = m_state, database = std::move(database), command, call]()
            -> result<Document> {
            (void)client;
            if (mongo_detail::IsEmptyBson(command) || command.Bytes().size() > kMongoLimitsMaxInputDocBytes)
                return result<Document>::err(MakeError(ErrorCode::InvalidArgument, "mongo: invalid command size"));
            if (database.empty() || database.find('\0') != std::string::npos)
                return result<Document>::err(MakeError(ErrorCode::InvalidArgument, "invalid mongo database name"));
            auto outcome = runtime->SubmitSession(
                state,
                mongo_detail::MongoOp::Kind::SessionRunCommand,
                {},
                call,
                mongo_detail::MongoTarget{database, {}},
                command);
            if (!outcome)
                return result<Document>::err(std::move(outcome).error());
            return result<Document>::ok(std::move(outcome.value().raw_reply).value());
        });
}

bbt_co_async(result<CommitResult>) Session::CommitTransaction(const CallOptions& call)
{
    return bbt_co_bind([client = m_client, runtime = m_runtime, state = m_state, call]() -> result<CommitResult> {
        (void)client;
        auto outcome = runtime->SubmitSession(state, mongo_detail::MongoOp::Kind::SessionCommit, {}, call);
        if (!outcome)
            return result<CommitResult>::err(std::move(outcome).error());
        return result<CommitResult>::ok({outcome.value().acknowledged});
    });
}

bbt_co_async(result<void>) Session::AbortTransaction(const CallOptions& call)
{
    return bbt_co_bind([client = m_client, runtime = m_runtime, state = m_state, call]() -> result<void> {
        (void)client;
        auto outcome = runtime->SubmitSession(state, mongo_detail::MongoOp::Kind::SessionAbort, {}, call);
        if (!outcome)
            return result<void>::err(std::move(outcome).error());
        return result<void>::ok();
    });
}

result<void> Session::Close(const CloseOptions& options)
{
    auto valid = detail::ValidateCloseOptions(options);
    if (!valid)
        return valid;
    if (options.mode != CloseMode::Immediate)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "mongo session supports Immediate close only"));
    if (options.wait_release && detail::CurrentCloseWaitDomain() == detail::CloseWaitDomain::Invalid)
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "mongo session close cannot wait in this context"));
    m_runtime->RequestSessionClose(*m_state);
    return detail::FinishCloseWithRelease(
        options, [this](auto deadline) { return m_runtime->WaitSessionReleased(*m_state, deadline); });
}

bool Session::IsClosed() const noexcept
{
    return m_state->closed.load() || m_client->IsClosed();
}

// clang-format off
}
// clang-format on
