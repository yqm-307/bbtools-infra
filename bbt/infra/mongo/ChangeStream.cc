#include <bbt/infra/mongo/ChangeStream.hpp>

#include <utility>

#include <bbt/infra/detail/CloseWait.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/detail/MongoChangeStreamState.hpp>
#include <bbt/infra/mongo/detail/MongoRuntime.hpp>

namespace bbt::infra::mongo {

ChangeStream::ChangeStream(
    std::shared_ptr<MongoClient> client,
    std::shared_ptr<mongo_detail::MongoRuntime> runtime,
    std::shared_ptr<mongo_detail::MongoChangeStreamState> state)
    : m_client(std::move(client))
    , m_runtime(std::move(runtime))
    , m_state(std::move(state))
{
}

ChangeStream::~ChangeStream()
{
    m_runtime->RequestStreamClose(*m_state);
}

bbt_co_async(result<ChangeEvent>) ChangeStream::Next(const CallOptions& call)
{
    return bbt_co_bind([client = m_client, runtime = m_runtime, state = m_state, call] {
        (void)client;
        auto outcome = runtime->SubmitStream(state, mongo_detail::MongoOp::Kind::StreamNext, call);
        if (!outcome) {
            if (outcome.error().code == ErrorCode::TimedOut || outcome.error().code == ErrorCode::Cancelled) {

                /**
                 * driver 可能已消费未交付的事件；封口防止后续读取静默跳过。
                 */
                runtime->RequestStreamClose(*state);
            }
            return result<ChangeEvent>::err(std::move(outcome).error());
        }
        auto& value = outcome.value();
        ChangeEvent event;
        if (value.doc)
            event.event = std::move(*value.doc);
        if (value.resume_token)
            event.resume_token = std::move(*value.resume_token);
        return result<ChangeEvent>::ok(std::move(event));
    });
}

result<void> ChangeStream::Close(const CloseOptions& options)
{
    auto valid = detail::ValidateCloseOptions(options);
    if (!valid)
        return valid;
    if (options.mode != CloseMode::Immediate)
        return result<void>::err(
            MakeError(ErrorCode::InvalidArgument, "mongo change stream supports Immediate close only"));
    if (options.wait_release && detail::CurrentCloseWaitDomain() == detail::CloseWaitDomain::Invalid)
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "mongo change stream close cannot wait in this context"));
    m_runtime->RequestStreamClose(*m_state);
    return detail::FinishCloseWithRelease(
        options, [this](auto deadline) { return m_runtime->WaitStreamReleased(*m_state, deadline); });
}

bool ChangeStream::IsClosed() const noexcept
{
    return m_state->closed.load() || m_client->IsClosed();
}

// clang-format off
}
// clang-format on
