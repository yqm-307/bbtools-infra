#include <bbt/infra/mongo/Cursor.hpp>
#include <bbt/infra/detail/CloseWait.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/detail/MongoCursorState.hpp>
#include <bbt/infra/mongo/detail/MongoRuntime.hpp>

namespace bbt::infra::mongo {

Cursor::Cursor(
    std::shared_ptr<MongoClient> client,
    std::shared_ptr<mongo_detail::MongoRuntime> runtime,
    std::shared_ptr<mongo_detail::MongoCursorState> state)
    : m_client(std::move(client))
    , m_runtime(std::move(runtime))
    , m_state(std::move(state))
{
}

Cursor::~Cursor()
{
    m_runtime->RequestCursorClose(*m_state);
}

bbt_co_async(result<CursorBatch>) Cursor::NextBatch(const CursorOptions& options, const CallOptions& call)
{

    /**
     * 惰性操作单独保活客户端，避免等待期间最后一个句柄释放客户端。
     */
    return bbt_co_bind([client = m_client, runtime = m_runtime, state = m_state, options, call] {
        (void)client;
        auto batch = runtime->SubmitCursor(state, mongo_detail::MongoOp::Kind::CursorNext, options.batch_size, call);
        if (!batch && (batch.error().code == ErrorCode::TimedOut || batch.error().code == ErrorCode::Cancelled)) {

            /**
             * worker 可能已消费未交付的文档，不能让下一次读取静默跳过它们。
             */
            runtime->RequestCursorClose(*state);
        }
        return batch;
    });
}

bbt_co_async(result<std::optional<Document>>) Cursor::Next(const CursorOptions& options, const CallOptions& call)
{
    return bbt_co_bind([pending = NextBatch(options, call)]() mutable -> result<std::optional<Document>> {
        auto batch = bbt_co_await std::move(pending);
        if (!batch)
            return result<std::optional<Document>>::err(std::move(batch).error());
        if (batch.value().documents.empty())
            return result<std::optional<Document>>::ok(std::nullopt);
        return result<std::optional<Document>>::ok(std::move(batch.value().documents.front()));
    });
}

result<void> Cursor::Close(const CloseOptions& options)
{
    auto valid = detail::ValidateCloseOptions(options);
    if (!valid)
        return valid;
    if (options.mode != CloseMode::Immediate)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "mongo cursor supports Immediate close only"));
    if (options.wait_release && detail::CurrentCloseWaitDomain() == detail::CloseWaitDomain::Invalid)
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "mongo cursor close cannot wait in this context"));
    m_runtime->RequestCursorClose(*m_state);
    return detail::FinishCloseWithRelease(
        options, [this](auto deadline) { return m_runtime->WaitCursorReleased(*m_state, deadline); });
}

bool Cursor::IsClosed() const noexcept
{
    return m_state->closed.load() || m_client->IsClosed();
}

// clang-format off
}
// clang-format on
