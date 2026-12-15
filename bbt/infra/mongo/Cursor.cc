#include <bbt/infra/mongo/Cursor.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/detail/MongoCursorState.hpp>
#include <bbt/infra/mongo/detail/MongoRuntime.hpp>

namespace bbt::infra::mongo {

Cursor::Cursor(
    std::shared_ptr<MongoClient> client,
    std::shared_ptr<mongo_detail::MongoRuntime> runtime,
    std::shared_ptr<mongo_detail::MongoCursorState> state) :
    m_client(std::move(client)),
    m_runtime(std::move(runtime)),
    m_state(std::move(state))
{
}

Cursor::~Cursor()
{
    m_runtime->RequestCursorClose(*m_state);
}

bbt_co_async result<CursorBatch> Cursor::NextBatch(const CursorOptions& options, const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();

    /*
     * 读取期间单独保活客户端，避免等待期间最后一个句柄释放客户端。
     */
    const auto client = m_client;
    const auto runtime = m_runtime;
    const auto state = m_state;
    auto batch =
        bbt_co_await runtime->SubmitCursor(state, mongo_detail::MongoOp::Kind::CursorNext, options.batch_size, call);
    if (!batch && (batch.error().code == ErrorCode::TimedOut || batch.error().code == ErrorCode::Cancelled)) {

        /**
         * worker 可能已消费未交付的文档，不能让下一次读取静默跳过它们。
         */
        runtime->RequestCursorClose(*state);
    }
    return batch;
}

bbt_co_async result<std::optional<Document>> Cursor::Next(const CursorOptions& options, const CallOptions& call)
{
    bbt::coroutine::RequireCoroutineContext();
    CursorOptions single = options;
    single.batch_size = 1;
    auto batch = bbt_co_await NextBatch(single, call);
    if (!batch)
        return result<std::optional<Document>>::err(std::move(batch).error());
    if (batch.value().documents.empty())
        return result<std::optional<Document>>::ok(std::nullopt);
    return result<std::optional<Document>>::ok(std::move(batch.value().documents.front()));
}

result<void> Cursor::Close(std::optional<Error>)
{
    m_runtime->RequestCursorClose(*m_state);
    return result<void>::ok();
}

bool Cursor::IsClosed() const noexcept
{
    return m_state->closed.load() || m_client->IsClosed();
}

// clang-format off
}
// clang-format on
