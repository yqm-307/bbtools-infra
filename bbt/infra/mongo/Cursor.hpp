/**
 * @brief Mongo 查询游标的显式异步批次接口。
 */
#pragma once

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/CloseOptions.hpp>
#include <bbt/infra/Result.hpp>
#include <bbt/infra/NetworkTypes.hpp>
#include <bbt/infra/mongo/MongoTypes.hpp>

#include <memory>
#include <optional>
#include <vector>

namespace bbt::infra::mongo_detail {
class MongoCollImpl;
class MongoRuntime;
struct MongoCursorState;
// clang-format off
}
// clang-format on

namespace bbt::infra::mongo {

class MongoClient;

struct CursorOptions {

    /* NextBatch 文档数上限；0 使用适配器默认值。 */
    std::size_t batch_size = 0;
};

struct CursorBatch {
    std::vector<Document> documents;
    bool exhausted = false;

    /* 首个完整命令回复；只消耗本地缓冲且没有待交付回复时为空。 */
    Document raw_reply;

    /* 同一次读取取得的后续回复，按接收顺序（含 driver 预取）。 */
    std::vector<Document> additional_raw_replies{};

    auto begin() const noexcept { return documents.begin(); }

    auto end() const noexcept { return documents.end(); }
};

class Cursor {
public:
    ~Cursor();
    Cursor(const Cursor&) = delete;
    Cursor& operator=(const Cursor&) = delete;

    bbt_co_async(result<CursorBatch>) NextBatch(const CursorOptions& options, const CallOptions& call);
    bbt_co_async(result<std::optional<Document>>) Next(const CursorOptions& options, const CallOptions& call);

    /**
     * @brief 封口并请求固定 worker 回收；Immediate 可选择等待物理释放。
     */
    result<void> Close(const CloseOptions& options = {});
    bool IsClosed() const noexcept;

private:
    friend class bbt::infra::mongo_detail::MongoCollImpl;
    Cursor(
        std::shared_ptr<MongoClient> client,
        std::shared_ptr<mongo_detail::MongoRuntime> runtime,
        std::shared_ptr<mongo_detail::MongoCursorState> state);
    std::shared_ptr<MongoClient> m_client;
    std::shared_ptr<mongo_detail::MongoRuntime> m_runtime;
    std::shared_ptr<mongo_detail::MongoCursorState> m_state;
};

// clang-format off
}
// clang-format on