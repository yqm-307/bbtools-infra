/**
 * @brief Mongo 查询游标的显式异步批次接口。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/mongo/Types.hpp>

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

/**
 * @brief 游标单次拉取选项。
 */
struct CursorOptions {

    /* NextBatch 文档数上限；0 使用适配器默认值。 */
    std::size_t batch_size = 0;
};

/**
 * @brief 游标单次 NextBatch 返回的文档批次与原始命令回执。
 */
struct CursorBatch {
    std::vector<Document> documents;
    bool exhausted = false;

    /* 首个完整命令回复；只消耗本地缓冲且没有待交付回复时为空。 */
    Document raw_reply;

    /* 同一次读取取得的后续回复，按接收顺序（含 driver 预取）。 */
    std::vector<Document> additional_raw_replies{};

    /**
     * @brief 返回本批次文档序列的只读起始迭代器。
     */
    auto begin() const noexcept { return documents.begin(); }

    /**
     * @brief 返回本批次文档序列的只读结束迭代器。
     */
    auto end() const noexcept { return documents.end(); }
};

/**
 * @brief Mongo 流式查询游标句柄：底层 driver cursor 固定在一个 worker 上读取。
 *
 * 每次 NextBatch/Next 期间保活所属客户端；遇到超时或取消时立即请求封口，避免 worker
 * 已消费未交付的文档被静默跳过。Close 幂等；析构只请求回收，不等待。
 */
class Cursor {
public:
    BBT_INFRA_API ~Cursor();
    Cursor(const Cursor&) = delete;
    Cursor& operator=(const Cursor&) = delete;

    /**
     * @brief 拉取下一批文档（调用前标记 bbt_co_await）；超时或取消后游标自动封口。
     *
     * @param options 本次拉取的批次大小上限
     * @param call 绝对期限与取消选项
     * @return 本批文档及原始回执；耗尽时 documents 为空且 exhausted 为 true
     */
    BBT_INFRA_API bbt_co_async result<CursorBatch> NextBatch(const CursorOptions& options, const CallOptions& call);

    /**
     * @brief 拉取下一条文档（等价于 batch_size=1 的 NextBatch，调用前标记 bbt_co_await）。
     *
     * @param options 游标拉取选项（batch_size 会固定按 1 处理）
     * @param call 绝对期限与取消选项
     * @return 下一条文档；游标已耗尽时返回 std::nullopt
     */
    BBT_INFRA_API bbt_co_async result<std::optional<Document>> Next(
        const CursorOptions& options,
        const CallOptions& call);

    /**
     * @brief 封口并请求固定 worker 回收，不等待资源释放；reason 保留接口一致性，不改变已接纳操作的结果。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * @brief 查询本游标或所属客户端是否已封口。
     */
    BBT_INFRA_API bool IsClosed() const noexcept;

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
