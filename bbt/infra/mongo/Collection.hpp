/**
 * @brief Mongo 集合句柄接口；共享 owner，不拥有 worker。
 */
#pragma once

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/NetworkTypes.hpp>
#include <bbt/infra/mongo/Aggregate.hpp>
#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/Cursor.hpp>
#include <bbt/infra/mongo/Index.hpp>
#include <bbt/infra/mongo/MongoTypes.hpp>

namespace bbt::infra::mongo {

/**
 * @brief Distinct 查询的可选配置（如排序规则 collation）。
 */
struct DistinctOptions {
    Document collation;
};

/**
 * @brief Distinct 查询结果：独立拥有的去重值列表与完整命令回执。
 */
struct DistinctResult {
    std::vector<Bson> values;
    Document raw_reply;
};

/**
 * @brief 批量写入项。插入仅使用 document；删除仅使用 filter；更新/替换同时使用两者。
 */
struct WriteModel {

    /**
     * @brief 批量写入项的操作种类。
     */
    enum class Kind { InsertOne, UpdateOne, UpdateMany, ReplaceOne, DeleteOne, DeleteMany };
    Kind kind;
    Document filter{};
    Document document{};
    bool upsert = false;
};

/**
 * @brief BulkWrite 批量写入的执行选项（有序性与文档校验开关）。
 */
struct BulkWriteOptions {
    bool ordered = true;
    std::optional<bool> bypass_document_validation{};
};

/**
 * @brief 集合句柄（轻量目标值 + owner 引用）：句柄不拥有 worker/队列/pool。
 *
 * 等待入口：CRUD 用上游 bbt_co_async 标记返回类型，调用方必须经 bbt_co_await 消费
 * （`auto r = bbt_co_await coll->FindOne(...)`）。接口返回惰性 async 操作，必须通过
 * `bbt_co_await` 或 `bbt_co_fire` 消费；
 * `await` 表达式在非协程域会先撞 AwaitHelper 的 std::logic_error（早于本组件的
 * InvalidContext 校验）。`fire` 由调度器创建 detached 协程。句柄 Close 不等待客户端的在途操作。
 *
 * 空 filter 的语义：
 *   - 单条操作仅拒绝 bytes 为空的未初始化 filter；良构的空 BSON `{}` 可匹配首条文档。
 *     UpdateOne / DeleteOne 不会拒绝 `{}`，调用时须自行确保谓词安全；
 *   - UpdateMany / DeleteMany 拒绝 bytes 为空或良构 `{}` 的空 filter，返回 InvalidArgument，
 *     防止一个空谓词误改或误删整个集合。全量更新或删除须写显式匹配条件，
 *     例如 `{"_id":{"$exists":true}}`；
 *   - Find / CountDocuments 的空 filter 表示「全集合」谓词，合法。
 */
class Collection {
public:
    virtual ~Collection() = default;

    /**
     * @brief 幂等封口本句柄，可在任意线程调用；不影响兄弟句柄，也不等待 owner 的在途操作。
     */
    virtual void Close() noexcept = 0;

    /**
     * @brief 只查询本句柄是否已封口，不反映 owner 的状态或在途操作是否结束。
     */
    virtual bool IsClosed() const noexcept = 0;

    /**
     * @brief 插入一份 owning BSON 文档。
     */
    virtual bbt_co_async(result<WriteResult>) InsertOne(const Document& doc, const CallOptions& options) = 0;

    /**
     * @brief 查询首个命中 filter 的文档；仅拒绝 bytes 为空的 filter，合法空 BSON `{}` 可匹配首条文档。
     */
    virtual bbt_co_async(result<std::optional<Document>>)
        FindOne(const Document& filter, const CallOptions& options) = 0;

    /**
     * @brief 更新首个命中 filter 的文档，返回 matched/modified/upserted；仅拒绝 bytes 为空的 filter，合法 `{}` 可匹配首条文档。
     */
    virtual bbt_co_async(result<WriteResult>)
        UpdateOne(const Document& filter, const Document& update, const CallOptions& options) = 0;

    /**
     * @brief 删除首个命中 filter 的文档，返回 0 或 1；仅拒绝 bytes 为空的 filter，合法 `{}` 可匹配首条文档。
     */
    virtual bbt_co_async(result<WriteResult>) DeleteOne(const Document& filter, const CallOptions& options) = 0;

    /**
     * @brief 有序批量插入。
     *
     * 空列表、文档数 > kMongoLimitsMaxInsertDocs、总 BSON 字节 >
     * kMongoLimitsMaxInsertTotalBytes、列表内含空/非法文档 → InvalidArgument（零接纳）。
     * 全部成功 → inserted == docs.size()；中途失败 → RemoteError + details 计数
     * （见 WriteResult 注释）。
     * @param docs 待插入文档列表。
     * @param options 绝对期限选项。
     */
    virtual bbt_co_async(result<WriteResult>)
        InsertMany(const std::vector<Document>& docs, const CallOptions& options) = 0;

    /**
     * @brief 创建流式游标；空 filter 匹配全部，limit 为 0 时不设总行数上限。
     */
    virtual bbt_co_async(result<std::shared_ptr<Cursor>>)
        Find(const Document& filter, const FindOptions& find_options, const CallOptions& options) = 0;

    /**
     * @brief 有界物化查询；要求 1 ≤ limit ≤ kMongoLimitsMaxFindLimit。
     * 无匹配返回空 vector；超过 kMongoLimitsMaxFindResultBytes 返回 result_too_large。
     */
    virtual bbt_co_async(result<std::vector<Document>>)
        FindAll(const Document& filter, const FindOptions& find_options, const CallOptions& options) = 0;

    /**
     * @brief 执行聚合管线并返回流式游标。
     */
    virtual bbt_co_async(result<std::shared_ptr<Cursor>>)
        Aggregate(const AggregateOptions& aggregate_options, const CallOptions& options) = 0;

    /**
     * @brief 批量更新：复用 UpdateOne 的 update 文档校验。
     *
     * 空 filter 一律 InvalidArgument（语义边界见类注释）；filter/update 任一 BSON 超
     * kMongoLimitsMaxInputDocBytes 同样 InvalidArgument（零接纳）。返回 matched/modified/upserted。
     */
    virtual bbt_co_async(result<WriteResult>)
        UpdateMany(const Document& filter, const Document& update, const CallOptions& options) = 0;

    /**
     * @brief 批量删除：空 filter 一律 InvalidArgument；filter BSON 超
     * kMongoLimitsMaxInputDocBytes 同样 InvalidArgument。返回删除数量。
     */
    virtual bbt_co_async(result<WriteResult>) DeleteMany(const Document& filter, const CallOptions& options) = 0;

    /**
     * @brief 精确计数：filter 可为空（统计全集合）；filter BSON 超上限为 InvalidArgument。
     */
    virtual bbt_co_async(result<std::uint64_t>) CountDocuments(const Document& filter, const CallOptions& options) = 0;

    /**
     * @brief 空 filter 匹配全部；值及命令回执均独立拥有。
     */
    virtual bbt_co_async(result<DistinctResult>) Distinct(
        std::string field,
        const Document& filter,
        const DistinctOptions& options,
        const CallOptions& call) = 0;

    /**
     * @brief 有序模式遇首个写错误停止；无序模式可继续执行其他项。
     * 部分成功从 Error.details 和 raw payload 读取。确认成功保留每条写命令的完整回复。
     * 每次最多 500 项、8 MiB 输入 BSON，多文档更新和删除须显式写谓词。
     */
    virtual bbt_co_async(result<WriteResult>)
        BulkWrite(const std::vector<WriteModel>& models, const BulkWriteOptions& options, const CallOptions& call) = 0;

    /**
     * @brief 创建索引，返回实际提交的名称和完整命令回复。
     */
    virtual bbt_co_async(result<CreateIndexResult>) CreateIndex(const IndexModel& model, const CallOptions& call) = 0;

    /**
     * @brief 列出索引，返回独立拥有的索引规格 BSON 和完整命令回复。
     */
    virtual bbt_co_async(result<ListIndexesResult>) ListIndexes(const CallOptions& call) = 0;

    /**
     * @brief 按名称删除单个索引；不接受通配符 `*`。
     */
    virtual bbt_co_async(result<Document>) DropIndex(std::string name, const CallOptions& call) = 0;

    /**
     * @brief 删除所有非 `_id` 索引并返回命令回复。
     */
    virtual bbt_co_async(result<Document>) DropIndexes(const CallOptions& call) = 0;

    /**
     * @brief 创建集合级 change stream（必须经 bbt_co_await 消费）。
     *
     * 与 Cursor 同模型：driver stream 固定在一个 worker 上，Next 单次读取，
     * resume token 为 owning 拷贝；取消/deadline/driver 不可恢复错误后句柄
     * 封口，续读用已发布 token 另起新流。
     */
    virtual bbt_co_async(result<std::shared_ptr<ChangeStream>>)
        Watch(const ChangeStreamOptions& options, const CallOptions& call) = 0;
};

// clang-format off
}
// clang-format on
