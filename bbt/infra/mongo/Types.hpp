/**
 * @file Types.hpp
 * @brief Mongo 客户端装配参数与集合命令的值类型。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/mongo/Concern.hpp>

namespace bbt::infra::mongo {

/*
 * worker 线程数上限。
 *
 * 与 kMongoLimitsMaxQueue、kMongoLimitsMaxTimeout 同属 mongo 装配参数的公共上限：
 * 装配参数逐项大于零且不超上限，违规返回 InvalidArgument。
 */
inline constexpr std::size_t kMongoLimitsMaxWorkerThreads = 8;

/**
 * @brief 接纳队列容量上限。
 */
inline constexpr std::size_t kMongoLimitsMaxQueue = 1000000;

/**
 * @brief 单个驱动层超时的上限（10 分钟）。
 */
inline constexpr std::chrono::milliseconds kMongoLimitsMaxTimeout{std::chrono::minutes{10}};

/**
 * @brief InsertMany 单次文档数上限。
 *
 * 多文档数据面的公共上限（一次性内存物化边界）：违规在接纳前返回 InvalidArgument，
 * 零接纳、什么都不发。
 *   - InsertMany 批量上限：文档数 ≤ 500 且提交的总 BSON 字节 ≤ 8 MiB（依据：MongoDB
 *     单条命令/文档的 16 MiB BSON 上限，预留约一半余量给命令封套与 insert 参数，
 *     防止单次调用物化出接近协议上限的命令）。
 *   - 单份 BSON 输入文档上限 kMongoLimitsMaxInputDocBytes：filter/update/sort/projection
 *     以及 InsertMany 列表中的单文档均不得超 8 MiB（同一命令输入预算，依据同上）。
 *     超限在 CollSubmit 之前拒绝，越界零接纳。
 *   - Find 上界：单次物化 ≤ 1000 行且返回文档总字节 ≤ 16 MiB（依据：一页数据的内存
 *     物化上限，杜绝无界游标物化 OOM；更大结果集走分页或流式，属已知 ceiling）。
 */
inline constexpr std::size_t kMongoLimitsMaxInsertDocs = 500;

/**
 * @brief InsertMany 单次提交的总 BSON 字节上限。
 */
inline constexpr std::size_t kMongoLimitsMaxInsertTotalBytes = 8u * 1024u * 1024u;

/**
 * @brief 单份输入文档（filter/update/sort/projection）的 BSON 字节上限。
 */
inline constexpr std::size_t kMongoLimitsMaxInputDocBytes = kMongoLimitsMaxInsertTotalBytes;

/**
 * @brief Find 单页行数上限。
 */
inline constexpr std::size_t kMongoLimitsMaxFindLimit = 1000;

/**
 * @brief Find 单次物化返回文档的总字节上限。
 */
inline constexpr std::size_t kMongoLimitsMaxFindResultBytes = 16u * 1024u * 1024u;

/**
 * @brief MongoClient 装配参数（owner 级资源预算）。
 *
 * 一个 owner 绑定一组 worker、一条接纳队列与一个生效 URI 的 pool lease；
 * database/collection 不属于 owner，由集合句柄携带。
 */
struct MongoClientOptions {

    /**
     * @brief mongodb:// 或 mongodb+srv:// 连接串，可能含凭据。
     */
    std::string uri;

    /**
     * @brief 执行阻塞 driver 调用的 worker 线程数上限（<=8；测试默认 <=2）。
     *
     * 每项 operation 在同一 worker 上 acquire/use/release pooled client。
     */
    std::size_t worker_threads;

    /**
     * @brief 等待 worker 的 operation 队列容量，耗尽时新命令立即返回 Overloaded，不无限排队；这是同一 owner 全部集合句柄共享的背压上限。
     */
    std::size_t max_queue;

    /*
     * @brief 驱动层服务器选择阻塞上界。
     */
    std::chrono::milliseconds server_selection_timeout;

    /**
     * @brief 驱动层连接阻塞上界。
     */
    std::chrono::milliseconds connect_timeout;

    /**
     * @brief 驱动层 socket 阻塞上界。
     */
    std::chrono::milliseconds socket_timeout;

    /**
     * @brief pool 等待队列上界。
     */
    std::chrono::milliseconds wait_queue_timeout;

    /*
     * @brief client 默认 read/write concern 与 read preference（空字段继承
     * driver/服务端默认）。只在 session/transaction 层未显式给出时生效，
     * 覆盖规则见 Concern.hpp。
     */
    ConcernOptions concerns{};
};

/**
 * @brief 校验 owner 装配参数：URI 前缀、worker_threads/max_queue 范围与各超时上限。
 * @param cfg 待校验的装配参数。
 * @return 通过返回 ok；违规返回 InvalidArgument。
 */
BBT_INFRA_API result<void> ValidateMongoClientOptions(const MongoClientOptions& cfg);

/**
 * @brief 多文档 Find 的谓词选项。
 *
 * limit **必填**（调用方必须显式给出），杜绝无界游标物化——limit==0 或
 * > kMongoLimitsMaxFindLimit 都在接纳前返回 InvalidArgument；skip 为分页偏移（0 起），
 * > INT64_MAX 无法交给 driver，同样在接纳前 InvalidArgument（不另设分页上限——driver 的
 * int64 表示范围即边界）。sort/projection 为可选 BSON 文档（Document），bytes 为空
 * 视为未设置；filter/sort/projection 任一字节数超 kMongoLimitsMaxInputDocBytes 也在
 * 接纳前 InvalidArgument。
 *
 * 返回侧另有一道硬上限：命中文档累计 BSON 字节超 kMongoLimitsMaxFindResultBytes 时返回
 * 明确错误（RemoteError，domain_code="result_too_large"）而不是 OOM。
 */
struct FindOptions {

    /**
     * @brief 必填：每页行数上限。
     */
    std::size_t limit = 0;

    /**
     * @brief 分页偏移。
     */
    std::size_t skip = 0;

    /**
     * @brief 可选：BSON sort 文档，bytes 为空视为未设置。
     */
    Document sort{};

    /**
     * @brief 可选：BSON projection 文档，bytes 为空视为未设置。
     */
    Document projection{};
};

/**
 * @brief 所有 Mongo 写操作共用的服务端回执。
 *
 * optional 计数区分未确认写入与确认后服务端返回的零值。索引映射保留批量
 * 插入和 upsert 的请求位置。BulkWrite 保留完整服务端回复；其他写入口可能只提供驱动计数摘要。
 */
struct WriteResult {
    bool acknowledged = false;
    std::optional<std::uint64_t> inserted_count;
    std::optional<std::uint64_t> matched_count;
    std::optional<std::uint64_t> modified_count;
    std::optional<std::uint64_t> deleted_count;
    std::optional<std::uint64_t> upserted_count;
    std::map<std::size_t, Bson> inserted_ids;
    std::map<std::size_t, Bson> upserted_ids;
    std::optional<Document> raw_reply;

    /* BulkWrite 后续命令的完整回复，按接收顺序；首个回复在 raw_reply。 */
    std::vector<Document> additional_raw_replies{};
};

// clang-format off
}
// clang-format on
