/**
 * @file MongoOp.hpp
 * @brief Mongo 单次 operation 的 owning 状态与完成仲裁。
 *
 * MongoOp 不是纯值记录：它拥有一次操作的状态机、完成发布仲裁和 runtime 保活责任。
 * 只供 mongo detail 实现使用。
 */
#pragma once

#include <atomic>
#include <memory>
#include <optional>
#include <vector>
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
#include <chrono>
#include <cstdint>

#include <bbt/infra/diagnostic/detail/RelationScope.hpp>
#endif

#include <bbt/infra/mongo/Collection.hpp>
#include <bbt/infra/mongo/Session.hpp>
#include <bbt/infra/mongo/detail/MongoDetail.hpp>
#include <bbt/infra/mongo/detail/MongoSupport.hpp>

namespace bbt::infra::mongo_detail {

class MongoRuntime;
struct MongoCursorState;
struct MongoSessionState;
struct MongoChangeStreamState;

/**
 * 一次命令的堆上 operation state：晚到收口只访问它，不借用调用者栈。
 * runtime 保活资源，target 保留命名空间副本，不通过 op 延长客户端句柄的寿命。
 * sig 只承担「等待/唤醒」（CoWaiter，唯一等待位、跨线程 Notify 安全）；
 * 协议结果与终态一律落在本对象，等待者恢复后自己读 outcome。
 */
class MongoOp : public std::enable_shared_from_this<MongoOp> {
public:
    enum class Kind {
        InsertOne,
        FindOne,
        UpdateOne,
        DeleteOne,
        InsertMany,
        UpdateMany,
        DeleteMany,
        CountDocuments,
        RunCommand,
        ListCollections,
        ListIndexes,
        BulkWrite,
        CursorCreate,
        CursorNext,
        SessionCreate,
        SessionStartTransaction,
        SessionRunCommand,
        SessionCommit,
        SessionAbort,
        StreamCreate,
        StreamNext,
    };

    /**
     * kQueued 在 runtime 队列等 worker（含已登记未派发）；kRunning 已被
     * 取出、driver 调用进行中；kDone 后端不再访问（未派发摘出 / driver 已返回）。
     */
    enum class Phase : int { kQueued = 0, kRunning = 1, kDone = 2 };

    const std::vector<mongo::WriteModel>& WriteModels() const noexcept { return m_write_models; }

    const mongo::BulkWriteOptions& BulkOptions() const noexcept { return m_bulk_options; }

    Kind GetKind() const noexcept { return m_kind; }

    const mongo::Document& GetDocument() const noexcept { return m_doc; }

    const MongoTarget& GetTarget() const noexcept { return m_target; }

    const std::shared_ptr<MongoSessionState>& GetSession() const noexcept { return m_session; }

    const std::shared_ptr<MongoChangeStreamState>& GetStream() const noexcept { return m_stream; }

    const mongo::TransactionOptions& GetTransactionOptions() const noexcept { return m_transaction_options; }

    bool IsFinishing() const noexcept { return m_publication.load() != Publication::kPending; }

    bool IsPublished() const noexcept { return m_publication.load() == Publication::kPublished; }

    MongoOp(std::shared_ptr<MongoRuntime> rt, MongoTarget ns, Kind k, mongo::Document d, mongo::Document u);

    /**
     * 可在任意线程调用：首次落定者独占 outcome 写入并唤醒等待者；
     * 完成/deadline/owner close 竞争时先到者的逻辑终态不被覆盖。
     */
    void Finish(result<MongoOpOutcome> r) noexcept;

    /**
     * 定义在 MongoRuntime 完整类型之后（UnregisterOp 需要）。
     */
    void MaybeUnregister();

private:
    friend class MongoRuntime;
    friend struct MongoOpPublicationTest;

    std::shared_ptr<MongoRuntime> m_runtime;
    MongoTarget m_target;
    Kind m_kind;
    mongo::Document m_doc;
    mongo::Document m_update;
    std::vector<mongo::Document> m_docs;
    std::vector<mongo::WriteModel> m_write_models;
    mongo::BulkWriteOptions m_bulk_options;
    std::shared_ptr<MongoCursorState> m_cursor;
    std::size_t m_cursor_batch_size = 0;
    std::optional<std::size_t> m_worker_affinity;
    bool m_cursor_exhausted = false;
    std::shared_ptr<MongoSessionState> m_session;
    std::shared_ptr<MongoChangeStreamState> m_stream;
    mongo::TransactionOptions m_transaction_options;
    bbt::coroutine::sync::CoWaiter::SPtr m_sig;
    std::optional<result<MongoOpOutcome>> m_outcome;
    std::atomic<Phase> m_phase{Phase::kQueued};

#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS

    /* 入队发布后不变；其余采集状态由 runtime 的队列锁保护。 */
    std::uint64_t m_diagCallerId{0};
    diagnostic_detail::RelationScope m_diagRelation;
    std::optional<std::size_t> m_diagWorkerIndex;
    bool m_diagCallerExited{false};
#endif

    enum class Publication { kPending, kPublishing, kPublished };
    std::atomic<Publication> m_publication{Publication::kPending};

    bool TryClaimPublication() noexcept;
    void PublishOutcome(result<MongoOpOutcome> r) noexcept;
};

// clang-format off
}
// clang-format on
