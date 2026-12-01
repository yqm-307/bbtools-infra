/**
 * MongoRuntime：mongo 资源 owner（契约见 docs/decisions/0007-mongo-owner-handles.md；
 * 底层为 mongocxx 同步 driver 加有界 worker bridge）。
 *
 * 资源归属：每个 owner 拥有一组 worker，不再是每个 client 各自一组：
 * - 连接配置、pool lease、worker 组、接纳队列、ops 注册表与关闭排空
 * 集中在 owner；集合句柄（MongoCollImpl）只携带 db/collection
 * 目标值与 owner 共享指针，不新建线程。
 * - 同一 owner 的 N 个集合句柄共享同一 worker 组与同一 max_queue
 * 接纳队列：worker 数不随句柄数增长，队列容量是跨集合共享背压；
 * 不同 owner 拥有各自 worker 组/队列/ops 表，可验证隔离。
 * - 每项 operation 仍在同一 worker 上 acquire/use/release pooled
 * client，driver 同步调用不可强杀：close/deadline 只发布一次逻辑
 * 终态，已进入 driver 的调用继续到 driver timeout，op、client lease
 * 与 payload 保活到物理收口。
 *
 * 请求完成（请求完成契约）：一次业务调用内部走 CoWaiter::WaitWithCallback
 * 范式——登记等待事件 → 在 on_registered 内登记 operation waiter 并做一次
 * 入队投递 → 挂起；响应/结果放 op state，每个 op 只向业务交付一次终态
 * （CAS 落定）。pending（未派发）op 遇 Close 直接从队列摘出、不发送；
 * 已派发 op 先交付逻辑终态，迟到 driver 结果只消费不交付。
 *
 * 物理清理（逻辑结果与物理清理分离）：
 * - op 在结果发布并 Notify 后，且后端不再访问（phase==kDone），才离开 m_ops；
 * - m_io_dead && m_ops 空 && worker 全退 ⇒ 只唤醒排空等待（DrainNotify）；
 * - 唯一配对 finalizer 在 Start 成功发布前前置创建：成功启动的 owner 从启动
 * 当刻起就有确定回收责任，关闭与最后引用都不再依赖临时创建线程。封口/引用
 * 归零只投递请求；finalizer 在 native 线程无超时等待上述条件成立 → join 全部
 * worker（消除「计数归零后仍触 this」的收尾窗口）→ 归还本 owner 的 pool lease
 * → MarkClosed。失败（Start 未成功、无 worker/在途 driver）由封口线程同步完成
 * 同一幂等收口：不 join、不受临时线程创建影响、不泄漏或假 Closed。
 * - delete 责任的交接与最后一次成员访问同在一个 `m_finalize_mtx` 临界区内：
 * 「谁 delete」由该锁下的 done/dispose_requested 唯一判定，交出责任的一方在
 * 解锁后不再触碰任何成员——否则对方可能已释放对象，通知/读取都会落空。
 */
#pragma once

#include <atomic>
#include <condition_variable>
#include <deque>
#include <forward_list>
#include <bbt/infra/mongo/Cursor.hpp>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/CloseOptions.hpp>
#include <bbt/infra/NetworkTypes.hpp>
#include <bbt/infra/mongo/Collection.hpp>
#include <bbt/infra/mongo/Session.hpp>

#include "bbt/infra/debug/InfraDebug.hpp"
#include "bbt/infra/mongo/detail/MongoChangeStreamState.hpp"
#include "bbt/infra/mongo/detail/MongoDetail.hpp"
#include "bbt/infra/mongo/detail/MongoProcess.hpp"
#include "bbt/infra/mongo/detail/MongoSessionCommands.hpp"
#include "bbt/infra/mongo/detail/MongoSessionState.hpp"
#include "bbt/infra/mongo/detail/MongoSupport.hpp"

namespace bbt::infra::mongo {
class MongoClient;
// clang-format off
}
// clang-format on

namespace bbt::infra::mongo_detail {

class MongoRuntime;
struct MongoCursorState;

/**
 * 一次命令的堆上 operation state：晚到收口只访问它，不借用调用者栈。
 * runtime 保活资源，target 保留命名空间副本，不通过 op 延长客户端句柄的寿命。
 * sig 只承担「等待/唤醒」（CoWaiter，唯一等待位、跨线程 Notify 安全）；
 * 协议结果与终态一律落在本对象，等待者恢复后自己读 outcome。
 */
struct MongoOp : std::enable_shared_from_this<MongoOp> {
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

    std::shared_ptr<MongoRuntime> runtime;
    MongoTarget target;
    Kind kind;

    /**
     * insert 文档 / 谓词
     */
    mongo::Document doc;

    /**
     * UpdateOne/UpdateMany
     */
    mongo::Document update;

    /**
     * 仅 InsertMany
     */
    std::vector<mongo::Document> docs;
    std::vector<mongo::WriteModel> write_models;
    mongo::BulkWriteOptions bulk_options;

    std::shared_ptr<MongoCursorState> cursor;
    std::size_t cursor_batch_size = 0;
    std::optional<std::size_t> worker_affinity;
    bool cursor_exhausted = false;

    /*
     * Session / change stream 状态：创建 op 与后续 op 都指向同一 detail 状态，
     * worker 亲和由状态持有。transaction_options 仅 SessionStartTransaction。
     */
    std::shared_ptr<MongoSessionState> session;
    std::shared_ptr<MongoChangeStreamState> stream;
    mongo::TransactionOptions transaction_options;

    bbt::coroutine::sync::CoWaiter::SPtr sig;
    std::optional<result<MongoOpOutcome>> outcome;

    std::atomic<Phase> phase{Phase::kQueued};

    bool IsFinishing() const noexcept { return m_publication.load() != Publication::kPending; }

    bool IsPublished() const noexcept { return m_publication.load() == Publication::kPublished; }

    MongoOp(std::shared_ptr<MongoRuntime> rt, MongoTarget ns, Kind k, mongo::Document d, mongo::Document u);

    /**
     * 可在任意线程调用：首次落定者独占 outcome 写入并唤醒等待者；
     * 完成/deadline/owner close 竞争时先到者的逻辑终态不被覆盖。
     * 发布路径与 phase=kDone 路径都检查反登记，不能假定谁先到达。
     */
    void Finish(result<MongoOpOutcome> r) noexcept;

    /**
     * 定义在 MongoRuntime 完整类型之后（UnregisterOp 需要）。
     */
    void MaybeUnregister();

private:
    friend struct MongoOpPublicationTest;

    enum class Publication { kPending, kPublishing, kPublished };
    std::atomic<Publication> m_publication{Publication::kPending};

    bool TryClaimPublication() noexcept;

    void PublishOutcome(result<MongoOpOutcome> r) noexcept;
};

/**
 * MongoRuntime：一个 owner 的资源实体——连接配置、pool lease、固定
 * worker 组、有界接纳队列、ops 注册表与关闭态机。句柄经 shared_ptr
 * 持有；op 也保活 runtime，最后一个引用释放后才析构。
 */
class MongoRuntime : public std::enable_shared_from_this<MongoRuntime> {
public:
    /**
     * 唯一创建入口：finalizer 在 Start 成功前前置创建；删除器只投递收口请求，
     * 绝不在引用归零线程（可能是 Co worker）执行 join。
     */
    static std::shared_ptr<MongoRuntime> Create(mongo::MongoClientOptions config, bbt::coroutine::CoObjectInfo info);

    /**
     * op 经 shared_ptr 保活 runtime；句柄不持 worker。~MongoRuntime 只会在
     * finalizer 已完成、或从未成功启动（无 worker/在途 driver）时执行。
     */
    ~MongoRuntime();

    result<void> Start();
    result<void> CheckHandleAdmission() const;

    static std::shared_ptr<MongoRuntime> FromClientForTest(const mongo::MongoClient& client);

    /**
     * 命令提交（调用协程）：校验→登记→（on_registered 内）入队→挂起；
     * 返回结果载荷或提前失败错误（未接触 worker/driver 也可产生的失败）。
     * target 是句柄准入后复制的命名空间；数据库级操作不需要集合名。
     */
    result<MongoOpOutcome> Submit(
        MongoTarget target,
        MongoOp::Kind kind,
        mongo::Document doc,
        mongo::Document update,
        const CallOptions& options,
        std::vector<mongo::Document> docs = {});

    result<MongoOpOutcome> SubmitBulkWrite(
        MongoTarget target,
        std::vector<mongo::WriteModel> models,
        mongo::BulkWriteOptions options,
        const CallOptions& call);

    result<mongo::CursorBatch> SubmitCursor(
        const std::shared_ptr<MongoCursorState>& cursor,
        MongoOp::Kind kind,
        std::size_t batch_size,
        const CallOptions& options);
    void RequestCursorClose(MongoCursorState& cursor) noexcept;
    result<void> WaitCursorReleased(const MongoCursorState& cursor, bbt::coroutine::Deadline deadline);

    /**
     * Session / change stream 与 Cursor 同模型：创建 op 无亲和（任一 worker
     * 接纳并固定），后续 op 携带状态的 worker 亲和；关闭/释放请求投递回固定
     * worker。Session op 失败不释放 session（事务重试决策归调用方），只有
     * 创建失败、封口或 owner 关闭释放；stream op 失败即视为 driver 侧不可恢复
     * 并释放。
     */
    result<MongoOpOutcome> SubmitSession(
        const std::shared_ptr<MongoSessionState>& session,
        MongoOp::Kind kind,
        mongo::TransactionOptions options,
        const CallOptions& call,
        MongoTarget target = {},
        mongo::Document doc = {});
    result<MongoOpOutcome> SubmitStream(
        const std::shared_ptr<MongoChangeStreamState>& stream,
        MongoOp::Kind kind,
        const CallOptions& call);
    void RequestSessionClose(MongoSessionState& session) noexcept;
    void RequestStreamClose(MongoChangeStreamState& stream) noexcept;
    result<void> WaitSessionReleased(const MongoSessionState& session, bbt::coroutine::Deadline deadline);
    result<void> WaitStreamReleased(const MongoChangeStreamState& stream, bbt::coroutine::Deadline deadline);

    /**
     * 统一逻辑关闭入口：校验 → 封口 + 首因 + 唤醒全部挂起业务等待者（未派发 op
     * 立即落定 Closed，已进入 driver 的调用先拿到逻辑终态，迟到结果只消费不交付）。
     * - `Immediate`：封口即返回（`wait_release=false` 时不等任何物理事实）；
     * - `Graceful`：等已提交 op 全部发布逻辑终态（派发后 driver 返回属物理责任）；
     * - `wait_release=true`：在模式工作完成后等同一 absolute deadline 内的真实物理回收
     * （worker 退出 + `JoinWorkers()` + lease 归还，由唯一 finalizer 在 native 线程完成）。
     * 受管协程按 50ms 分片挂起等待，native 宿主域有界等待；join 永不在调用线程执行。
     * Processer 线程上不在协程内返回 InvalidContext；非法选项在副作用前返回 InvalidArgument。
     */
    result<void> Close(const CloseOptions& options);

    /**
     * 非阻塞封口：任意线程、幂等、发布首因；不等待在途 op，不做物理收口。
     */
    void RequestClose(Error reason) noexcept;

    /**
     * 首个关闭原因；封口前为空，封口后固定。
     */
    std::optional<Error> CloseReason() const noexcept;

    /**
     * 旧客户端入口：封口并交后台 finalizer；只有原生宿主等待物理回收。
     * 并发宿主调用等待同一回收终态，不重复 join。需要在受管协程等待物理凭据时，
     * owner 走带有限期限及 wait_release=true 的 Close(CloseOptions)。
     */
    void Close() noexcept;

    /**
     * 物理收口凭据：op 清空 + worker 全退 + join 完成 + lease 归还才返回成功。
     * 前置是先封口（Close/RequestClose），否则 InvalidArgument；**native-only**：
     * 本调用只等 finalizer 的事实（有界 native 等待），不自己 join；协程域改用
     * `Close(wait_release=true)`，否则返回 InvalidContext。到期返回 TimedOut，
     * 保留 worker/op 责任，不用 drain 超时冒充物理释放。
     */
    result<void> WaitStopped(bbt::coroutine::Deadline deadline);

    bool IsClosed() const noexcept { return m_close.IsClosed(); }

    /**
     * owner 是否处于 Running（Start 成功且未进入关闭）。Collection()
     * 用它落实公共契约「owner 必须 Running 才能创建句柄」。
     */
    bool IsRunning() const noexcept { return m_state.load() == kRunning; }

    bbt::coroutine::CoObjectInfo GetObjectInfo() const;

    const mongo::MongoClientOptions& Config() const { return m_config; }

    /**
     * op 生命周期（m_ops_mtx 保护，跨线程可触达）
     * 返回 false 表示 teardown 已快照，调用方按 Closed 拒绝——保证
     * 「已登记必被终态收口」，等待者不会因 close 竞态挂住。
     */
    bool RegisterOp(const std::shared_ptr<MongoOp>& op);
    void UnregisterOp(const std::shared_ptr<MongoOp>& op);

    /**
     * 真实生产状态观测：worker 数（m_live_workers 参与 drain 谓词）。
     * 保留、不门控——Release 下同样可用。同一 owner 多句柄共享同一组 worker。
     */
    std::size_t LiveWorkersForTest() const noexcept { return static_cast<std::size_t>(m_live_workers.load()); }
#ifdef BBT_INFRA_STRINGENT_DEBUG

    /**
     * debug 观测（仅观测数据，整体在宏内）：运行中 driver 调用计数与
     * 峰值由 debug/InfraDebug.hpp 的 MongoRuntimeObservation 维护，
     * 取证存储/锁也随其移出生产对象。Release 下这些访问器不存在。
     */
    std::size_t RunningDriverCallsForTest() const noexcept { return m_obs.running_calls.load(); }

    std::size_t PeakDriverCallsForTest() const noexcept { return m_obs.peak_calls.load(); }

    std::optional<bbt::infra::debug::MongoThreadEvidence> LastDriverThreadEvidenceForTest() const;
#endif

    /**
     * 队列深度观测（m_queue_mtx 保护）：跨集合共享背压用例用它确定
     * 「前一个 op 已占住队列容量」，再提交下一个断言 Overloaded。
     * 读的是真实生产队列 m_queue，Release 下同样可用。
     */
    std::size_t QueuedOpsForTest() const noexcept;

    /**
     * 真实状态观测（m_ops_mtx 保护）：计数已从接纳队列取出、被 worker 接管、
     * 正处 RunDriverCall 入口的 op（读既有 m_ops + MongoOp::phase，不新增运行时
     * 计数或采样）。Release 下同样可用。
     * 边界诚实说明：phase==kRunning 由 worker 在出队后、RunDriverCall 入口前落位，
     * 故它证明「op 已离开队列并被 worker 占用执行槽」，不等同于「已进入 native
     * driver 调用」——native 入口之后的证据仍由既有 debug 观测（RunningGuard）
     * 提供，本访问器不冒充后者。
     */
    std::size_t DriverCallsInFlightForTest() const noexcept;

    /**
     * 关闭链路观测（m_ops_mtx 保护）：启动失败或关闭收口后 io 域已置死，
     * 后续提交一律按 Closed 拒绝。
     */
    bool IoDeadForTest() const noexcept;

    /**
     * 测试注入点：让下一次 Start 的 worker 组在指定位置失败。生产路径不安装，
     * 默认 kSpawnFailNone 不改变行为。kSpawnFailReserve 在 reserve 前失败，
     * 等价 bad_alloc；其余值在第 N 个 worker 创建前失败，等价 std::thread 构造抛
     * system_error，此时已启动 N 个 worker。
     */
    static constexpr std::size_t kSpawnFailNone = static_cast<std::size_t>(-1);
    static constexpr std::size_t kSpawnFailReserve = static_cast<std::size_t>(-2);

    void SetWorkerSpawnFailForTest(std::size_t at) noexcept { m_spawn_fail_at.store(at, std::memory_order_relaxed); }

    /**
     * 测试注入点：让下一次 Start 的前置 finalizer 创建失败（等价线程资源耗尽）。
     * 失败发生在任何 worker 创建之前，生产路径默认 false。
     */
    void SetFinalizerSpawnFailForTest(bool fail) noexcept
    {
        m_finalizer_spawn_fail_for_test.store(fail, std::memory_order_relaxed);
    }

    /**
     * 测试接缝（detail-only）：finalizer 在「Finalize 完成、delete 责任尚未交接」
     * 处停靠，让最后引用归零与交接阶段确定重叠，而不是靠概率撞窗口。停靠门与回收
     * 观察都放在静态存储：引用归零之后已无法经 owner 成员放行，delete 之后连成员
     * 都不存在。生产路径默认不停靠、不观察。
     */
    struct FinalizerReclaimForTest {

        /**
         * 被观察 owner 完成 delete 的次数
         */
        int count{0};

        /**
         * 执行 delete 的线程
         */
        std::thread::id thread{};
    };

    static void SetFinalizerHandoffPauseForTest(bool pause) noexcept;

    /**
     * 等 finalizer 进入停靠点（交接前一刻）；超时返回 false。
     */
    static bool WaitFinalizerHandoffStageForTest(int budget_ms) noexcept;

    /**
     * 观察指定 owner 的真实回收（并重置计数）；传 nullptr 停止观察。
     */
    static void WatchFinalizerReclaimForTest(const MongoRuntime* owner) noexcept;
    static FinalizerReclaimForTest ObservedFinalizerReclaimForTest() noexcept;

private:
    MongoRuntime(mongo::MongoClientOptions config, bbt::coroutine::CoObjectInfo info);

    /**
     * 非协程上下文/已关闭/未启动的公共前置校验。
     */
    result<void> PreCheck() const;

    /**
     * worker 线程域
     */
    void WorkerLoop(std::size_t worker_index) noexcept;

    /**
     * 在同一 worker 上 acquire/use/release client 并执行阻塞调用；
     * 全部 driver/bson 异常分类为契约 Error，不向 worker 抛出。
     */
    using WorkerCursors = std::forward_list<std::shared_ptr<MongoCursorState>>;
    result<MongoOpOutcome> Submit(const std::shared_ptr<MongoOp>& op, const CallOptions& options);
    result<MongoOpOutcome> RunDriverCall(
        MongoOp& op,
        WorkerCursors& cursors,
        WorkerSessions& sessions,
        WorkerStreams& streams) noexcept;
    result<MongoOpOutcome> RunCursorCall(MongoOp& op, WorkerCursors& cursors);
    void ReleaseCursor(MongoCursorState& cursor) noexcept;
    void ReleaseSession(MongoSessionState& session) noexcept;
    void ReleaseStream(MongoChangeStreamState& stream) noexcept;

    /**
     * 完成回投共享 executor 后落定；执行域不可达时 worker 直接落定。
     */
    void Publish(const std::shared_ptr<MongoOp>& op, result<MongoOpOutcome> r);

    /**
     * 关闭链路（Close/finalizer 线程直接执行）
     */
    void Teardown() noexcept;

    /**
     * 一次性 join 既有 worker 组（finalizer 内单次调用）。
     */
    void JoinWorkers() noexcept;

    /**
     * 排空条件（m_io_dead && m_ops 空 && worker 全退）满足时只唤醒 Close 的
     * 排空等待；终态发布归唯一 finalizer，不在此处提前 MarkClosed。
     */
    void DrainNotify() noexcept;

    /**
     * 已登记 op 是否全部发布逻辑终态（派发中 op 的 driver 返回属物理责任）。
     */
    bool AllOpsPublished() const noexcept;

    /**
     * 逻辑发布或物理回收推进后，唤醒等待者复查各自的谓词。
     */
    void WakePublishWaiters() noexcept;

    /**
     * 唯一配对 finalizer：等真实物理落定（在途 driver 返回 + op 清空 +
     * worker 全退）→ join → 归还本 owner lease → 发布终态 MarkClosed。
     * Finalize 单次执行；并发/重复 Close 与析构都阻塞等待同一事实。
     */
    void Finalize() noexcept;
    void FinalizeOnce() noexcept;

    /**
     * 前置准备唯一配对 finalizer 的后台执行者（只在 Start 成功发布前调用）：
     * 线程等待封口/最后引用请求后执行一次 Finalize。成功启动的 owner 因此从启动
     * 当刻起就有确定回收责任，关闭与引用归零都不再依赖临时创建线程。
     */
    bool StartFinalizerThread() noexcept;

    /**
     * 投递封口请求；没有 finalizer 上下文（从未成功启动）返回 false。
     */
    bool SignalFinalizer() noexcept;

    /**
     * finalizer 线程主体：等到封口或最后引用归零 → Finalize → 交还 delete 责任。
     */
    void FinalizerLoop() noexcept;

    /**
     * 等真实物理回收完成（m_close 已 MarkClosed，即 join + lease 归还之后）。
     * 只等前置 finalizer 的事实；没有 finalizer 上下文时封口已同步完成，
     * 不在调用线程执行 join，等待严格受 deadline 约束。
     */
    result<void> WaitPhysicalClose(bbt::coroutine::Deadline deadline);

    /**
     * 自定义删除器：最后一个引用归零时只投递「收口 + delete」请求给前置
     * finalizer；只有从未成功启动（无 worker/在途 driver）或 finalizer 已完成
     * 时才直接释放，任何路径都不在引用归零线程 join。
     */
    static void Dispose(MongoRuntime* self) noexcept;

private:
    friend struct MongoOp;

    mongo::MongoClientOptions m_config;
    bbt::coroutine::CoObjectInfo m_info;
    ManagedCloseState m_close;

    /**
     * 完成回投域
     */
    MongoIoEngine m_engine;
    std::atomic<int> m_state{kCreated};

    /**
     * 生命周期迁移（Start 发布 pool/取运行态、Close 取关闭权）与 finalizer
     * 归还 lease 互斥：同一 m_pool shared_ptr 对象不再被并发赋值/reset
     * （shared_ptr 引用计数的线程安全不覆盖同一对象的并发修改）。
     */
    std::mutex m_lifecycle_mtx;

    /**
     * Start 建立
     */
    std::shared_ptr<MongoPoolLease> m_pool;

    mutable std::mutex m_ops_mtx;
    std::unordered_set<std::shared_ptr<MongoOp>> m_ops;

    /**
     * m_ops_mtx 保护：teardown 后置位
     */
    bool m_io_dead{false};

    /**
     * 测试注入点的当前状态；生产默认 kSpawnFailNone。
     */
    std::atomic<std::size_t> m_spawn_fail_at{kSpawnFailNone};

    /*
     * Finalizer 原生排空等待（m_ops_mtx + 谓词「op 清空且 worker 全退」）。
     */
    std::condition_variable m_drain_cv;

    /*
     * 关闭只封口；每个业务等待者由自己的 op 发布结果时唤醒。
     */
    OperationWaiterRegistry m_waiters;

    /*
     * 关闭进度等待（已提交 op 发布逻辑终态 / 物理回收完成）：Co 域分片等待位 +
     * 宿主线程条件变量。谓词读 m_ops（m_ops_mtx）与 m_close（原子），登记用
     * m_publish_mtx；事件方（Finish、Teardown、finalizer）先落定状态再唤醒，
     * 故「登记后复查谓词」即可闭合丢唤醒窗口（锁序：publish → ops，反向不存在）。
     */
    mutable std::mutex m_publish_mtx;
    std::condition_variable m_publish_cv;
    std::vector<bbt::coroutine::sync::CoWaiter::SPtr> m_publish_waiters;

    /**
     * m_publish_mtx 保护：首个关闭原因
     */
    std::optional<Error> m_reason;

    mutable std::mutex m_queue_mtx;
    std::condition_variable m_queue_cv;

    /**
     * m_queue_mtx 保护
     */
    std::deque<std::shared_ptr<MongoOp>> m_queue;
    bool m_queue_stopping{false};

    std::vector<std::thread> m_workers;

    /**
     * worker 在 loop 顶自增、退出前自减；DrainNotify 据此唤醒 finalizer
     * 的排空等待（不在此发布终态）。
     */
    std::atomic<int> m_live_workers{0};

    /**
     * worker 起跑闩与 join 串行：m_started_workers（m_workers_mtx 保护）只增
     * 不减，Start 等其等于配置数（Close 抢跑时以 state 逃逸，不依赖
     * live_workers==配置数、不会自锁）；m_join_mtx 使并发 Close 的 join
     * 串行，后来者观察到同一 join 事实。
     */
    std::mutex m_workers_mtx;
    std::condition_variable m_workers_cv;
    int m_started_workers{0};
    std::mutex m_join_mtx;

    /**
     * 唯一配对 finalizer 的 once 闩：并发/重复 Close 与析构等待同一事实。
     */
    std::once_flag m_finalize_once;

    /**
     * 前置 finalizer 的握手（m_finalize_mtx 保护请求/完成标志）：
     * - Start 成功前创建线程并置 started；
     * - RequestClose 置 requested；
     * - 最后引用归零置 dispose_requested 并把 delete 责任交给 finalizer；
     * - finalizer 完成 Finalize 后置 done，若已请求 dispose 则自行 delete。
     */
    std::mutex m_finalize_mtx;
    std::condition_variable m_finalize_cv;
    std::atomic_bool m_finalizer_started{false};

    /**
     * m_finalize_mtx 保护
     */
    bool m_finalize_requested{false};

    /**
     * m_finalize_mtx 保护
     */
    bool m_dispose_requested{false};

    /**
     * m_finalize_mtx 保护
     */
    bool m_finalize_done{false};
    std::atomic_bool m_finalizer_spawn_fail_for_test{false};
    std::atomic_bool m_finalized{false};
#ifdef BBT_INFRA_STRINGENT_DEBUG

    /**
     * 仅观测：运行中 driver 调用计数/峰值 + 执行域取证存储与锁，整体收进
     * debug 层组件（Release 下生产对象无这些原子/锁/存储，也无相关符号）。
     */
    bbt::infra::debug::MongoRuntimeObservation m_obs;
#endif

    enum State : int { kCreated, kStarting, kRunning, kClosingOrClosed };
};

// clang-format off
}
// clang-format on
