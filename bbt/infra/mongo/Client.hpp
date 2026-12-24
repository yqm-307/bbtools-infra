/**
 * @brief Mongo 客户端及其资源生命周期。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/Database.hpp>
#include <bbt/infra/mongo/Types.hpp>
#include <bbt/infra/mongo/Session.hpp>

namespace bbt::infra::mongo_detail {
class MongoCollImpl;
class MongoRuntime;
// clang-format off
}
// clang-format on

namespace bbt::infra::mongo {

/**
 * @brief 单个客户端的 worker、队列和操作统计。
 *
 * `submitted_total` 只计成功入队的操作。结果计数来自执行域返回给调用者的结果，
 * 不含执行域外的参数或句柄校验。过载及入队前关闭单独计数；超时和取消也计入失败。
 */
struct MongoStats {
    std::size_t configured_workers{0};
    std::size_t live_workers{0};

    /* 正在执行操作或处理其 driver 收尾的 worker 数。 */
    std::size_t busy_workers{0};
    std::size_t queue_capacity{0};
    std::size_t queued_ops{0};

    /* worker 已接手且逻辑终态尚未被认领的操作数。 */
    std::size_t inflight_ops{0};

    /* 逻辑终态已被认领，队列或 worker 尚未释放的操作数。 */
    std::size_t pending_reclaim_ops{0};
    bool running{false};
    bool closed{false};
    std::uint64_t submitted_total{0};
    std::uint64_t completed_total{0};
    std::uint64_t failed_total{0};
    std::uint64_t timed_out_total{0};
    std::uint64_t cancelled_total{0};
    std::uint64_t rejected_overloaded_total{0};
    std::uint64_t rejected_closed_total{0};

    /* worker 完成 driver 收尾时，逻辑终态已被其他路径认领的操作数。 */
    std::uint64_t late_driver_reclaimed_total{0};
};

/**
 * @brief 一个客户端拥有一个执行域，所有库和集合句柄共享其接纳与关闭状态。
 *
 * Create 只校验配置；Start 成功后才接受新句柄。句柄保活客户端，显式 Close
 * 封口整个层级。析构只封口，不等待 worker 退出。
 */
class MongoClient final : public std::enable_shared_from_this<MongoClient> {
public:
    /**
     * @brief 校验配置并装配客户端实例；不启动 worker、不发起网络连接。
     *
     * @param options 连接 URI、池限额与超时配置
     * @return 成功返回客户端实例；配置非法或对象信息初始化失败时返回错误
     */
    BBT_INFRA_API static result<std::shared_ptr<MongoClient>> Create(MongoClientOptions options);
    BBT_INFRA_API ~MongoClient();

    MongoClient(const MongoClient&) = delete;
    MongoClient& operator=(const MongoClient&) = delete;

    /**
     * @brief 启动客户端内部执行域与 worker；成功后才接受数据库与集合句柄。
     *
     * @return 已启动、已关闭或启动失败时返回错误
     */
    BBT_INFRA_API result<void> Start();

    /**
     * @brief 只校验名称和客户端状态，不发起网络操作。
     */
    BBT_INFRA_API result<std::shared_ptr<Database>> GetDatabase(std::string name);

    /**
     * @brief 创建 client 级 Session（调用前标记 bbt_co_await）。
     *
     * 创建在某个 worker 上完成并固定 session 亲和；concern 校验失败为
     * InvalidArgument，owner 未启动/关闭按句柄接纳拒绝；后端不可达时
     * session 池申请按 server selection 超时上界返回 Unavailable。
     */
    BBT_INFRA_API bbt_co_async result<std::shared_ptr<Session>> StartSession(
        const SessionOptions& options,
        const CallOptions& call);

    /**
     * @brief 创建 client 级 change stream，事件覆盖所有数据库（调用前标记 bbt_co_await）。
     */
    BBT_INFRA_API bbt_co_async result<std::shared_ptr<ChangeStream>> Watch(
        const ChangeStreamOptions& options,
        const CallOptions& call);

    /**
     * 立即封口并通知自有 worker 收尾，不等待 worker 或驱动调用退出。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * 封口并等待 native finalizer 完成 worker join 与 lease 归还，直到有限绝对期限。
     * 协程只等待完成信号；并发 Close 不打断此等待，首因固定。
     */
    BBT_INFRA_API result<void> Shutdown(bbt::co::Deadline deadline, std::optional<Error> reason = std::nullopt);

    /**
     * @brief 查询客户端是否已封口并完成 worker 与 lease 回收。
     */
    BBT_INFRA_API bool IsClosed() const noexcept;

    /**
     * @brief 返回首个发布的关闭原因；尚未关闭时为空。
     */
    BBT_INFRA_API std::optional<Error> CloseReason() const noexcept;

    /**
     * @brief 在任意线程采样；字段独立读取，不用于关闭或准入仲裁。
     *
     * @return 本实例的实时用量及单调累计计数；closed 与 IsClosed() 同义。
     */
    BBT_INFRA_API MongoStats Stats() const noexcept;

private:
    friend class Database;
    friend class mongo_detail::MongoCollImpl;
    friend class mongo_detail::MongoRuntime;

    explicit MongoClient(std::shared_ptr<mongo_detail::MongoRuntime> runtime);

    const std::shared_ptr<mongo_detail::MongoRuntime> m_runtime;
};

// clang-format off
}
// clang-format on
