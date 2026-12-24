/**
 * @file Diagnostics.hpp
 * @brief Infra 进程内按需诊断的控制与值快照接口。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

/**
 * @brief 独立控制 infra 的诊断窗口，不影响基础统计或资源生命周期。
 */
namespace bbt::infra::diagnostics {

/**
 * @brief 控制或查询结果；Busy 表示竞争或诊断资源暂不可用，可稍后重试。
 */
enum class SwitchStatus : std::uint8_t { Ok, NotCompiled, InvalidArgument, Busy };

/**
 * @brief 进程级采集窗口及每分片采样上限。
 *
 * duration 必须为正，超过 30 秒按 30 秒处理。
 */
struct EnableOptions {
    std::chrono::milliseconds duration{std::chrono::seconds{30}};

    /* 每个分片的一秒额度；0 表示不记录样本。 */
    std::uint32_t max_samples_per_sec_per_shard{4096};
};

/**
 * @brief 编译状态、最近一次窗口和进程级诊断资源用量。
 *
 * 时间戳是进程内单调时钟的纳秒值；从未开启时窗口代次和时间戳为 0。
 * 主动停采保留窗口元数据；expired 仅表示窗口到期。memory_used_bytes
 * 只统计常驻工作区，首次成功开启前为 0，停采后保留以供复用。
 * dropped_total 从进程启动累计，不随窗口重置。
 */
struct ControlStatus {
    bool compiled{false};
    bool enabled{false};
    bool expired{false};
    std::uint64_t generation{0};
    std::uint64_t window_start_ns{0};
    std::uint64_t window_deadline_ns{0};
    std::uint64_t memory_budget_bytes{0};
    std::uint64_t memory_used_bytes{0};
    std::uint64_t dropped_total{0};
};

/**
 * @brief 开启新一代采集窗口，成功时使上一代记录不可见。
 *
 * @param options 窗口时长和每分片采样率。
 * @return 成功或未编入；非正时长返回 InvalidArgument，控制竞争或分配失败返回 Busy。
 */
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
BBT_INFRA_API
#endif
SwitchStatus Enable(const EnableOptions& options = {}) noexcept;

/**
 * @brief 幂等停采并使当前窗口记录不可见；不等待在途采集或查询退出。
 *
 * @return 成功、未编入或控制竞争时的 Busy。
 */
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
BBT_INFRA_API
#endif
SwitchStatus Disable() noexcept;

/**
 * @brief 读取当前诊断开关、最近窗口的时间边界和工作区用量。
 *
 * @return 控制状态；未编入时 compiled 为 false。
 */
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
BBT_INFRA_API
#endif
ControlStatus Status() noexcept;

/**
 * @brief Infra 本地资源关系或协议尝试的类别。
 */
enum class RelationKind : std::uint8_t {
    Unknown,
    NetIoWait,
    HttpPoolBorrow,
    HttpServerAttempt,
    RpcInboundAttempt,
    RpcOutboundCall,
    RedisPoolBorrow,
    MongoOpExecution,
    ConfigWatchPoll
};

/**
 * @brief 关系阶段，区分排队、执行、调用方退出和最终回收。
 */
enum class RelationPhase : std::uint8_t {
    Queued,
    Dialing,
    Active,
    Handling,
    Replying,
    Streaming,
    WaitingReply,
    CallerExitedInDriver,
    LeaseHeld,
    Completed,
    Retired
};

/**
 * @brief 有界查询选项；指定的过滤条件同时生效。
 *
 * max_items 对两个结果集合合计生效，上限为 100 项。
 */
struct QueryOptions {
    std::size_t max_items{100};

    /* 汇总预算限制在 [0, 100] 毫秒。 */
    std::chrono::milliseconds timeout{std::chrono::milliseconds{100}};

    std::optional<RelationKind> kind_filter;

    /* 0 表示不过滤对应的标识。 */
    std::uint64_t coroutine_id_filter{0};
    std::uint64_t resource_id_filter{0};
    std::uint64_t local_attempt_id_filter{0};
};

/**
 * @brief 采集到的一条本地关系；复制记录不会保活任何资源。
 *
 * 标识仅在进程内有意义，0 表示未知或不适用；resource_id 不是原生 fd。
 * 绝对时间戳使用与 ControlStatus 相同的时钟，等待时长也以纳秒计。
 */
struct RelationRecord {
    std::uint64_t generation{0};
    std::uint64_t record_gen{0};
    RelationKind kind{RelationKind::Unknown};
    RelationPhase phase{RelationPhase::Active};
    std::uint64_t resource_id{0};
    std::uint64_t resource_gen{0};
    std::uint64_t local_attempt_id{0};
    std::uint64_t coroutine_id{0};
    std::uint64_t worker_or_slot_id{0};
    std::uint64_t start_ns{0};
    std::uint64_t updated_ns{0};
    std::uint64_t queue_wait_ns{0};
    std::uint64_t bytes_pending{0};
    bool shared_resource{false};
    bool caller_exited{false};

    /* 固定的非敏感标签，最多 47 字节并以 NUL 结尾。 */
    char tag[48]{};
};

/**
 * @brief 当前关系和窗口内近期终态的有界值副本，不是全局同时刻。
 *
 * partial 表示因竞争、截断、超时或换代而不完整；采集丢弃单独计入
 * dropped_total，口径与 ControlStatus 一致。活跃关系优先于近期事件，
 * 近期事件只在同一分片内按新到旧排列。停采时不返回上一代记录。
 */
struct RelationSnapshot {
    SwitchStatus status{SwitchStatus::NotCompiled};
    std::uint64_t generation{0};
    std::uint64_t snapshot_ns{0};

    /* 窗口开启至汇总起点的纳秒数，停采时为 0。 */
    std::uint64_t window_duration_ns{0};
    std::uint64_t dropped_total{0};
    bool partial{false};
    bool timed_out{false};
    std::vector<RelationRecord> active_relations;
    std::vector<RelationRecord> recent_events;
};

/**
 * @brief 按过滤条件复制当前代的关系，不等待繁忙分片。
 *
 * @param opts 数量、时间预算和过滤条件。
 * @return 窗口关闭时返回成功的空快照，未编入返回 NotCompiled，并发限额或资源不足返回 Busy。
 */
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
BBT_INFRA_API
#endif
RelationSnapshot QueryRelations(const QueryOptions& opts = {}) noexcept;

#ifndef BBT_INFRA_ENABLE_DIAGNOSTICS
inline SwitchStatus Enable(const EnableOptions&) noexcept
{
    return SwitchStatus::NotCompiled;
}

inline SwitchStatus Disable() noexcept
{
    return SwitchStatus::NotCompiled;
}

inline ControlStatus Status() noexcept
{
    return {};
}

inline RelationSnapshot QueryRelations(const QueryOptions&) noexcept
{
    return {};
}
#endif

// clang-format off
}
// clang-format on
