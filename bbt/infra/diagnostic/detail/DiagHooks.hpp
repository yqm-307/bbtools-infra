/**
 * @file DiagHooks.hpp
 * @brief Infra adapter 内部采集入口；失败不参与业务结果裁决。
 */
#pragma once

#include <string_view>
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
#include <atomic>
#endif

#include <bbt/infra/diagnostic/Diagnostics.hpp>

namespace bbt::infra::diagnostic_detail {

using diagnostics::RelationKind;
using diagnostics::RelationPhase;

/**
 * @brief 不持有资源的记录凭据；跨窗口或槽位复用后失效。
 */
struct RelationToken {
    std::uint64_t generation{0};
    std::uint64_t record_gen{0};
    std::uint16_t shard{0};
    std::uint16_t slot{0};

    bool valid() const noexcept { return record_gen != 0; }
};

#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
extern std::atomic<std::uint64_t> g_infra_diag_active_generation;

inline bool CaptureEnabled() noexcept
{
    return g_infra_diag_active_generation.load(std::memory_order_acquire) != 0;
}

/**
 * @brief 生成进程内单调标识，不依赖采集窗口；热路径先检查 CaptureEnabled。
 */
std::uint64_t NextResourceGen() noexcept;
std::uint64_t NextAttemptId() noexcept;

/**
 * @brief 尝试登记当前关系；tag 只能是固定标签，不得来自地址、报文、凭据或业务数据。
 */
RelationToken RecordRelationBegin(
    RelationKind kind,
    RelationPhase phase,
    std::uint64_t resource_id,
    std::uint64_t resource_gen,
    std::uint64_t local_attempt_id,
    std::uint64_t coroutine_id,
    std::uint64_t worker_or_slot_id,
    std::uint64_t bytes_pending,
    bool shared_resource,
    std::string_view tag) noexcept;

void RecordRelationUpdate(
    const RelationToken& token,
    RelationPhase phase,
    std::uint64_t coroutine_id,
    std::uint64_t worker_or_slot_id,
    std::uint64_t queue_wait_ns,
    bool caller_exited) noexcept;

/**
 * @brief 结束当前关系；即使终态样本未被采集也不再保留活跃关系。
 */
void RecordRelationEnd(const RelationToken& token, RelationPhase final_phase) noexcept;
#else
inline constexpr bool CaptureEnabled() noexcept
{
    return false;
}

inline std::uint64_t NextResourceGen() noexcept
{
    return 0;
}

inline std::uint64_t NextAttemptId() noexcept
{
    return 0;
}

inline RelationToken RecordRelationBegin(
    RelationKind,
    RelationPhase,
    std::uint64_t,
    std::uint64_t,
    std::uint64_t,
    std::uint64_t,
    std::uint64_t,
    std::uint64_t,
    bool,
    std::string_view) noexcept
{
    return {};
}

inline void RecordRelationUpdate(
    const RelationToken&,
    RelationPhase,
    std::uint64_t,
    std::uint64_t,
    std::uint64_t,
    bool) noexcept
{
}

inline void RecordRelationEnd(const RelationToken&, RelationPhase) noexcept {}
#endif

// clang-format off
}
// clang-format on
