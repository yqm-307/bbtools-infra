/**
 * @file RelationScope.hpp
 * @brief 采集记录的单一结束责任，可随业务所有权转移。
 */
#pragma once

#include "DiagHooks.hpp"

#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
#include <utility>

namespace bbt::infra::diagnostic_detail {

/**
 * @brief 只持有诊断凭据，不保活业务资源；跨线程转交沿用业务所有权的同步。
 */
class RelationScope {
public:
    RelationScope() noexcept = default;

    explicit RelationScope(RelationToken token, RelationPhase final_phase = RelationPhase::Completed) noexcept :
        m_token(token),
        m_finalPhase(final_phase)
    {
    }

    RelationScope(RelationScope&& other) noexcept :
        m_token(std::exchange(other.m_token, RelationToken{})),
        m_finalPhase(other.m_finalPhase)
    {
    }

    RelationScope& operator=(RelationScope&& other) noexcept
    {
        if (this != &other) {
            End(m_finalPhase);
            m_token = std::exchange(other.m_token, RelationToken{});
            m_finalPhase = other.m_finalPhase;
        }
        return *this;
    }

    ~RelationScope() { End(m_finalPhase); }

    bool Valid() const noexcept { return m_token.valid(); }

    void Update(
        RelationPhase phase,
        std::uint64_t coroutine_id,
        std::uint64_t worker_or_slot_id = 0,
        std::uint64_t queue_wait_ns = 0,
        bool caller_exited = false) const noexcept
    {
        if (Valid()) {
            RecordRelationUpdate(m_token, phase, coroutine_id, worker_or_slot_id, queue_wait_ns, caller_exited);
        }
    }

    void End(RelationPhase phase) noexcept
    {
        if (Valid()) {
            const auto token = std::exchange(m_token, RelationToken{});
            RecordRelationEnd(token, phase);
        }
    }

private:
    RelationToken m_token;
    RelationPhase m_finalPhase{RelationPhase::Completed};
};

// clang-format off
}
// clang-format on
#endif
