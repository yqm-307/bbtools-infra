#pragma once

#include <atomic>
#include <cstdint>
#include <mutex>

namespace bbt::infra {

/**
 * @brief Process-lifetime counts of successfully created objects and their actual destruction.
 */
struct ObjectLifecycleStats {
    uint64_t created_total{0};
    uint64_t destroyed_total{0};
    uint64_t alive{0};
    uint64_t peak_alive{0};
};

namespace detail {

/**
 * @brief Serializes updates and snapshots so the four lifecycle counts agree.
 */
class LifecycleCounterBucket {
public:
    void OnCreate() noexcept
    {
        std::lock_guard lock(m_mutex);
        ++m_stats.created_total;
        if (++m_stats.alive > m_stats.peak_alive) {
            m_stats.peak_alive = m_stats.alive;
        }
    }

    void OnDestroy() noexcept
    {
        std::lock_guard lock(m_mutex);
        ++m_stats.destroyed_total;
        --m_stats.alive;
    }

    ObjectLifecycleStats Snapshot() const noexcept
    {
        std::lock_guard lock(m_mutex);
        return m_stats;
    }

private:
    mutable std::mutex m_mutex;
    ObjectLifecycleStats m_stats;
};

// clang-format off
}
}
// clang-format on
