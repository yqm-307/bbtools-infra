#pragma once

#include <atomic>
#include <memory>
#include <system_error>
#include <utility>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/IConnection.hpp>

namespace bbt::infra::net {

class Connection;

/**
 * @brief 一次物理拨号预留，成功交付后由最外层 adapter 归还。
 *
 * 未交付时由 net owner 持有，直到 fd 实际回收。该类型只可移动。
 */
class PhysicalDialReservation {
public:
    PhysicalDialReservation() noexcept = default;

    PhysicalDialReservation(PhysicalDialReservation&&) noexcept = default;

    PhysicalDialReservation& operator=(PhysicalDialReservation&& other) noexcept
    {
        if (this != &other) {
            Reset();
            m_count = std::move(other.m_count);
        }
        return *this;
    }

    ~PhysicalDialReservation() { Reset(); }

    void Reset() noexcept { Release(m_count); }

private:
    friend class Connection;
    friend class PhysicalDialBudget;

    explicit PhysicalDialReservation(std::shared_ptr<std::atomic_size_t> count) noexcept :
        m_count(std::move(count))
    {
        m_count->fetch_add(1, std::memory_order_relaxed);
    }

    static PhysicalDialReservation Adopt(std::shared_ptr<std::atomic_size_t> count) noexcept
    {
        PhysicalDialReservation reservation;
        reservation.m_count = std::move(count);
        return reservation;
    }

    std::shared_ptr<std::atomic_size_t> Transfer() noexcept { return std::move(m_count); }

    static void Release(std::shared_ptr<std::atomic_size_t>& count) noexcept
    {
        if (auto value = std::atomic_exchange_explicit(&count, {}, std::memory_order_acq_rel))
            value->fetch_sub(1, std::memory_order_release);
    }

    std::shared_ptr<std::atomic_size_t> m_count;
};

/**
 * @brief adapter-owned physical budget used to create one reservation per operation.
 */
class PhysicalDialBudget {
public:
    PhysicalDialBudget() :
        m_count(std::make_shared<std::atomic_size_t>(0))
    {
    }

    bool Empty() const noexcept { return m_count->load(std::memory_order_acquire) == 0; }

    PhysicalDialReservation Reserve() const noexcept { return PhysicalDialReservation(m_count); }

private:
    std::shared_ptr<std::atomic_size_t> m_count;
};

struct PhysicalDialResult {
    std::error_code error;
    std::shared_ptr<IConnection> connection;

    /* 声明支持 TLS 交接的来源在成功时提供实际持有 socket 的连接。 */
    std::shared_ptr<Connection> transport;
    PhysicalDialReservation reservation;
};

/**
 * @brief optional capability for sources that can account physical dial ownership.
 */
class IPhysicalDialSource {
public:
    virtual ~IPhysicalDialSource() = default;

    /**
     * @brief Whether successful results include the actual owner Connection.
     */
    virtual bool SupportsTransportHandoff() const noexcept = 0;

    virtual PhysicalDialResult ConnectPhysical(
        const Address& address,
        const bbt::coroutine::WaitOptions& options,
        PhysicalDialReservation reservation) = 0;
};

// clang-format off
}
// clang-format on
