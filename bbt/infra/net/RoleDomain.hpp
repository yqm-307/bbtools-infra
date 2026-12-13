#pragma once

/**
 * @file RoleDomain.hpp
 * @brief 用于装配校验的非拥有执行域身份。
 */
#include <memory>

namespace bbt::infra::net {

/**
 * @brief 可比较但不可解引用的网络执行域身份；不会延长执行域的寿命。
 */
class RoleDomain {
public:
    RoleDomain() = default;

    /**
     * @brief 仅当两个身份指向同一个仍存活的网络执行域时返回 true。
     *
     * @param other 待比较的身份。默认或过期身份不能通过装配校验。
     * @return 是否同域；不表示该域已启动或仍接纳新操作。
     */
    bool SameDomain(const RoleDomain& other) const noexcept
    {
        return !m_owner.expired() && !m_owner.owner_before(other.m_owner) && !other.m_owner.owner_before(m_owner);
    }

private:
    friend class TcpClient;
    friend class TcpServer;

    explicit RoleDomain(const std::shared_ptr<const void>& owner) noexcept :
        m_owner(owner)
    {
    }

    std::weak_ptr<const void> m_owner;
};

// clang-format off
}
// clang-format on
