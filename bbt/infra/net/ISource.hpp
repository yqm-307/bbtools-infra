#pragma once

/**
 * @file ISource.hpp
 * @brief 协议所见的出站连接来源。
 */
#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/IConnection.hpp>
#include <bbt/infra/net/PhysicalDial.hpp>
#include <bbt/infra/net/RoleDomain.hpp>

namespace bbt::infra::net {

/**
 * @brief 交付出站连接，不承担协议池、重试或业务生命周期。
 */
class ISource {
public:
    virtual ~ISource() = default;

    /**
     * @brief 仅受管协程可调用；成功时移交关闭责任，不自动重试。
     *
     * @param address 本次连接的目标地址。
     * @param options 本次建连共用的绝对期限和取消条件。
     * @return 成功时交付连接；失败时返回错误码和空指针。
     */
    virtual ConnectionResult Connect(const Address& address, const bbt::coroutine::WaitOptions& options = {}) = 0;

    /**
     * @brief 观察出站域是否已发布 Running；未启动、收口或已停止均为 false。
     */
    virtual bool IsRunning() const noexcept = 0;

    /**
     * @brief 观察出站域是否已终止；尚未启动不算终止。
     */
    virtual bool IsStopped() const noexcept = 0;

    /**
     * @brief 返回用于装配校验的身份，不暴露执行设施。
     */
    virtual RoleDomain GetDomain() const noexcept = 0;
};

// clang-format off
}
// clang-format on