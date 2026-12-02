#pragma once

/**
 * @file IAcceptor.hpp
 * @brief 协议所见的入站连接接纳与封口。
 */
#include <system_error>
#include <vector>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/infra/CloseOptions.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/ConnectionResult.hpp>
#include <bbt/infra/net/RoleDomain.hpp>

namespace bbt::infra::net {

/**
 * @brief 交付入站连接；不持有或排空已交付的协议会话。
 */
class IAcceptor {
public:
    virtual ~IAcceptor() = default;

    /**
     * @brief 仅受管协程可调用；成功时移交关闭责任。
     *
     * @param options 本次接纳的绝对期限和取消条件，不影响其他等待者。
     * @return 已交付连接与回收凭据，或本次等待的错误。
     */
    virtual ConnectionResult Accept(const bbt::coroutine::WaitOptions& options = {}) = 0;

    /**
     * @brief 不可逆地停止新接纳，不关闭已交付连接；不等待、幂等。
     */
    virtual void StopAccepting() noexcept = 0;

    /**
     * @brief 请求关闭 listener、唤醒接纳等待者并回收未交付资源；不关闭已交付连接。
     *
     * @param options 仅支持不等待且不带协议原因的 Immediate；其他输入在封口前拒绝。
     * @return 空表示已请求封口，不代表物理完成；不支持的输入返回 invalid_argument。
     */
    virtual std::error_code Close(const CloseOptions& options = {}) noexcept = 0;

    /**
     * @brief 观察 listener 已物理关闭且接纳等待者已唤醒；不是连接回收凭据。
     */
    virtual bool AcceptingStopped() const noexcept = 0;

    /**
     * @brief 观察接纳执行域是否已进入运行状态；不是接纳成功保证。
     */
    virtual bool IsRunning() const noexcept = 0;

    /**
     * @brief 观察入站连接交付是否已配置。
     *
     * 仅观察配置。执行域状态、监听地址与封口由各自的查询接口报告。
     */
    virtual bool IsDeliveryConfigured() const noexcept = 0;

    /**
     * @brief 查询实际绑定地址，不改变监听状态。
     *
     * @param out 地址快照；查询失败时不改写。
     * @return 空表示取得快照；完整地址仅在进入运行状态后可用。
     */
    virtual std::error_code LocalAddresses(std::vector<Address>& out) const = 0;

    /**
     * @brief 返回用于装配校验的身份，不暴露执行设施。
     */
    virtual RoleDomain GetDomain() const noexcept = 0;
};

// clang-format off
}
// clang-format on