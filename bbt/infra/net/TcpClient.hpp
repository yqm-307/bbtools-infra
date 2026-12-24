#pragma once

#include <bbt/infra/Export.hpp>

/**
 * @file TcpClient.hpp
 * @brief 在宿主 Engine 上装配出站 TCP 连接来源。
 */
#include <memory>

#include <bbt/infra/net/interface/ISource.hpp>

namespace bbt::infra::net {
class Engine;

/**
 * @brief 复用同代 Engine，既不推进执行域，也不在析构时封口。
 */
class BBT_INFRA_API TcpClient final : public ISource {
public:
    /**
     * @brief 绑定现有 Engine，不启动执行域。
     *
     * @param engine 非空的共享 Engine；为空时抛出 std::invalid_argument。
     */
    explicit TcpClient(std::shared_ptr<Engine> engine);

    ConnectionResult Connect(const Address& address, const bbt::co::WaitOptions& options = {}) override;

    bool IsRunning() const noexcept override;

    bool IsStopped() const noexcept override;

    RoleDomain GetDomain() const noexcept override;

private:
    const std::shared_ptr<Engine> m_engine;
};

// clang-format off
}
// clang-format on
