#pragma once

#include <bbt/infra/Export.hpp>

/**
 * @file TcpServer.hpp
 * @brief 在宿主 Engine 上装配 TCP listener 的协程接纳面。
 */
#include <cstddef>
#include <memory>

#include <bbt/infra/net/interface/IAcceptor.hpp>

namespace bbt::infra::net {
class Engine;

/**
 * @brief 复用同代 Engine 的 listener 和有界交付队列；析构不隐式封口。
 */
class BBT_INFRA_API TcpServer final : public IAcceptor {
public:
    /**
     * @brief 绑定现有 Engine，不启动执行域。
     *
     * @param engine 非空的共享 Engine；为空时抛出 std::invalid_argument。
     */
    explicit TcpServer(std::shared_ptr<Engine> engine);

    /**
     * @brief 宿主在 Run 前配置同代的有界交付队列。
     *
     * @param capacity 交付槽位数，必须非零。
     * @return 保留 Engine 的参数和阶段错误；配置成功不表示 listener 已启动。
     */
    std::error_code EnableAcceptHandoff(std::size_t capacity);

    ConnectionResult Accept(const bbt::co::WaitOptions& options = {}) override;

    void Close() noexcept override;

    std::error_code LocalAddresses(std::vector<Address>& out) const override;

    RoleDomain GetDomain() const noexcept override;

private:
    const std::shared_ptr<Engine> m_engine;
};

// clang-format off
}
// clang-format on
