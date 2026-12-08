#pragma once
#include <bbt/infra/CloseOptions.hpp>

/**
 * @file TcpConnectionHandle.hpp
 * @brief TCP 连接的 IConnection 实现。纯值包装，不复制状态。
 *
 * 只持有共享 Connection，不另建接收存储、发送队列或关闭状态。
 */
#include <cstdint>
#include <string>
#include <system_error>
#include <tuple>

#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/infra/net/Buffer.hpp>
#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/IConnection.hpp>
#include <bbt/infra/net/Types.hpp>

namespace bbt::infra::net {

/**
 * @brief IConnection 的 TCP 实现：持有 共享连接的纯转发视图。
 */
class TcpConnectionHandle final : public IConnection {
public:
    /**
     * @brief 构造无效视图；不持 socket，不承担资源责任。
     */
    TcpConnectionHandle() = default;

    /**
     * @brief 以既有连接句柄构造视图，共享同一状态而不复制；explicit 防隐式转换。
     */
    explicit TcpConnectionHandle(std::shared_ptr<Connection> connection) noexcept;

    /**
     * @brief 析构不隐式 Close(Immediate)，也不等物理回收。
     */
    ~TcpConnectionHandle() override = default;

    /**
     * 以下每个 override 完整继承 IConnection 的域/挂起/所有权/错误契约。
     * @brief 暴露 IConnection 的 tuple 等待读取重载。
     *
     * @param options 本次等待的选项；deadline 只约束本次等待。
     * @return 包含读取缓冲区和错误码的 tuple；失败时缓冲区为空。
     */
    using IConnection::CoRead;

    /**
     * @brief 暴露 IConnection 的 tuple 非等待读取重载。
     *
     * @return 包含读取缓冲区和错误码的 tuple；失败时缓冲区为空。
     */
    using IConnection::TryRead;

    /**
     * @brief 非等待复制读取；契约见 IConnection::TryRead。
     */
    std::error_code TryRead(Buffer& out) override;

    /**
     * @brief 协程等待复制读取；契约见 IConnection::CoRead。
     */
    std::error_code CoRead(Buffer& out, const bbt::coroutine::WaitOptions& options = {}) override;

    /**
     * @brief 非挂起提交写；契约见 IConnection::AsyncWrite。
     */
    std::error_code AsyncWrite(std::string data) override;

    /**
     * @brief 协程内组合等待写；契约见 IConnection::CoWrite。
     */
    std::tuple<std::size_t, std::error_code> CoWrite(
        std::string data,
        const bbt::coroutine::WaitOptions& options = {}) override;

    /**
     * @brief 按选项发起封口或只观察逻辑终态。
     */
    std::error_code Close(const ConnectionCloseOptions& options = {}, std::error_code reason = {}) override;

    /**
     * @brief 返回状态投影副本；契约见 IConnection::Status。
     */
    ConnectionStatus Status() const override;

    /**
     * @brief 返回同一连接的共享引用；无效时为空。
     */
    std::shared_ptr<Connection> Raw() const noexcept;

private:
    /* 唯一的共享值句柄，没有第二数据队列或关闭槽 */
    std::shared_ptr<Connection> m_conn;
};

// clang-format off
}
// clang-format on
