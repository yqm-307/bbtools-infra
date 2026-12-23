/**
 * @file Client.hpp
 * @brief 双向 RPC 会话客户端，持有出站连接来源与单一会话 owner。
 *
 * 只装配，不启动 Engine、不拨号。Call/Send 在受管协程内建立或复用
 * 双向 TCP link；会话负责握手、关联、预算、取消与提交后的未知结果。
 * Close 立即封口，Shutdown 等待本 owner 的逻辑责任结算。
 * source 背后的共享网络执行域由宿主关闭。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>

#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/object/interface/ICoObject.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/ObjectLifecycleStats.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/rpc/Options.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>
#include <bbt/infra/rpc/Stats.hpp>
#include <bbt/infra/rpc/Hooks.hpp>

/**
 * 执行底座由应用装配并最终收口。
 */
namespace bbt::infra::net {
class ISource;
}

namespace bbt::infra::rpc {

class CoRpcServer;

namespace detail {
class LinkReleaseProbe;
}

/**
 * detail：会话 owner，定义见 detail/RpcSessionState.hpp
 */
class SessionOwnerState;

/**
 * @brief 非拥有、可跨域保存的 RPC 出站调用转发句柄。
 *
 * 只弱引用底层会话 owner，不延长 CoRpcClient、Engine 或连接寿命，也不能创建、
 * 关闭或销毁 CoRpcClient。仅提供受管协程内的 Call/Send 转发；底层 owner
 * 释放后返回 Closed。
 */
class RpcInvoker {
public:
    RpcInvoker() noexcept = default;

    /**
     * @brief 通过底层 CoRpcClient 发起受管协程出站 Call；owner 已释放时返回 Closed。
     * @throws std::logic_error 在受管协程外调用。
     */
    BBT_INFRA_API bbt_co_async result<Response> Call(
        std::string_view target,
        Request request,
        const CallOptions& options) const;

    /**
     * @brief 通过底层 CoRpcClient 发起受管协程出站 Send；owner 已释放时返回 Closed。
     * @throws std::logic_error 在受管协程外调用。
     */
    BBT_INFRA_API bbt_co_async result<void> Send(
        std::string_view target,
        Request message,
        const SendOptions& options) const;

    /**
     * @brief 底层会话 owner 状态是否已全部销毁（只观测弱引用失效，不代表 CoRpcClient 门面或封口状态）。
     */
    BBT_INFRA_API bool Expired() const noexcept;

private:
    friend class CoRpcClient;
    explicit RpcInvoker(std::weak_ptr<SessionOwnerState> owner) noexcept;
    std::weak_ptr<SessionOwnerState> m_owner;
};

/**
 * @brief 双向 RPC 会话客户端。
 *
 * 校验 options 并持有出站连接来源，不在装配时联网。
 * 创建、使用及最后一次释放均须在受管协程内；宿主只持有网络底座或控制请求。
 */
class CoRpcClient : public bbt::co::CoRuntimeOnly {
public:
    /**
     * @brief 会话 owner 装配：校验 options 并持有出站连接来源。
     *
     * 只装配：不启动 Engine、不建线程、不监听、不拨号。未显式
     * SetTrustedNetworkPlaintext(true) 且当前没有 verifier API 时返回
     * UnsupportedRoute。域外调用直接返回 InvalidContext，不登记对象。
     */
    BBT_INFRA_API static result<std::shared_ptr<CoRpcClient>> Create(
        std::shared_ptr<net::ISource> source,
        ClientOptions options);

    /**
     * @brief 会话出站 RPC 调用（仅在受管协程内调用，调用处标记 `bbt_co_await`）。
     *
     * target 为 "tcp://host:port"（numeric-ip:port，无 DNS）。首次使用经
     * Hello/HelloAck 握手与 epoch 协商建立 provisional session，同 PeerKey
     * 的并发 Call/Send 共用一条双向 link（含本进程 Server 入站接纳的 link）。
     * Call 要求 request.Reply()==Required、Traffic 为 Service/Actor；
     * request_id 为空时为本次尝试生成 ID；显式值原样使用，并须与同一会话代
     * 内其他 Call 的实际关联值不同。它不是业务幂等键。
     *
     * @return 失败错误面：InvalidArgument/InvalidContext/TimedOut/Closed/
     *         Overloaded/UnsupportedRoute/OutcomeUnknown（committed 后无可信终态）。
     * @throws std::logic_error 在受管协程外调用，不接纳工作。
     */
    BBT_INFRA_API bbt_co_async result<Response> Call(
        std::string_view target,
        Request request,
        const CallOptions& options);

    /**
     * @brief 会话出站单向发送（仅受管协程内调用）。
     *
     * Send 要求 request.Reply()==None、Traffic 为 Service/Actor；
     * message_id 为空时为本次尝试生成 ID；显式值原样使用，并须与同一会话代
     * 内其他 Send 的实际关联值不同。RequireRemoteAcceptance
     * 编码为 acceptance_requested presence；true 时等到远端 admission
     * 成功（或拒绝）的 SendAccepted 才返回。false 在本地 lane 接纳后返回。
     * @throws std::logic_error 在受管协程外调用，不接纳工作。
     */
    BBT_INFRA_API bbt_co_async result<void> Send(std::string_view target, Request message, const SendOptions& options);

    /**
     * @brief 本 owner 实例的受控检查点控制器。
     *
     * 返回同一 owner 的共享 handle；handle 只
     * 持有有界的控制状态，不延长 owner、Engine、连接或业务对象的寿命。
     * 注册、注销、快照与故障动作的语义见 bbt/infra/rpc/Hooks.hpp。
     */
    BBT_INFRA_API std::shared_ptr<SessionHooks> Hooks() const noexcept;

    /**
     * @brief 获取非拥有出站转发句柄，供原生宿主与协程业务间传递调用能力而不延长 owner 寿命。
     */
    BBT_INFRA_API RpcInvoker Invoker() const noexcept;

    /**
     * @brief 会话 owner 观测快照（owner 汇总）。
     *
     * 逐 peer/epoch/link 观测缺口见 docs/decisions/0014-app-session.md；
     * 本结构不声称完整 AppSession 监控。
     */
    BBT_INFRA_API ClientStats Stats() const noexcept;

    /**
     * @brief Returns the identity assigned when this client was created.
     */
    BBT_INFRA_API bbt::co::CoObjectInfo GetObjectInfo() const noexcept;

    /**
     * @brief Returns process-lifetime counts of client creation and destruction, not logical closure.
     */
    BBT_INFRA_API static ObjectLifecycleStats LifecycleStats() noexcept;

    BBT_INFRA_API ~CoRpcClient() noexcept;
    CoRpcClient(const CoRpcClient&) = delete;
    CoRpcClient& operator=(const CoRpcClient&) = delete;

    /**
     * @brief 在受管协程内立即封口并失败在途调用；保留首因，不等待物理回收。
     * 域外返回 InvalidContext，不改变状态。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * 拒新后在受管协程内限时等待已接纳调用结算；超时不升级为立即关闭。
     */
    BBT_INFRA_API bbt_co_async result<void> Shutdown(
        bbt::co::Deadline deadline,
        std::optional<Error> reason = std::nullopt);

    /**
     * @brief 查询当前是否已逻辑封口。
     */
    BBT_INFRA_API bool IsClosed() const noexcept;

    /**
     * @brief 已发布的首个关闭原因；未发布为空。
     */
    BBT_INFRA_API std::optional<Error> CloseReason() const noexcept;

private:
    explicit CoRpcClient(std::shared_ptr<SessionOwnerState> owner) noexcept;

    /**
     * CoRpcServer::Create 注入 session_owner 取 m_owner
     */
    friend class CoRpcServer;
    friend class detail::LinkReleaseProbe;
    std::shared_ptr<SessionOwnerState> m_owner;
    bbt::co::CoObjectInfo m_info;
    bool m_counted{false};
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    [[maybe_unused]] std::uint8_t m_diag_flag : 1;
#endif
};

// clang-format off
}
// clang-format on
