/**
 * @file Server.hpp
 * @brief 双向 RPC 会话入站服务端，与 CoRpcClient 共享会话 owner。
 *
 * 接纳、路由、回复与写责任由会话台账管理；上层提供同步 admission
 * handler 或可挂起的注册路由。Close 立即封口，Shutdown 逻辑排空。
 * Engine 的运行与收口归应用。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/object/interface/ICoObject.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/ObjectLifecycleStats.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/rpc/Admission.hpp>
#include <bbt/infra/rpc/Options.hpp>
#include <bbt/infra/rpc/Stats.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>

namespace bbt::infra::net {
class IAcceptor;
}

namespace bbt::infra::rpc {

class CoRpcClient;
class CoRpcServer;

/**
 * detail：会话入站状态，定义见 detail/RpcSessionState.hpp
 */
class ServerState;

namespace detail {

/**
 * 完整定义见 detail/SessionTestAccess.hpp。
 */
struct ServerLedger;

/**
 * 测试接缝：读取会话入站台账快照（仅测试使用）。
 */
bbt_co_domain_only ServerLedger ServerLedgerForTest(const CoRpcServer& server) noexcept;
// clang-format off
}
// clang-format on

/**
 * @brief 双向 RPC 会话入站服务端。
 *
 * 装配时校验接纳角色与出站来源同域、CoRpcClient owner、admission handler 与 options，
 * 不监听、不建线程。受管协程负责创建、启动和最后一次释放，原生宿主负责回收 Engine。
 */
class CoRpcServer : public bbt::co::CoRuntimeOnly {
public:
    /**
     * @brief 路由处理器：接收一个 owning Request，返回可挂起的 Response。
     *
     * Server 只负责路由、限流和回复提交；Mailbox、业务调度和 handler 的内部
     * 并发策略由上层负责。回调捕获对象的寿命由注册方保证。
     */
    using RpcHandler = std::function<result<Response>(Request)>;

    /**
     * @brief 单路由令牌桶配置；两个字段都为零表示不启用限流。
     *
     * 启用时 burst_tokens 必须大于零，refill_per_second 必须为有限正数。
     */
    struct RouteOptions {
        std::size_t burst_tokens{0};
        double refill_per_second{0.0};
    };

    /**
     * @brief 双向会话 Server 装配。
     *
     * acceptor 必须与 session_owner 的出站来源具有相同且有效的执行域身份，
     * 否则返回 InvalidArgument。session_owner 必须启用 trusted-network 明文模式；
     * handler 非空，options.Validate() 通过。监听配置、交付队列与执行设施归宿主；
     * Create 只装配，不启动监听、不建线程。域外返回 InvalidContext，不登记对象。
     * Server 不另建 session registry——完成握手的入站 link 交给同一
     * session_owner（CoRpcClient owner），实现一条双向 link 的 Call/Send 复用。
     */
    BBT_INFRA_API static result<std::shared_ptr<CoRpcServer>> Create(
        std::shared_ptr<net::IAcceptor> acceptor,
        std::shared_ptr<CoRpcClient> session_owner,
        AdmissionHandler admission_handler,
        ServerOptions options);

    /**
     * @brief 注册一条 service/method 路由。
     *
     * rpc_name 使用 `service/method` 形式。重复注册返回 InvalidArgument；
     * 运行中的 Server 允许更新其它路由，但不会影响已经取出 handler 的调用。
     * 已注册路由接收 `ReplyMode::Required` 的 Call；Send 继续交给 framework
     * admission handler。
     */
    BBT_INFRA_API result<void> RegisterRpc(std::string rpc_name, RpcHandler handler);

    /**
     * @brief 注册一条带单路由限流配置的 service/method 路由。
     *
     * 与两参数重载语义一致，并按 options 启用该路由的令牌桶限流；options 校验失败
     * 或路由重复时返回 InvalidArgument。
     *
     * @param rpc_name 路由名，使用 `service/method` 形式
     * @param handler 路由处理器回调
     * @param options 单路由令牌桶配置；两字段均为零表示不限流
     * @return 成功或参数/状态错误
     */
    BBT_INFRA_API result<void> RegisterRpc(std::string rpc_name, RpcHandler handler, RouteOptions options);

    /**
     * @brief 删除一条路由；不存在时返回 NotFound。
     */
    BBT_INFRA_API result<void> UnregisterRpc(std::string_view rpc_name);

    /**
     * @brief 启动 RPC 接纳任务。
     *
     * 仅限受管协程，域外返回 InvalidContext。admission worker 创建与 accept
     * 任务登记都在 server 状态锁外完成——Co 域栈池未命中会挂起注册，持锁
     * 会阻塞 Close/Stats/收口观察。下层 acceptor 的启动与连接交付由宿主
     * Engine 控制；接纳执行错误由 AcceptLoop 按服务端生命周期处理。
     * 成功后重复 Start 幂等；启动窗口内被 Close 时返回 Closed；accept
     * 任务登记失败时启动权与队列全部回滚。
     * @return 服务端已关闭、任务登记或运行时不可用时返回错误。
     */
    BBT_INFRA_API result<void> Start();

    /**
     * @brief 在受管协程内立即停止接纳并封口在途连接，不等待物理回收。
     * 域外返回 InvalidContext，不改变状态。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * 拒新后在受管协程内限时等待队列、已接纳回复及写责任归还。
     */
    BBT_INFRA_API bbt_co_async result<void> Shutdown(
        bbt::co::Deadline deadline,
        std::optional<Error> reason = std::nullopt);

    /**
     * @brief 查询本 Server 是否已逻辑封口。
     */
    BBT_INFRA_API bool IsClosed() const noexcept;

    /**
     * @brief 已发布的首个关闭原因；未发布为空。
     */
    BBT_INFRA_API std::optional<Error> CloseReason() const noexcept;

    /**
     * @brief 实际绑定地址（Start() 成功后有效）。
     *
     * 动态端口返回内核分配的 net::Address；未启动或已不可观察时返回错误。
     * net::Address 是中性地址快照值类型（无物理栈泄漏，leak-check 白名单），
     * 所以公共面直接以值返回。
     */
    BBT_INFRA_API result<bbt::infra::net::Address> LocalAddress() const;

    /**
     * @brief 入站观测快照（会话 owner 汇总）。
     *
     * 逐 peer/epoch 观测缺口见 docs/decisions/0014-app-session.md。
     */
    BBT_INFRA_API ServerStats Stats() const noexcept;

    /**
     * @brief Returns the identity assigned when this server was created.
     */
    BBT_INFRA_API bbt::co::CoObjectInfo GetObjectInfo() const noexcept;

    /**
     * @brief Returns process-lifetime counts of server creation and destruction, not logical closure.
     */
    BBT_INFRA_API static ObjectLifecycleStats LifecycleStats() noexcept;

    BBT_INFRA_API ~CoRpcServer() noexcept;
    CoRpcServer(const CoRpcServer&) = delete;
    CoRpcServer& operator=(const CoRpcServer&) = delete;

private:
    /**
     * @cond INTERNAL
     */
    friend detail::ServerLedger detail::ServerLedgerForTest(const CoRpcServer&) noexcept;

    /**
     * @endcond
     */
    explicit CoRpcServer(std::shared_ptr<ServerState> state) noexcept;
    std::shared_ptr<ServerState> m_state;
    bbt::co::CoObjectInfo m_info;
    bool m_counted{false};
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    [[maybe_unused]] std::uint8_t m_diag_flag : 1;
#endif
};

// clang-format off
}
// clang-format on
