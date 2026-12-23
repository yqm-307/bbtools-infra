#pragma once

#include <bbt/infra/Export.hpp>

/**
 * @file Engine.hpp
 * @brief 公共 Engine：宿主控制线程上的网络执行域（listener、连接、Co 消费面）。
 *
 * `Engine::Run` 占调用它的宿主 native 控制线程，自动绑定已登记 Processer 槽，
 * 每个 Reactor 由对应 P 的 driver 推进自有 Asio context；不新建库内控制线程或
 * 网络 I/O 线程。应用运行时只在入口 native host hook 内调用一次 `Run`，主协程
 * 用 `CoWaitRunning` 观察 Running，用 `Phase()` 的 Stopped 确认本代物理收口。
 * 生命周期与取舍见 docs/architecture/gnet-network-execution.md 与
 * docs/architecture/native-lifecycle-seam-contract.md。
 *
 * 生命周期与判定顺序：
 *   - `Run` 先校验宿主控制域：在协程上下文或已登记 Processer 上调用返回
 *     operation_not_permitted；runtime 未初始化返回 operation_not_supported；
 *     未声明 `RuntimeProgress::Independent` 返回 operation_not_permitted。
 *     这些判断都在 driver 绑定与 socket 副作用之前。
 *   - server 布局（`listen_addresses` 非空）要求 handler 与 handoff 至少一个
 *     存在；两者都无时 `Run` 返回 operation_not_permitted，同样在副作用之前。
 *   - 成功后自动绑槽（server 1 main + N sub；client-only 无 main），安装
 *     listener，发布 Running（此时 `LocalAddresses` 才可能有完整语义），进入
 *     控制循环。
 *   - `Close()` 并发安全、幂等，只封口并唤醒控制域；以 Stopped 确认本
 *     Engine 的网络资源、回调与 driver 已收口。
 *   - 控制域按持有 token 有限复查 `QueryProcesserDriver`；Failed 时封口、同代
 *     解绑，以冻结状态、`LastError`/`LastFailure` 与内部完成订阅作为替代出口，
 *     不伪调 owner 的用户回调（包括不伪报建连成功/失败）。
 *
 * 原始回调在 owner 的非业务协程边界执行：短、非阻塞、不可挂起。运行时对象
 * （Scheduler/driver/Processer）由宿主负责，本类不取消它们的寿命。
 */
#include <cstddef>
#include <utility>
#include <exception>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <system_error>
#include <vector>

#include <bbt/coroutine/object/interface/ICoObject.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/infra/common/ObjectLifecycleStats.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Options.hpp>
#include <bbt/infra/net/RawHandler.hpp>

namespace bbt::infra::net {

/**
 * @brief Engine 的阶段。
 *
 * Starting 与 Closing 是过渡态，不承诺持续时间。
 */
enum class EnginePhase { Idle, Starting, Running, Closing, Stopped };

/**
 * @brief 单个 Engine 的累计事件和当前资源用量，各字段独立采样。
 */
struct EngineStats {

    /* 本代阶段。 */
    EnginePhase phase{EnginePhase::Idle};

    /* 已打开监听 fd 数。 */
    std::uint64_t listeners_active{0};

    /* accept 成功取得 fd 的累计次数；交付前被丢弃的也计入。 */
    std::uint64_t accept_total{0};

    /* accept 等待与取 fd 失败的累计次数，不含虚假就绪重挂。 */
    std::uint64_t accept_failed_total{0};

    /* 只含等待领取的连接，不含预留槽。capacity 是配置值。 */
    std::uint64_t accept_handoff_queued{0};
    std::uint64_t accept_handoff_capacity{0};

    /* 包含队列满导致的暂停接纳，不代表已从 socket 接收后丢弃的连接数。 */
    std::uint64_t accept_handoff_rejected_total{0};

    /* 从登记拨号到发布结果；投递失败以取消结算。 */
    std::uint64_t dial_started_total{0};
    std::uint64_t dial_succeeded_total{0};
    std::uint64_t dial_failed_total{0};
    std::uint64_t dial_cancelled_total{0};

    /* 已登记、尚未到达终态的拨号。 */
    std::uint64_t dial_inflight{0};
    std::uint64_t connections_created_total{0};

    /* 已登记、尚未请求关闭的连接；与 retiring 之和为当前在册数。 */
    std::uint64_t connections_active{0};

    /* 已请求关闭、尚未从 owner 台账移除的连接。 */
    std::uint64_t connections_retiring{0};

    /* 已从 owner 台账移除的连接；每连接恰计一次。 */
    std::uint64_t connections_reclaimed_total{0};

    /* TCP 传输字节数；TLS 连接按密文计。 */
    std::uint64_t bytes_read_total{0};
    std::uint64_t bytes_written_total{0};
    std::uint64_t pending_write_bytes{0};

    /* 写队列的提交拒绝次数，包含等待容量前被拒绝的提交。 */
    std::uint64_t write_rejected_total{0};

    /* 读路径持久错误次数；EOF 不计。 */
    std::uint64_t read_errors_total{0};

    /* 写路径发送失败与写就绪错误次数。 */
    std::uint64_t write_errors_total{0};

    /* 用户 raw 回调抛出异常的累计次数。 */
    std::uint64_t handler_errors_total{0};
};

/**
 * @brief 宿主对 runtime 推进方式的必填声明。
 *
 * `Independent` 表示 runtime 内部 EventLoop 由独立于 `Run` 的执行流持续推进
 * （THREAD 的 S 线程 / SCHE_LOOP 另一线程 / NO_LOOP 另一执行流持续 LoopOnce）。
 * 未声明时在绑定前拒绝，避免「Run 阻塞了唯一推进者」这类静默死锁。
 */
enum class RuntimeProgress { Unspecified, Independent };

/**
 * @brief `Run` 的输入：监听地址、网络选项与推进方式声明。
 */
struct EngineConfig {

    /**
     * 空表示 client-only，不创建 main accept owner
     */
    std::vector<Address> listen_addresses;

    /**
     * 网络选项，见 Options
     */
    Options options;

    /**
     * 必须为 Independent，否则 Run 拒绝
     */
    RuntimeProgress runtime_progress{RuntimeProgress::Unspecified};
};

/**
 * 定义在 Engine.cc，布局不出公共面
 */
class EngineImpl;

class EngineTestAccess;
struct CoAccess;

/**
 * @brief 网络执行域：listener、连接台账与 Co 消费面。
 *
 * 一个 Engine 对应一代网络资源。「代」是唯一的重启单位：`Run` 成功进入
 * Running，同一实例不能重新开启；Run 返回后仍为 Closing 时，宿主可重试收口。
 *
 * 线程与域约束见各成员的注释：`Close()`、`Shutdown()` 等可从任意线程
 * 调用，`Run` 只能由应用入口的 native host hook 在每个运行实例中调用一次。
 */
class Engine {
public:
    /**
     * @brief 推荐的创建入口。
     *
     * 构造成功后分配身份并计入 `LifecycleStats()`；失败则传播异常，不提交计数。
     * 要求 runtime 已初始化，但不要求协程上下文。
     */
    template <class... Args> static std::shared_ptr<Engine> Create(Args&&... args);

    /**
     * @brief 直接构造。生产代码应使用 `Create()`，以便身份初始化与统计进入统一观测。
     *
     * @param handler raw 接收者，可为空。client-only 布局允许没有 raw 接收者（纯 Co 消费）；
     *        server 布局必须另有 handoff 接收者，见 `Run`。
     */
    BBT_INFRA_API explicit Engine(std::shared_ptr<RawHandler> handler);
    BBT_INFRA_API ~Engine();
    Engine(const Engine&) = delete;
    Engine& operator=(const Engine&) = delete;

    /**
     * @brief 返回对象身份；未经 `Create()` 直接构造的实例没有分配身份。
     */
    BBT_INFRA_API bbt::co::CoObjectInfo GetObjectInfo() const noexcept;

    /**
     * @brief 返回经 `Create()` 创建的 Engine 的进程级生命周期计数。
     */
    BBT_INFRA_API static bbt::infra::ObjectLifecycleStats LifecycleStats() noexcept;

    /**
     * @brief 应用入口 native host hook 的执行入口；控制循环结束并尝试收口后返回。
     *
     * 只允许在应用入口的 native host hook 中调用一次；同一实例的第二次 `Run`
     * （含并发）在绑定与 socket 副作用之前返回 `device_or_resource_busy`，
     * `Run` 成功后不可重开。前置校验失败时在绑定与 socket 副作用之前返回。
     *
     * @param config 监听地址、网络选项与推进方式声明。
     * @return 空表示正常收口，否则返回校验、启动、运行或收口错误。返回后若仍为
     *         Closing，宿主持有本代引擎并通过 `FinalizeNative()` 重试。
     */
    BBT_INFRA_API std::error_code Run(const EngineConfig& config);

    /**
     * @brief 请求关闭。任意线程可调用，非阻塞、幂等。
     *
     * 只封口并唤醒控制域。等待 `Run` 返回后，通过 Stopped 确认本代已收口。
     */
    BBT_INFRA_API std::error_code Close() noexcept;

    /**
     * @brief 由原生宿主线程在 Run 退出后重试同代物理收口。
     *
     * 协程或已登记 worker 调用返回 operation_not_permitted。Run 仍在执行时
     * 返回 device_or_resource_busy；另一次收口正在进行时返回
     * resource_unavailable_try_again。Idle 或 Stopped 时幂等返回成功。
     * Closing 时先由健康 owner 完成未结回调，再同步解绑与物理收口。失败保留
     * Closing 和剩余责任，成功发布 Stopped。`LastError()` 保留 Run 首因。
     * 本调用无解绑时限。
     */
    BBT_INFRA_API std::error_code FinalizeNative() noexcept;

    /**
     * @brief 当前阶段快照。
     */
    BBT_INFRA_API EnginePhase Phase() const noexcept;

    /**
     * @brief 返回本实例的诊断快照；可在任意线程采样，不用于准入或收口仲裁。
     */
    BBT_INFRA_API EngineStats Stats() const noexcept;

    /**
     * @brief 启动失败或 `Run` 收口的错误。
     *
     * 无错误时为空。可在 `Run` 返回后查询。
     */
    BBT_INFRA_API std::error_code LastError() const;

    /**
     * @brief driver 进入 Failed 时保留的异常。
     *
     * 无异常时为空。不伪调 owner 用户回调。
     */
    BBT_INFRA_API std::exception_ptr LastFailure() const;

    /**
     * @brief 实际绑定地址快照。端口为 0 时返回内核分配的端口。
     *
     * - Running/Closing：返回本代快照。
     * - Starting：可能返回当前快照，也可能尚未安装 listener 而为空。空结果不代表
     *   「无监听」，完整语义只在 Running 之后成立。
     * - Idle/Stopped：返回 operation_not_permitted，且不改写 `out`。
     */
    BBT_INFRA_API std::error_code LocalAddresses(std::vector<Address>& out) const;

    /**
     * @brief 当前在册的连接数。
     *
     * 计数包含建立中、尚未收口的连接；注册时加一，移除时减一。
     */
    BBT_INFRA_API std::size_t CountConnections() const;

    /**
     * @brief 用户原始回调抛出异常的累计次数。
     *
     * 这些异常在调用点被隔离计数，属于用户回调故障，不是 Engine 故障，不影响 `Run` 的返回值。
     */
    BBT_INFRA_API std::size_t HandlerErrorCount() const;

    /**
     * @brief 观测用：本代各 owner 绑定的 ProcesserId。
     *
     * server 的 main 是 `main_owners` 的第一项；client-only 的 `main_owners` 为空。
     * 未运行时返回空。
     */
    BBT_INFRA_API std::error_code ReactorOwnerIds(
        std::vector<std::uint64_t>& main_owners,
        std::vector<std::uint64_t>& sub_owners) const;

    /**
     * @brief 非阻塞建连，只用于配置了 RawHandler 的 Engine。建连结果只通过 raw 回调交付。
     *
     * - 无 handler 时，提交前返回 operation_not_supported，且不修改 `out_connect_id`。
     *   协程建连走 `CoDial`，不公开中间 ID。
     * - 返回成功只表示本次提交已被接纳。`out_connect_id` 为本次非零操作 ID，
     *   且只在本 Engine 内唯一，不是取消或等待句柄。
     * - 正常推进下，成功或失败由 `OnConnect` 恰好交付一次，回调中的 operation 等于
     *   返回的 `out_connect_id`。回调可能先于本函数返回，调用方应以回调自带的 operation 关联结果。
     * - 任何拒绝路径（无 handler、非 Running 或已封口、容量满、投递失败）都保持
     *   `out_connect_id` 原值，且不产生本次 `OnConnect`。
     * - driver 进入 Failed 时不伪调 owner 回调，只能通过 `LastError`/`LastFailure` 与收口状态观测。
     */
    BBT_INFRA_API std::error_code AsyncConnect(const Address& address, std::uint64_t& out_connect_id);

    /**
     * @brief 在 `Run` 之前开启 CoAccept handoff，并预留 `capacity` 个有界槽位。
     *
     * capacity 为 0 时返回 invalid_argument；非 Idle 阶段调用返回 device_or_resource_busy。
     * 与 raw handler 可以共存：同一连接既会触发 `OnAccept`，也会进入 handoff 队列。两个读取者同时存在时，
     * 只保证字节前缀的线性化，不做自动路由。
     */
    BBT_INFRA_API std::error_code EnableAcceptHandoff(std::size_t capacity);

    /**
     * @brief 不可逆地停止监听和接纳，唤醒等待者；任意线程可调、非阻塞、幂等。
     * 已交付连接与出站拨号不受影响。宿主仍须 Close 并等待 Run 收口。
     */
    BBT_INFRA_API void Shutdown() noexcept;

    /**
     * @brief 底层 TCP 交付结果；协议使用角色层的 ConnectionResult。
     */
    struct TcpResult {
        std::error_code error;
        TcpConnectionHandle connection;
    };

    /**
     * ---- Co 成员入口 ---------------------------------------------------------
     * 协程消费面以成员函数的形式提供：执行域 gate 先于
     * 一切状态判定，包括已就绪的快路径；非受管协程返回 operation_not_permitted，
     * 不创建 CoObject/Processer，也不产生网络副作用。
     * 终态（sealed/Closing/Stopped → operation_canceled）先于 Idle/Starting
     * 与 client-only；失败不交付连接，未交付连接由内部 owner 收口。
     * CoDial 在 Reactor 接纳后直接等待本次拨号，CoAccept 从 handoff 队列领取。
     * @brief 取一条已接纳的连接。必须在受管协程内调用，可挂起。
     */
    BBT_INFRA_API TcpResult CoAccept(const bbt::co::WaitOptions& options = {});

    /**
     * @brief 拨号并等待结果。必须在受管协程内调用，可挂起。
     */
    BBT_INFRA_API TcpResult CoDial(const Address& address, const bbt::co::WaitOptions& options = {});

    /**
     * @brief 受管协程内等待本代进入 Running。
     *
     * - 持久谓词是 `Phase()`：Running 返回成功；Stopped 先于 Running 出现时返回
     *   `LastError()` 映射的错误（无错误为 `Closed`），绝不伪报 Ready；Run 已返回但
     *   仍为 Closing（解绑失败）同样按失败返回。
     * - 期限必须有限，到期返回 `TimedOut` 且不清任何状态；非受管协程返回
     *   `InvalidContext` 且无副作用。
     * - 用既有 CoWaiter 与 50ms 分片等待，不阻塞 worker，也不退回 native CV/join。
     */
    BBT_INFRA_API result<void> CoWaitRunning(const bbt::co::WaitOptions& options);

private:
    friend class EngineTestAccess;
    friend class TcpClient;
    friend class TcpServer;
    friend struct CoAccess;

    /**
     * Engine::Create 在消费端实例化，需跨库调用此入口。
     */
    BBT_INFRA_API void _CommitCreated();

    /**
     * 从有界 handoff 队列取已接纳的连接。配置或生命周期错误立即返回，不等待。
     * 判定优先级与 CoAccept 一致：终态（sealed/Closing/Stopped →
     * operation_canceled）先于 Idle/Starting 与 client-only 的判定。
     */
    std::error_code CoWaitAccepted(std::shared_ptr<Connection>& out, const bbt::co::WaitOptions& options);

    std::shared_ptr<EngineImpl> m_impl;
    bbt::co::CoObjectInfo m_info;
    bool m_counted{false};
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    [[maybe_unused]] std::uint8_t m_diag_flag : 1;
#endif
};

// clang-format off
}
// clang-format on

#include <bbt/infra/net/__TEngine.hpp>
