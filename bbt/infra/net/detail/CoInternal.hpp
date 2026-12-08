#pragma once

/**
 * Co 内部步骤与执行域 gate（内部部件，不列入公共头自检）。
 *
 * 为什么独立：Read、Write、CoAccept、CoDial 需要（a）在消费或提交前统一校验
 * 当前执行域，(b) 访问连接内部状态与 Engine 的私有等待步骤。这两件事都不能
 * 出现在公共头里——否则等于把测试接缝与等待实现冻结成公共契约。
 *
 * 四层 namespace 禁止：本头不新增命名空间层级，全部落在 bbt::infra::net。
 */
#include <cstdint>
#include <functional>
#include <memory>
#include <system_error>

#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/Connection.hpp>

namespace bbt::infra::net {

class ConnectionCloseOptions;
class Buffer;
class Engine;

/**
 * detail：物理回收共享释放记录
 */
struct ReclaimRecord;

/**
 * 统一执行域 gate：复用上游无创建查询 GetLocalCoroutineId，
 * 与 ICoObject::RequireCoroutine 判定同源。不为检查构造 CoObject、不缓存 TLS、
 * 不创建 Processer。非法域返回 operation_not_permitted。
 */
std::error_code RequireCoroutineContext();
std::error_code CheckConnectionClose(const ConnectionCloseOptions& options, std::error_code native_reason);

/**
 * WaitStatus → net 错误码（Completed 返回空）。逐项映射实际上游枚举：
 * TimedOut→timed_out，Cancelled→operation_canceled，
 * InvalidContext→operation_not_permitted，AlreadyWaiting→device_or_resource_busy，
 * RuntimeUnavailable→operation_not_supported。上游新增未映射状态显式返回
 * operation_not_supported，不吞成 io_error。
 */
std::error_code WaitStatusError(bbt::coroutine::WaitStatus status);

/**
 * Engine 私有 Co 步骤与连接内部状态的门面；owning 读取将非等待移交和
 * 协程等待分开，两者不各自构造 Buffer。按 ID 提交与领取只供测试控制先后顺序，
 * 产品 CoDial 直接等待已接纳的操作。
 */
struct CoAccess {

    static std::error_code Read(
        std::shared_ptr<Connection> connection,
        Buffer& out,
        const bbt::coroutine::WaitOptions& options);
    static std::tuple<std::size_t, std::error_code> Write(
        std::shared_ptr<Connection> connection,
        std::string data,
        const bbt::coroutine::WaitOptions& options);
    static std::error_code WaitClosed(
        std::shared_ptr<Connection> connection,
        const bbt::coroutine::WaitOptions& options);

    /**
     * 提交：只用于无 handler 的 Engine（否则 operation_not_supported 且零提交）。
     * reclaim 非空时由 Reactor 在 fd 物理回收后结算。
     */
    static std::error_code SubmitConnect(
        Engine& engine,
        const Address& address,
        std::uint64_t& out_connect_id,
        const std::shared_ptr<ReclaimRecord>& reclaim = {});

    /**
     * 领取：成功才写 out；任何未交付失败都由内部归还 claim 并让 owner 回收 fd。
     */
    static std::error_code WaitConnect(
        Engine& engine,
        std::uint64_t connect_id,
        std::shared_ptr<Connection>& out,
        const bbt::coroutine::WaitOptions& options);

    /**
     * 从 handoff 队列取连接；配置/生命周期错误立即返回，不等永远不会来的事件。
     */
    static std::error_code WaitAccepted(
        Engine& engine,
        std::shared_ptr<Connection>& out,
        const bbt::coroutine::WaitOptions& options);
};

// clang-format off
}
// clang-format on
