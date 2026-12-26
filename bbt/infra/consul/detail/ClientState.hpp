/**
 * @file ClientState.hpp
 * @brief Consul Client 的共享状态：并发收口、关闭发布与单次 HTTP 交换。
 *
 * 该状态由 shared_ptr 持有，操作可以比公开句柄活得更久：Close 等待期间 Client
 * 析构也不会悬空。并发/关闭不变量与公开契约一致（见 consul/Client.hpp 的
 * Client 契约注释），此处只写实现级约束：
 *   - 在途登记、首因与关闭模式由 mutex 保护；IsClosed 读原子封口位。
 *   - Shutdown 保留在途操作，最后一项归还后关闭专属 HTTP Client；Close 可提前关闭它。
 *   - Immediate 后与结果交付共用 mutex：迟到结果只能消费，不能交付成功。
 *
 * 成员一律私有：跨线程不变量不允许按字段组合改动，入口只有 Client 及其嵌套
 * OpScope 的固定路径。本头是 consul 模块内部 detail，不属于公共 API，也不进
 * 公开 target 的接口面。
 */
#pragma once

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/infra/consul/Client.hpp>
#include <bbt/infra/http/Client.hpp>

namespace bbt::infra::consul {

struct HealthDeliveryPause;

/**
 * @brief 在飞台账与关闭状态机；操作经 OpScope 进入/离开，Shutdown 等待同一谓词。
 */
class Client::State : public bbt::co::CoRuntimeOnly {
public:
    bbt_co_domain_only State(std::shared_ptr<bbt::infra::http::Client> client, Options opts);

    State(const State&) = delete;
    State& operator=(const State&) = delete;

private:
    friend class Client;
    friend struct ClientTestAccess;

    /**
     * 单次 HTTP 交换：token 头、分阶段超时、总期限在此统一收口，业务路径只给
     * 方法与 target（target 以 '/' 开头的 origin-form）。
     * 调用方持有 OpScope 并立即等待，保证 HTTP Client 活到交换结束。
     */
    bbt_co_async result<http::Response> Send(
        std::string_view method,
        const std::string& target,
        std::string body,
        std::chrono::milliseconds read_budget) const;

    /**
     * 阻塞查询的读档必须容纳 Consul 允许的 wait/16 附加抖动，否则「阻塞返回」
     * 会先被读档超时打断；非阻塞快照使用整个 request_timeout。
     */
    bbt_co_domain_only std::chrono::milliseconds ReadBudgetForQuery(bool blocking) const;

    bbt_co_domain_only std::shared_ptr<HealthDeliveryPause> TakeHealthDeliveryPause();

    void SealLocked(std::optional<Error>&& cause) noexcept;

    bool SettledLocked() const noexcept { return closed.load() && inflight == 0; }

    /**
     * Graceful 等已接纳操作离开后才关闭专属 HTTP Client；Immediate 立即中断交换，
     * 但操作的状态和 owner 仍保留到各自安全退出。
     */
    bool BeginHttpCloseLocked() noexcept;

    bbt_co_domain_only void CompleteHttpClose() noexcept;
    void NotifyClose() noexcept;

    const std::shared_ptr<bbt::infra::http::Client> http;
    const Options options;
    std::string base;

    mutable std::mutex mutex;

    std::weak_ptr<HealthDeliveryPause> health_delivery_pause;

    std::shared_ptr<bbt::co::sync::CoWaiter> close_signal = bbt::co::sync::CoWaiter::Create();
    std::unordered_map<std::uint64_t, std::size_t> operation_tasks;
    std::size_t inflight{0};

    /* 操作计数由 mutex 保护；HTTP 池快照不在此缓存。 */
    ClientStats stats;
    std::atomic<bool> closed{false};

    bool http_closed{false};

    bool immediate{false};

    bool http_close_started{false};

    /* 预备默认首因，析构封口不依赖分配；仅在封口后发布。 */
    Error reason = MakeError(ErrorCode::Closed, "consul: client closed by owner");
};

// clang-format off
}
// clang-format on
