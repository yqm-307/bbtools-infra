/**
 * @file Pool.hpp
 * @brief 内建连接池（detail 内部部件，仅 http 模块实现 TU 包含）。
 *
 * 契约要点：
 *   - origin（scheme/host/port）匹配；HTTP/1.1 一条连接一次一个活动请求。
 *   - 全池物理预算 entries.size()：Dialing/Active/Idle/Retiring 同列表；
 *     逻辑摘除不释放名额；拨号须先交回责任，之后才按连接或 receipt 的
 *     Released() 出账（未提交的拨号无需物理回收）。
 *   - Idle stale 检查只用公开观察：Closed/ReadEof/ReadError/ReadableBytes>0；
 *     keepalive 过期惰性判定（sweep 内执行，无后台 reaper）。
 *   - 排队：有界 max_queue（满即 Overloaded）；CoWaiter 登记→锁内复查→Notify，
 *     锁永不跨挂起；handoff 在锁内完成，恢复后锁内领取，孤儿 handoff 回池。
 *     分配行为：快路径先扫同 origin 空闲；归还把名额交给队首同 origin 等待者；
 *     不承诺严格 FIFO 公平。
 *   - 排队者唤醒源：同 origin 完整归还 handoff、封口、池超时，以及有界重试
 *     切片（20ms）。net 公开的 Released() 仅供查询，无可订阅的物理回收事件；
 *     排队与 WaitStopped 各保留有界切片重查，不在快路径引入轮询。
 *   - 生命周期单向前：Open → Draining → Closed。Acquire 在同一把锁内检查
 *     状态并 inflight++；非 Open 即拒绝（Close 原因或通用 Closed）。排空只
 *     看 inflight（在途 Acquire + 未归还租借 + 排队等待者），不读条目
 *     phase；Retiring 属延迟物理回收，不算未终结。Close 幂等、首个原因
 *     固定、只执行一次「失败在途」，Shutdown 与 Close 不共用同一关闭位。
 *   - 失败/超时/取消/协议错/EOF 的连接一律退役，不自动重放请求。
 */
#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <unordered_map>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/infra/NetError.hpp>
#include <bbt/infra/Result.hpp>
#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/Engine.hpp>

#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/detail/Http11.hpp>

namespace bbt::infra::http {
namespace detail {

/**
 * @brief 池的匹配键：scheme/host/port 三元组，连接只在同 origin 之间复用。
 */
struct Origin {
    std::string scheme;
    std::string host;
    std::uint16_t port{0};

    bool operator==(const Origin& other) const noexcept
    {
        return port == other.port && scheme == other.scheme && host == other.host;
    }

    bool operator!=(const Origin& other) const noexcept { return !(*this == other); }
};

/**
 * @brief 有界连接池：租借、排队、退役与物理收口都收敛在这一个对象上。
 *
 * 全部可变状态在共享的 State 里，ConnectionPool 句柄只持有它，所以 Lease 可以
 * 安全活过池句柄析构；物理回收由 net 的真实 Released 出账证明。
 */
class ConnectionPool {
    struct State;

public:
    /**
     * @brief 独占在途归还责任；共享状态使租借可安全活过池句柄，不保留裸 pool 引用。
     *
     * connection 在 Release 前可继续读写；析构默认按不健康退役。
     */
    class Lease {
    public:
        Lease() = default;
        Lease(const Lease&) = delete;
        Lease& operator=(const Lease&) = delete;
        Lease(Lease&&) noexcept = default;
        Lease& operator=(Lease&& other) noexcept;

        ~Lease() noexcept { Release(false); }

        /**
         * @brief 交还连接：只有完整响应确认可复用后才传 healthy。
         */
        void Release(bool healthy) noexcept;

        std::shared_ptr<Http11Connection> connection;

    private:
        friend class ConnectionPool;

        Lease(std::shared_ptr<State> state, std::shared_ptr<Http11Connection> http) noexcept
            : connection(std::move(http))
            , m_state(std::move(state))
            , m_task(bbt::coroutine::GetLocalCoroutineId())
        {
        }

        std::shared_ptr<State> m_state;
        std::uint64_t m_task{0};
    };

    ConnectionPool(
        std::shared_ptr<net::Engine> engine,
        PoolLimits limits,
        std::uint64_t max_body_bytes,
        std::optional<std::uint64_t> max_header_bytes);

    /**
     * @brief 借用一条 origin 匹配连接：快路径 / 预算内新建（Engine::CoDial）/ 有界排队。
     *
     * 同一把锁内检查状态并 inflight++（非 Open 即拒绝）；本入口失败即
     * inflight--，成功则把这份在途责任随租借移交归还方（Release/Retire）。
     */
    bbt_co_async(result<Lease>)
        Acquire(const Origin& origin, const net::Address& address, const PhaseDeadlines& deadlines);

    /**
     * @brief 立即逻辑封口（任意线程）。
     *
     * 拒绝新请求、对全部条目（含在飞/拨号）请求关闭并退役、唤醒全部排队与排空
     * 等待者、发布首个关闭原因；不等待在飞请求，不关共享 Engine，不假装物理排空。
     */
    void RequestClose(Error reason) noexcept;

    /**
     * @brief 统一关闭控制面。
     *
     * Immediate 等价 RequestClose；Graceful 先封口（拒新、发布首因、拒绝排队者）
     * 再按绝对期限等 inflight 归零，排空后退役全部条目；到期只返回 TimedOut，
     * 保留在途责任与条目。Co 域用 50ms 分片等待，native 宿主域用同一谓词的有界
     * 等待。wait_release=true 时在模式工作完成后沿用同一期限等条目真实回收出账
     * （不续预算）。
     */
    result<void> Close(const CloseOptions& options);

    /**
     * @brief 物理收口凭据：封口后等待全部条目按 net 真实 Released 出账。
     *
     * Co/native 域均可调用；未封口返回 InvalidArgument。
     */
    result<void> WaitStopped(bbt::coroutine::Deadline deadline);

    /**
     * @brief 是否已封口（非 Open）。
     */
    bool IsClosed() const noexcept;

    /**
     * @brief 首个关闭原因；封口前为空。
     */
    std::optional<Error> CloseReason() const noexcept;

    /**
     * @brief 池生命周期：单向前，Close 在任何状态下都执行且仅执行一次「失败在途」。
     */
    enum class Phase { Open, Draining, Closed };

    /**
     * @brief 当前池占用快照。
     */
    PoolStats Stats() const noexcept;

private:
    friend struct ConnectionPoolTestAccess;

    struct Entry {
        enum class Phase { Dialing, Active, Idle, Retiring };
        Phase phase{Phase::Dialing};

        Origin origin;
        net::Address address;
        net::Connection connection;

        /* 未交回责任时为空；已确认未提交则持有无效 receipt，两者不能混用。 */
        std::optional<net::ReclaimReceipt> reclaim;

        std::shared_ptr<Http11Connection> http;
        std::chrono::steady_clock::time_point expire_at{std::chrono::steady_clock::time_point::max()};
    };

    struct Waiter {
        bbt::coroutine::sync::CoWaiter::SPtr gate;
        Origin origin;

        /**
         * 待领取连接不拥有归还责任；Acquire 领取成功后才构造 Lease。
         */
        std::shared_ptr<Http11Connection> handed;
        bool has_handed{false};
        bool in_queue{false};
    };

    struct State {
        State(
            std::shared_ptr<net::Engine> engine_arg,
            PoolLimits limits_arg,
            std::uint64_t body,
            std::optional<std::uint64_t> header);

        const std::shared_ptr<net::Engine> engine;
        const PoolLimits limits;
        const std::uint64_t body_limit;
        const std::optional<std::uint64_t> header_limit;
        mutable std::mutex mutex;

        /**
         * 关闭/物理等待（native 宿主）；与 close_signal 成对唤醒。
         */
        std::condition_variable cv;

        /**
         * Co 分片等待；native 宿主用 cv 等到真实回收。
         */
        std::shared_ptr<bbt::coroutine::sync::CoWaiter> close_signal = bbt::coroutine::sync::CoWaiter::Create();
        Phase phase{Phase::Open};

        /* 测试在启动 Acquire 前设置：成功拨号已返回、尚未交回责任的锁外屏障。 */
        std::function<void()> before_dial_handoff_for_test;

        /**
         * 首个关闭原因固定，后续 Close 只补不覆盖。
         */
        std::optional<Error> close_reason;

        /**
         * 在途名额：Acquire 接纳时 +1，其失败出口或租借归还（Release/Retire）
         * 时 -1；排队中的 Acquire 也计入，等待者离队在同一出口结算。排空谓词
         * 只有 inflight==0，不读条目 phase/物理状态。
         */
        std::uint64_t inflight{0};

        /**
         * Acquire 接纳到 Lease 归还，按原协程身份拒绝 Close 自等待。
         */
        std::unordered_map<std::uint64_t, std::size_t> operation_tasks;

        /* Entry 地址不随表移动；拨号交回 reclaim 前不得摘除条目。 */
        std::deque<std::unique_ptr<Entry>> entries;

        /**
         * 有界 FIFO 的排队者。
         */
        std::deque<std::shared_ptr<Waiter>> waiters;

        /**
         * 状态变化后统一唤醒 native 与 Co 等待者。
         */
        void NotifyLocked() noexcept;

        /**
         * 非 Open 时的拒绝原因：Close 已发布原因时用它，Shutdown 只封口时回退
         * 到通用 Closed（不伪造一个并未发生的 Close）。
         */
        Error ClosedErrorLocked() const;

        Entry* FindLocked(std::uint64_t connection_id);

        void DequeueLocked(const std::shared_ptr<Waiter>& waiter);

        void RetireLocked(Entry& entry);

        /**
         * 快路径：sweep 后取一条同 origin 空闲连接（Idle→Active 原子预留）。
         */
        bool TakeIdleLocked(const Origin& origin, std::shared_ptr<Http11Connection>& out);

        /**
         * 连接回空闲（封口/预算外则退役）。
         */
        void AdmitToIdleLocked(Entry& entry);

        /**
         * 孤儿 handoff 回池：封口即退役；否则交下一个同 origin 等待者或回空闲。
         */
        void AdmitHandedLocked(const std::shared_ptr<Waiter>& waiter);

        /**
         * 异 origin 空闲不能永久占据满池：先请求回收，真正释放后才重拨。
         */
        void RetireOtherIdleLocked(const Origin& origin);

        /**
         * 惰性维护：退役出账（观察到 Released）、空闲 stale/过期退役、keepalive
         * 名额控制（保留到期时间最晚者）。只做公开观察，无副作用探测。
         */
        void SweepLocked();
    };

    /**
     * 获取执行体（快路径 / 预算内新建 / 有界排队）：负责完成接纳登记与
     * 归还责任结算。
     */
    static result<Lease> AcquireLease(
        const std::shared_ptr<State>& state,
        const Origin& origin,
        const net::Address& address,
        const PhaseDeadlines& deadlines);

    /**
     * 完成预留的 Dialing entry：锁外 Engine::CoDial，锁内交回连接/receipt 或确认未提交。
     */
    static result<Lease> DialReserved(
        const std::shared_ptr<State>& state,
        Entry* dial_entry,
        const PhaseDeadlines& deadlines);

    static Error ClosedError();

    std::shared_ptr<State> m_state;
};

// clang-format off
}
// clang-format on

// clang-format off
}
// clang-format on
