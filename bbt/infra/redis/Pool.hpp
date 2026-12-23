/**
 * @file Pool.hpp
 * @brief 固定大小 Redis 连接池：命令内部借还连接，Session 独占一个 slot。
 *
 * 只持有 CoRedisCli 句柄，不关闭 source 背后的共享网络执行域；排队、借用与关闭语义见 CoRedisPool 类说明。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <bbt/infra/redis/Client.hpp>
#include <bbt/infra/redis/interface/IRedisCli.hpp>
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
#include <bbt/infra/diagnostic/detail/RelationScope.hpp>
#endif

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <bbt/infra/common/NetworkTypes.hpp>

#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/interface/ISource.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

namespace bbt::infra::redis {

/**
 * @brief 连接池、借还与直接经池执行的命令快照。
 * 活连接只计已发布的健康槽位；借出数含已经交接但尚未恢复的等待者。
 * 命令计数不含借用失败或经独占 Session 执行的命令。
 */
struct RedisPoolStats {
    std::size_t capacity{0};
    std::size_t max_waiters{0};
    std::size_t alive_connections{0};
    std::size_t borrowed{0};
    std::size_t idle{0};
    std::size_t queued{0};
    std::uint64_t generation{0};
    bool ready{false};
    bool connecting{false};
    bool closed{false};
    std::uint64_t acquire_immediate_total{0};
    std::uint64_t acquire_queued_total{0};
    std::uint64_t acquire_rejected_overloaded_total{0};
    std::uint64_t acquire_rejected_closed_total{0};
    std::uint64_t acquire_timed_out_total{0};
    std::uint64_t acquire_cancelled_total{0};
    std::uint64_t returned_total{0};
    std::uint64_t retired_bad_total{0};
    std::uint64_t commands_completed_total{0};
    std::uint64_t commands_failed_total{0};
};

/**
 * @brief 固定大小连接池：命令内部借连接执行归还，业务无需手动 Acquire。
 *
 * Create 只装配不联网；Connect 显式把全池建好才 Ready，部分失败回滚本次建连；
 * 重复 Connect 已就绪幂等，坏 slot 由显式 Connect 重建，无自动重连/命令重发。
 *
 * 池满时有界 FIFO 排队：max_waiters=0 拒绝排队返回 Overloaded；借与命令执行共用同一绝对
 * deadline；超时/取消/Close 的等待者不遗失，借用 RAII 归还。
 *
 * Close 并发安全幂等不可重开：立即逻辑封口并唤醒等待者，关闭持有 client，不关闭 source 背后的共享网络执行域，
 * 不假装物理排空；in-flight 命令按底层单连接语义保留 OutcomeUnknown。
 */
class BBT_INFRA_TYPE_API CoRedisPool final : public IRedisCli {
private:
    BBT_INFRA_LOCAL void _CloseConnections() noexcept;
    BBT_INFRA_LOCAL void _BeginClose(
        Error reason = MakeError(ErrorCode::Closed, "redis pool: closed by owner")) noexcept;

    friend struct PoolTestAccess;
    class State;

public:
    /**
     * @brief 建池参数。
     */
    struct PoolOptions {

        /**
         * @brief 固定连接数，Create 校验大于零。
         */
        std::size_t connections{0};

        /**
         * @brief 排队上限；0 表示池满立即 Overloaded。
         */
        std::size_t max_waiters{0};

        /**
         * @brief 连接级握手配置：对池开的每条连接（含修复/重建）在 Connect 内生效；
         * 非法配置在建连时由 CoRedisCli::Create 拒绝并按 rollback 归还预算。
         */
        RedisHandshake handshake{};
        std::optional<RedisSentinelOptions> sentinel{};
    };

    /**
     * @brief 一次借用的 RAII guard：析构按实际流健康状态归还。
     *
     * 坏流 Retire 关闭连接并退役归属 slot（坏流不回池），等待显式 Connect 修复。
     */
    class Borrow {
    public:
        /**
         * @brief 转移借用句柄（默认成员语义，不触碰池内状态）。
         */
        Borrow(Borrow&&) noexcept = default;

        /**
         * @brief 覆盖前先按流健康状态归还旧槽位，再接管目标借用句柄。
         */
        BBT_INFRA_API Borrow& operator=(Borrow&& other) noexcept;

        /**
         * @brief 按流健康状态归还连接，见类说明。
         */
        BBT_INFRA_API ~Borrow();

        /**
         * @brief 借到的连接；Retire 后不再可用。
         */
        std::shared_ptr<CoRedisCli> client;

        /**
         * @brief 声明本次借用发现坏流：关闭连接并退役 slot，等显式 Connect 修复。
         */
        BBT_INFRA_API void Retire();

    private:
        friend class CoRedisPool;
        Borrow(
            std::shared_ptr<State> state,
            std::shared_ptr<CoRedisCli> client,
            std::size_t index,
            std::uint64_t borrower = 0);
        void GiveBack(bool force_retire = false, RedisSession::Lease* session = nullptr);

    private:
        std::shared_ptr<State> state_;
        std::size_t index_{0};

        /**
         * 借出方协程 id（自等待拒绝用）
         */
        std::uint64_t borrower_{0};
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
        diagnostic_detail::RelationScope m_diag;
#endif
        bool finished_{false};
    };

    /**
     * @brief 装配连接池，只建句柄不联网。
     * @param source 宿主装配且支持物理拨号记账的出站来源。
     * @param address 每条连接的目标地址，须为数值 IPv4/IPv6。
     * @param options 建池参数，见 PoolOptions。
     * @return 成功返回池句柄；参数非法返回 InvalidArgument。
     */
    BBT_INFRA_API static result<std::shared_ptr<CoRedisPool>> Create(
        std::shared_ptr<net::ISource> source,
        net::Address address,
        PoolOptions options);

    /**
     * @brief 只调用 Close()，不等在途命令退出。
     */
    BBT_INFRA_API ~CoRedisPool() noexcept override;

    /**
     * @brief 不可拷贝：句柄独占池槽位与等待者队列。
     */
    CoRedisPool(const CoRedisPool&) = delete;

    /**
     * @brief 不可拷贝赋值。
     */
    CoRedisPool& operator=(const CoRedisPool&) = delete;

    /**
     * @brief Published master generation, incremented after a successful master switch.
     */
    BBT_INFRA_API std::uint64_t Generation() const noexcept;

    /**
     * @brief Published data endpoint for the current master generation.
     */
    BBT_INFRA_API net::Address DataAddress() const;

    /**
     * @brief 显式建连/修复：全池就绪才 ok；部分失败回滚本次建连；已就绪且无坏
     * slot 时幂等零动作。并发 Connect 竞争返回 Overloaded。
     * @param options 绝对期限选项，同时约束建连各步。
     */
    BBT_INFRA_API bbt_co_async result<void> Connect(const CallOptions& options) override;

    /**
     * @brief Pin one pool slot using the same bounded FIFO as ordinary commands.
     */
    BBT_INFRA_API bbt_co_async result<RedisSession> AcquireSession(const CallOptions& options);

    /**
     * @brief 命令方法：内部借连接执行归还，业务无需手动 Acquire；与单连接 CoRedisCli
     * 同命令方法，在当前受管协程中执行。排队与借用期限共用同一 deadline。
     */
    BBT_INFRA_API bbt_co_async result<void> Ping(const CallOptions& options) override;

    /**
     * @brief GET：键缺失返回 ok(nullopt)。
     */
    BBT_INFRA_API bbt_co_async result<std::optional<std::string>> Get(
        std::string_view key,
        const CallOptions& options) override;

    /**
     * @brief 无条件 SET：写入成功返回 ok。
     */
    BBT_INFRA_API bbt_co_async result<void> Set(
        std::string_view key,
        std::string_view value,
        const CallOptions& options) override;

    /**
     * @brief 带选项的 SET：条件不满足（nil 回复）返回 ok(false)，不是错误。
     */
    BBT_INFRA_API bbt_co_async result<bool> Set(
        std::string_view key,
        std::string_view value,
        const SetOptions& set_options,
        const CallOptions& options) override;

    /**
     * @brief EXISTS：键存在为 true。
     */
    BBT_INFRA_API bbt_co_async result<bool> Exists(std::string_view key, const CallOptions& options) override;

    /**
     * @brief DEL：返回服务端报告的实际删除数量。
     */
    BBT_INFRA_API bbt_co_async result<std::uint64_t> Delete(
        std::vector<std::string> keys,
        const CallOptions& options) override;

    /**
     * @brief PEXPIRE：ok(true) 已设置过期；key 不存在 ok(false)。
     */
    BBT_INFRA_API bbt_co_async result<bool> Expire(
        std::string_view key,
        std::chrono::milliseconds ttl,
        const CallOptions& options) override;

    /**
     * @brief PTTL：KeyMissing / NoExpiry / Expires 三态。
     */
    BBT_INFRA_API bbt_co_async result<TtlResult> Ttl(std::string_view key, const CallOptions& options) override;

    /**
     * @brief INCR：返回服务端整数值；错误语义同 CoRedisCli::Incr。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> Incr(std::string_view key, const CallOptions& options) override;

    /**
     * @brief DECR 一步。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> Decr(std::string_view key, const CallOptions& options) override;

    /**
     * @brief INCRBY 指定增量。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> IncrBy(
        std::string_view key,
        std::int64_t delta,
        const CallOptions& options) override;

    /**
     * @brief DECRBY 指定减量。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> DecrBy(
        std::string_view key,
        std::int64_t delta,
        const CallOptions& options) override;

    /**
     * @brief HSET：新建字段 ok(true)，覆盖已有字段 ok(false)。
     */
    BBT_INFRA_API bbt_co_async result<bool> HSet(
        std::string_view key,
        std::string_view field,
        std::string_view value,
        const CallOptions& options) override;

    /**
     * @brief HGET：字段缺失或 key 不存在为 ok(nullopt)。
     */
    BBT_INFRA_API bbt_co_async result<std::optional<std::string>> HGet(
        std::string_view key,
        std::string_view field,
        const CallOptions& options) override;

    /**
     * @brief HDEL：返回删除的字段数量。
     */
    BBT_INFRA_API bbt_co_async result<std::uint64_t> HDel(
        std::string_view key,
        std::vector<std::string> fields,
        const CallOptions& options) override;

    /**
     * @brief HEXISTS：字段存在为 true。
     */
    BBT_INFRA_API bbt_co_async result<bool> HExists(
        std::string_view key,
        std::string_view field,
        const CallOptions& options) override;

    /**
     * @brief HGETALL：field/value 对按服务端顺序，协议异常时退役连接（见 CoRedisCli::HGetAll）。
     */
    BBT_INFRA_API bbt_co_async result<HashEntries> HGetAll(std::string_view key, const CallOptions& options) override;

    /**
     * @brief 是否已逻辑封口，不代表连接已物理回收。
     */
    BBT_INFRA_API bool IsClosed() const noexcept override;

    /**
     * @brief 读取连接池快照，不等待借用、建连或关闭结算。
     */
    BBT_INFRA_API RedisPoolStats Stats() const noexcept;

    /**
     * @brief 立即拒绝新借用并关闭持有连接，不等在途命令。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt) override;

    /**
     * 封口并在有限期限内等待连接归还及建连结算；超时不会强制关闭。
     */
    BBT_INFRA_API result<void> Shutdown(bbt::co::Deadline deadline, std::optional<Error> reason = std::nullopt);

private:
    /**
     * @brief 池内借出一条连接（快路径或 FIFO 等待 handoff），命令包装共用。
     */
    BBT_INFRA_LOCAL bbt_co_async static result<Borrow> Acquire(
        std::shared_ptr<State> state,
        const CallOptions& options);

    /**
     * 命令包装共用样板（定义在 .cc，仅本翻译单元实例化）：借还语义与 Acquire/
     * Borrow RAII 一致，把借到的 client 交给 invoke 并原样返回其终态。
     */
    template <typename R, typename Invoke>
    bbt_co_async static R RunBorrowed(std::shared_ptr<State> state, CallOptions options, Invoke invoke);

    BBT_INFRA_LOCAL explicit CoRedisPool(std::shared_ptr<State> state) noexcept;
    std::shared_ptr<State> state_;
};

// clang-format off
}
// clang-format on
