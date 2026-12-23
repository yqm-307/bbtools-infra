/**
 * @file Client.hpp
 * @brief 单连接 Redis 适配：协程域内的命令等待、连接级握手配置与关闭语义。
 *
 * 只从 net::ISource 取得连接；不拥有出站执行设施。服务端回复的边界形态
 * （nil 回复、PTTL 的 -1/-2、条件写失败）在公开面上各有明确表达，不透出协议魔数。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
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
#include <bbt/infra/redis/Session.hpp>
#include <bbt/infra/redis/interface/IRedisCli.hpp>

namespace bbt::infra::redis {

/**
 * @brief 客户端已发布的连接状态、成功建连数和命令计数。
 * 命令计数以接纳为起点，流水线按项计数，不含建连握手或只读 Push 的等待。
 */
struct RedisCliStats {
    bool connected{false};
    bool broken{false};
    bool busy{false};
    bool closed{false};
    std::uint64_t connects_total{0};
    std::uint64_t commands_total{0};
    std::uint64_t commands_failed_total{0};
    std::uint64_t rejected_busy_total{0};
};

/**
 * @brief 单连接 Redis 客户端：至多一个活动操作，无后台队列或隐式重连。
 *
 * 所有等待入口要求协程域。source 须支持物理拨号记账；宿主拥有并推进其网络执行域。
 * 地址只接受数值 IPv4/IPv6；上次拨号物理回收前不提交替代拨号。
 * 故障连接（broken）不会自动重建，须显式 Connect；关闭后不重开。
 */
class BBT_INFRA_TYPE_API CoRedisCli final : public IRedisCli {
public:
    /**
     * @brief 创建 client，只装配不联网。
     *
     * 与带 handshake 的重载等价于传入默认（不握手）配置。
     * @param source 宿主装配的出站连接来源，不得为空。
     * @param address 服务端地址，须为数值 IPv4/IPv6。
     * @return 成功返回 client 句柄；参数非法返回 InvalidArgument，reader 分配失败返回 InternalError。
     */
    BBT_INFRA_API static result<std::shared_ptr<CoRedisCli>> Create(
        std::shared_ptr<net::ISource> source,
        net::Address address);

    /**
     * @brief 携带连接级握手配置的装配。
     *
     * handshake 非法（database 越界）返回 InvalidArgument；配置随 State 固定，每次 Connect 内
     * 按 AUTH、HELLO（仅 RESP3）、SELECT 执行。任一步失败：Connect 返回映射后的错误，连接退役（broken），
     * client 仍可 Close；错误消息不含密码。
     * @param source 宿主装配的出站连接来源，不得为空。
     * @param address 服务端地址，须为数值 IPv4/IPv6。
     * @param handshake 连接级握手配置。
     * @return 成功返回 client 句柄；参数非法返回 InvalidArgument，reader 分配失败返回 InternalError。
     */
    BBT_INFRA_API static result<std::shared_ptr<CoRedisCli>> Create(
        std::shared_ptr<net::ISource> source,
        net::Address address,
        RedisHandshake handshake);

    /**
     * @brief 只调用 Close()，不等在途操作退出。
     */
    BBT_INFRA_API ~CoRedisCli() noexcept override;

    /**
     * @brief 不可拷贝：句柄独占连接状态与 reader。
     */
    CoRedisCli(const CoRedisCli&) = delete;

    /**
     * @brief 不可拷贝赋值。
     */
    CoRedisCli& operator=(const CoRedisCli&) = delete;

    /**
     * @brief 显式建连（含握手）：已连接时幂等。
     *
     * 故障后须显式 Connect；竞争中的活动操作返回 Overloaded。
     * 在当前受管协程中执行，调用处标记 `bbt_co_await`。
     * @param options 绝对期限选项。
     * @return 成功表示连接可用；失败见映射后的错误分类。
     */
    BBT_INFRA_API bbt_co_async result<void> Connect(const CallOptions& options) override;

    /**
     * Pin the ready connection; concurrent commands and leases are rejected.
     */
    BBT_INFRA_API bbt_co_async result<RedisSession> AcquireSession(const CallOptions& options);

    /**
     * @brief PING，期望 +PONG；其余回复形态按 ProtocolError 处理。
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
     * @brief 带选项的 SET：写入成功 ok(true)；NX/XX 条件不满足（nil 回复）
     * ok(false)，不是错误。
     *
     * options.expire 越界在接纳前返回 InvalidArgument（零接纳，什么都不发）。空 key 同样 InvalidArgument。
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
     *
     * ttl 必须 >0，否则 InvalidArgument 零接纳。
     */
    BBT_INFRA_API bbt_co_async result<bool> Expire(
        std::string_view key,
        std::chrono::milliseconds ttl,
        const CallOptions& options) override;

    /**
     * @brief PTTL：KeyMissing / NoExpiry / Expires 三态；不存在 -1/-2 魔数。
     */
    BBT_INFRA_API bbt_co_async result<TtlResult> Ttl(std::string_view key, const CallOptions& options) override;

    /**
     * @brief INCR/DECR/INCRBY/DECRBY：返回服务端整数值。
     *
     * 非整数、溢出由服务端报错映射为 RemoteError（唯一保留连接的错误），连接保持同步。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> Incr(std::string_view key, const CallOptions& options) override;

    /**
     * @brief DECR 一步；错误语义同 Incr。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> Decr(std::string_view key, const CallOptions& options) override;

    /**
     * @brief INCRBY 指定增量；错误语义同 Incr。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> IncrBy(
        std::string_view key,
        std::int64_t delta,
        const CallOptions& options) override;

    /**
     * @brief DECRBY 指定减量；错误语义同 Incr。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> DecrBy(
        std::string_view key,
        std::int64_t delta,
        const CallOptions& options) override;

    /**
     * @brief Hash 命令族：key/field/value 二进制安全；空 key、空 field、HDel 空 fields
     * 一律 InvalidArgument 零接纳。
     *
     * HSet 的 ok(true) 是新建字段，ok(false) 是覆盖已有字段；HGet 在字段缺失或 key 不存在时
     * 返回 ok(nullopt)；HDel 返回删除数量；HExists 字段存在为 true。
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
     * @brief HGETALL：field/value 对按服务端顺序。
     *
     * 嵌套数组、奇数元素、nil 元素或超出解码预算时返回 ProtocolError 并退役连接。
     */
    BBT_INFRA_API bbt_co_async result<HashEntries> HGetAll(std::string_view key, const CallOptions& options) override;

    /**
     * @brief 立即逻辑封口并请求关闭已发布连接；不等 fd、在途拨号或 API 任务退出。
     *
     * 宿主最终须 Close 全部 client、Close(Immediate) Engine、join Run 且核 Stopped、
     * 等登记的全部 API 任务完成并释放捕获。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt) override;

    /**
     * @brief 只读查询逻辑封口：Close() 已生效为 true。
     *
     * 未连接或连接故障不等于封口；物理回收由网络宿主等待 Engine::Run() 退出确认。
     */
    BBT_INFRA_API bool IsClosed() const noexcept override;

    /**
     * @brief 读取本地状态快照，不探测对端或等待活动操作结束。
     */
    BBT_INFRA_API RedisCliStats Stats() const noexcept;

    /**
     * @brief 返回最近一次关闭记录的错误原因；未关闭或未提供原因时为空。
     */
    BBT_INFRA_API std::optional<Error> CloseReason() const noexcept;

private:
    BBT_INFRA_LOCAL void _CloseConnection(Error reason) noexcept;
    friend class CoRedisPool;
    friend class RedisSession;
    BBT_INFRA_LOCAL bool StreamHealthy() const noexcept;
    class State;
    using SessionRelease = std::function<void(RedisSession::Lease&)>;
    BBT_INFRA_LOCAL static result<RedisSession> LeaseConnection(
        const std::shared_ptr<State>& state,
        const CallOptions& options,
        SessionRelease release = {});
    BBT_INFRA_LOCAL static void PublishPoolSessionSettlement(RedisSession::Lease& lease, bool retired) noexcept;
    BBT_INFRA_LOCAL explicit CoRedisCli(std::shared_ptr<State> state) noexcept;

private:
    std::shared_ptr<State> state_;
};

// clang-format off
}
// clang-format on
