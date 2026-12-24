/**
 * @file Session.hpp
 * @brief Move-only lease on one physical Redis connection.
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/redis/Pipeline.hpp>
#include <bbt/infra/redis/Subscription.hpp>
#include <bbt/infra/redis/Transaction.hpp>
#include <bbt/infra/redis/Types.hpp>

namespace bbt::infra::redis {

/**
 * @brief 独占单个物理 Redis 连接的可移动租约句柄，承载顺序命令、流水线、事务与订阅切换。
 */
class RedisSession final {
public:
    /**
     * @brief 物理连接租约的生命周期状态。
     */
    enum class State { Leased, Executing, Closing, Released, Retired };

    RedisSession(const RedisSession&) = delete;
    RedisSession& operator=(const RedisSession&) = delete;

    /**
     * @brief 移动构造，转移物理连接租约所有权。
     */
    RedisSession(RedisSession&&) noexcept = default;

    /**
     * @brief 移动赋值，先关闭当前租约再接管目标租约所有权。
     */
    RedisSession& operator=(RedisSession&& other) noexcept
    {
        if (this != &other) {
            (void)Close();
            lease_ = std::move(other.lease_);
        }
        return *this;
    }

    ~RedisSession() noexcept { (void)Close(); }

    /**
     * @brief 查询租约当前生命周期状态。
     */
    BBT_INFRA_API State GetState() const noexcept;

    /**
     * @brief 返回租约是否已离开活动态（不再处于 Leased 或 Executing）。
     */
    bool IsClosed() const noexcept
    {
        const auto state = GetState();
        return state != State::Leased && state != State::Executing;
    }

    /**
     * Lease settlement, not physical connection reclamation.
     */
    bool Released() const noexcept
    {
        const auto state = GetState();
        return state == State::Released || state == State::Retired;
    }

    /**
     * Close never waits. Shutdown requires a coroutine and a finite deadline;
     * a timeout leaves the lease closing. Physical release waits belong to the owner.
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * @brief 在协程域内于有限截止时间前尝试排空并关闭租约；超时后租约保持关闭中，物理回收归属连接宿主。
     */
    BBT_INFRA_API result<void> Shutdown(bbt::co::Deadline deadline, std::optional<Error> reason = std::nullopt);

    /**
     * @brief Execute one binary-safe command on this physical connection.
     *
     * The complete owning RESP2 reply is returned, including Redis Error values.
     * The command is admitted only while this lease is active and is never
     * exposed through ordinary IRedisCli or pool borrowing.
     */
    BBT_INFRA_API bbt_co_async result<RespValue> Execute(std::vector<std::string> args, const CallOptions& options);

    /**
     * Typed commands own all byte strings. Execute is the fallback for other commands and reply forms.
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> LPush(
        std::string key,
        std::vector<std::string> values,
        const CallOptions& options);

    /**
     * @brief RPUSH：从列表右侧追加元素，返回写入后的列表长度。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> RPush(
        std::string key,
        std::vector<std::string> values,
        const CallOptions& options);

    /**
     * @brief SADD：向集合添加成员，返回新增成员数量。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> SAdd(
        std::string key,
        std::vector<std::string> values,
        const CallOptions& options);

    /**
     * @brief SREM：从集合移除成员，返回实际移除数量。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> SRem(
        std::string key,
        std::vector<std::string> values,
        const CallOptions& options);

    /**
     * @brief ZREM：从有序集合移除成员，返回实际移除数量。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> ZRem(
        std::string key,
        std::vector<std::string> values,
        const CallOptions& options);

    /**
     * @brief PFADD：向 HyperLogLog 添加元素，返回内部寄存器是否发生变化（0 或 1）。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> PfAdd(
        std::string key,
        std::vector<std::string> values,
        const CallOptions& options);

    /**
     * @brief LPOP：从列表左侧弹出元素；键不存在或列表为空返回 ok(nullopt)。
     */
    BBT_INFRA_API bbt_co_async result<std::optional<std::string>> LPop(std::string key, const CallOptions& options);

    /**
     * @brief RPOP：从列表右侧弹出元素；键不存在或列表为空返回 ok(nullopt)。
     */
    BBT_INFRA_API bbt_co_async result<std::optional<std::string>> RPop(std::string key, const CallOptions& options);

    /**
     * @brief LRANGE：返回列表闭区间 [start, stop] 内的元素序列。
     */
    BBT_INFRA_API bbt_co_async result<std::vector<std::string>> LRange(
        std::string key,
        std::int64_t start,
        std::int64_t stop,
        const CallOptions& options);

    /**
     * @brief BLPOP：按顺序阻塞等待从列表左侧弹出元素；超时返回 ok(nullopt)。
     */
    BBT_INFRA_API bbt_co_async result<std::optional<ListPop>> BLPop(
        std::vector<std::string> keys,
        std::chrono::milliseconds timeout,
        const CallOptions& options);

    /**
     * @brief BRPOP：按顺序阻塞等待从列表右侧弹出元素；超时返回 ok(nullopt)。
     */
    BBT_INFRA_API bbt_co_async result<std::optional<ListPop>> BRPop(
        std::vector<std::string> keys,
        std::chrono::milliseconds timeout,
        const CallOptions& options);

    /**
     * @brief SMEMBERS：返回集合全部成员。
     */
    BBT_INFRA_API bbt_co_async result<std::vector<std::string>> SMembers(std::string key, const CallOptions& options);

    /**
     * @brief SISMEMBER：判断指定成员是否存在于集合中。
     */
    BBT_INFRA_API bbt_co_async result<bool> SIsMember(std::string key, std::string member, const CallOptions& options);

    /**
     * @brief ZADD：向有序集合写入带分值成员，返回新增成员数；NaN 分值返回 InvalidArgument。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> ZAdd(
        std::string key,
        ScoredMember entry,
        const CallOptions& options);

    /**
     * @brief ZSCORE：查询有序集合成员分值；键或成员不存在返回 ok(nullopt)。
     */
    BBT_INFRA_API bbt_co_async result<std::optional<double>> ZScore(
        std::string key,
        std::string member,
        const CallOptions& options);

    /**
     * @brief ZRANGE WITHSCORES：返回闭区间 [start, stop] 内的成员及其分值。
     */
    BBT_INFRA_API bbt_co_async result<std::vector<ScoredMember>> ZRange(
        std::string key,
        std::int64_t start,
        std::int64_t stop,
        const CallOptions& options);

    /**
     * @brief GETBIT：读取位图指定偏移位的值。
     */
    BBT_INFRA_API bbt_co_async result<bool> GetBit(std::string key, std::uint32_t offset, const CallOptions& options);

    /**
     * @brief SETBIT：设置位图指定偏移位，返回修改前的旧位值。
     */
    BBT_INFRA_API bbt_co_async result<bool> SetBit(
        std::string key,
        std::uint32_t offset,
        bool value,
        const CallOptions& options);

    /**
     * @brief BITCOUNT：统计键对应字符串中置 1 位的总数。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> BitCount(std::string key, const CallOptions& options);

    /**
     * @brief PFCOUNT：返回指定 HyperLogLog 键集合的近似基数。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> PfCount(std::vector<std::string> keys, const CallOptions& options);

    /**
     * @brief PFMERGE：将多个源 HyperLogLog 合并写入目标键。
     */
    BBT_INFRA_API bbt_co_async result<void> PfMerge(
        std::string destination,
        std::vector<std::string> keys,
        const CallOptions& options);

    /**
     * @brief XADD：向 Stream 追加记录并返回写入后的记录 ID。
     */
    BBT_INFRA_API bbt_co_async result<std::string> XAdd(
        std::string key,
        std::string id,
        HashEntries fields,
        const CallOptions& options);

    /**
     * @brief XRANGE：按 ID 闭区间 [start, end] 查询 Stream 记录。
     */
    BBT_INFRA_API bbt_co_async result<std::vector<StreamEntry>> XRange(
        std::string key,
        std::string start,
        std::string end,
        const CallOptions& options);

    /**
     * @brief XGROUP CREATE：为 Stream 创建消费组；make_stream 为 true 时附带 MKSTREAM。
     */
    BBT_INFRA_API bbt_co_async result<void> XGroupCreate(
        std::string key,
        std::string group,
        std::string id,
        bool make_stream,
        const CallOptions& options);

    /**
     * @brief XREAD：从指定 ID 之后读取单个 Stream 的记录。
     */
    BBT_INFRA_API bbt_co_async result<std::vector<StreamEntry>> XRead(
        std::string key,
        std::string id,
        StreamReadOptions read,
        const CallOptions& options);

    /**
     * @brief XREADGROUP：以消费组成员身份读取 Stream 记录。
     */
    BBT_INFRA_API bbt_co_async result<std::vector<StreamEntry>> XReadGroup(
        std::string key,
        std::string group,
        std::string consumer,
        std::string id,
        StreamReadOptions read,
        const CallOptions& options);

    /**
     * @brief XACK：确认消费组中已处理的记录 ID 列表，返回确认数量。
     */
    BBT_INFRA_API bbt_co_async result<std::int64_t> XAck(
        std::string key,
        std::string group,
        std::vector<std::string> ids,
        const CallOptions& options);

    /**
     * @brief SCAN：增量迭代当前库键空间，返回下一页游标与键列表。
     */
    BBT_INFRA_API bbt_co_async result<ScanPage<std::string>> Scan(
        std::uint64_t cursor,
        ScanOptions scan,
        const CallOptions& options);

    /**
     * @brief HSCAN：增量迭代 Hash 字段对，返回下一页游标与 field/value 列表。
     */
    BBT_INFRA_API bbt_co_async result<ScanPage<HashEntries::value_type>> HScan(
        std::string key,
        std::uint64_t cursor,
        ScanOptions scan,
        const CallOptions& options);

    /**
     * @brief SSCAN：增量迭代集合成员，返回下一页游标与成员列表。
     */
    BBT_INFRA_API bbt_co_async result<ScanPage<std::string>> SScan(
        std::string key,
        std::uint64_t cursor,
        ScanOptions scan,
        const CallOptions& options);

    /**
     * @brief ZSCAN：增量迭代有序集合成员与分值，返回下一页游标与结果列表。
     */
    BBT_INFRA_API bbt_co_async result<ScanPage<ScoredMember>> ZScan(
        std::string key,
        std::uint64_t cursor,
        ScanOptions scan,
        const CallOptions& options);

    /**
     * @brief SCRIPT LOAD：将 Lua 脚本载入服务端缓存并返回其 SHA1 摘要。
     */
    BBT_INFRA_API bbt_co_async result<std::string> ScriptLoad(std::string script, const CallOptions& options);

    /**
     * @brief FUNCTION LOAD：加载 Redis Functions 库并返回库名；replace 为 true 时覆盖同名库。
     */
    BBT_INFRA_API bbt_co_async result<std::string> FunctionLoad(
        std::string library,
        bool replace,
        const CallOptions& options);

    /**
     * @brief EVAL：直接执行 Lua 脚本并返回服务端原始 RespValue。
     */
    BBT_INFRA_API bbt_co_async result<RespValue> Eval(
        std::string script,
        std::vector<std::string> keys,
        std::vector<std::string> args,
        const CallOptions& options);

    /**
     * @brief EVALSHA：按 SHA1 执行已缓存的 Lua 脚本并返回服务端原始 RespValue。
     */
    BBT_INFRA_API bbt_co_async result<RespValue> EvalSha(
        std::string sha,
        std::vector<std::string> keys,
        std::vector<std::string> args,
        const CallOptions& options);

    /**
     * @brief FCALL：调用已加载的 Redis Function 并返回服务端原始 RespValue。
     */
    BBT_INFRA_API bbt_co_async result<RespValue> FCall(
        std::string function,
        std::vector<std::string> keys,
        std::vector<std::string> args,
        const CallOptions& options);

    /**
     * @brief 创建绑定到当前空闲 Session 的有序命令流水线；租约非空闲或已关闭时返回错误。
     */
    BBT_INFRA_API result<RedisPipeline> BeginPipeline();

    /**
     * Reserve the idle Session until EXEC, DISCARD, or Close settles the transaction.
     */
    BBT_INFRA_API result<RedisTransaction> BeginTransaction();

    /**
     * Read the next RESP3 Push using the Session's single reader; concurrent I/O is refused.
     * A wait timeout permits another read. Cancellation or queue overflow retires the stream.
     */
    BBT_INFRA_API bbt_co_async result<RespValue> NextPush(const CallOptions& options);

    /**
     * Transfer this Session to an RESP3 subscription for distinct binary-safe channels.
     * The source handle is consumed even on failure or if the operation is never awaited.
     */
    BBT_INFRA_API bbt_co_async result<RedisSubscription> Subscribe(
        std::vector<std::string> topics,
        const CallOptions& options) &&;

private:
    friend class CoRedisCli;
    friend class CoRedisPool;
    friend class RedisPipeline;
    friend class RedisSubscription;
    friend class RedisTransaction;
    friend struct SessionTestAccess;
    struct Lease;

    /**
     * Invoked synchronously on the owning reply while the command still owns the lease.
     */
    using ReplyProjector = std::function<bool(RespValue&)>;
    bbt_co_async static result<RespValue> ExecuteChecked(
        std::shared_ptr<Lease> lease,
        std::vector<std::string> args,
        const CallOptions& options,
        ReplyProjector project);
    template <class T, class Projection>
    bbt_co_async result<T> Project(std::vector<std::string> args, const CallOptions& options, Projection projection);

    result<void> CheckPipelineAdmission() const;
    static result<void> CloseLease(
        std::shared_ptr<Lease> lease,
        std::optional<bbt::co::Deadline> deadline,
        const std::optional<Error>& reason,
        const std::shared_ptr<RedisTransaction::State>& transaction = {});
    bbt_co_async static result<RedisPipelineResult> ExecutePipeline(
        std::shared_ptr<Lease> lease,
        std::vector<std::vector<std::string>> commands,
        const CallOptions& options);

    explicit RedisSession(std::shared_ptr<Lease> lease) noexcept :
        lease_(std::move(lease))
    {
    }

    std::shared_ptr<Lease> lease_;
};

// clang-format off
}
// clang-format on
