/**
 * @file RedisSession.hpp
 * @brief Move-only lease on one physical Redis connection.
 */
#pragma once

#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/NetworkTypes.hpp>
#include <bbt/infra/Result.hpp>
#include <bbt/infra/redis/RedisPipeline.hpp>
#include <bbt/infra/redis/RedisSubscription.hpp>
#include <bbt/infra/redis/RedisTransaction.hpp>
#include <bbt/infra/redis/RedisTypes.hpp>

namespace bbt::infra::redis {

class RedisSession final {
public:
    enum class State { Leased, Executing, Closing, Released, Retired };

    RedisSession(const RedisSession&) = delete;
    RedisSession& operator=(const RedisSession&) = delete;
    RedisSession(RedisSession&&) noexcept = default;

    RedisSession& operator=(RedisSession&& other) noexcept
    {
        if (this != &other) {
            (void)Close();
            lease_ = std::move(other.lease_);
        }
        return *this;
    }

    ~RedisSession() noexcept { (void)Close(); }

    State GetState() const noexcept;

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
    result<void> Close(std::optional<Error> reason = std::nullopt);
    result<void> Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason = std::nullopt);

    /**
     * @brief Execute one binary-safe command on this physical connection.
     *
     * The complete owning RESP2 reply is returned, including Redis Error values.
     * The command is admitted only while this lease is active and is never
     * exposed through ordinary IRedisCli or pool borrowing.
     */
    bbt_co_async(result<RespValue>) Execute(std::vector<std::string> args, const CallOptions& options);

    /**
     * Typed commands own all byte strings. Execute is the fallback for other commands and reply forms.
     */
    bbt_co_async(result<std::int64_t>)
        LPush(std::string key, std::vector<std::string> values, const CallOptions& options);
    bbt_co_async(result<std::int64_t>)
        RPush(std::string key, std::vector<std::string> values, const CallOptions& options);
    bbt_co_async(result<std::int64_t>)
        SAdd(std::string key, std::vector<std::string> values, const CallOptions& options);
    bbt_co_async(result<std::int64_t>)
        SRem(std::string key, std::vector<std::string> values, const CallOptions& options);
    bbt_co_async(result<std::int64_t>)
        ZRem(std::string key, std::vector<std::string> values, const CallOptions& options);
    bbt_co_async(result<std::int64_t>)
        PfAdd(std::string key, std::vector<std::string> values, const CallOptions& options);
    bbt_co_async(result<std::optional<std::string>>) LPop(std::string key, const CallOptions& options);
    bbt_co_async(result<std::optional<std::string>>) RPop(std::string key, const CallOptions& options);
    bbt_co_async(result<std::vector<std::string>>)
        LRange(std::string key, std::int64_t start, std::int64_t stop, const CallOptions& options);
    bbt_co_async(result<std::optional<ListPop>>)
        BLPop(std::vector<std::string> keys, std::chrono::milliseconds timeout, const CallOptions& options);
    bbt_co_async(result<std::optional<ListPop>>)
        BRPop(std::vector<std::string> keys, std::chrono::milliseconds timeout, const CallOptions& options);
    bbt_co_async(result<std::vector<std::string>>) SMembers(std::string key, const CallOptions& options);
    bbt_co_async(result<bool>) SIsMember(std::string key, std::string member, const CallOptions& options);
    bbt_co_async(result<std::int64_t>) ZAdd(std::string key, ScoredMember entry, const CallOptions& options);
    bbt_co_async(result<std::optional<double>>) ZScore(std::string key, std::string member, const CallOptions& options);
    bbt_co_async(result<std::vector<ScoredMember>>)
        ZRange(std::string key, std::int64_t start, std::int64_t stop, const CallOptions& options);
    bbt_co_async(result<bool>) GetBit(std::string key, std::uint32_t offset, const CallOptions& options);
    bbt_co_async(result<bool>) SetBit(std::string key, std::uint32_t offset, bool value, const CallOptions& options);
    bbt_co_async(result<std::int64_t>) BitCount(std::string key, const CallOptions& options);
    bbt_co_async(result<std::int64_t>) PfCount(std::vector<std::string> keys, const CallOptions& options);
    bbt_co_async(result<void>)
        PfMerge(std::string destination, std::vector<std::string> keys, const CallOptions& options);
    bbt_co_async(result<std::string>)
        XAdd(std::string key, std::string id, HashEntries fields, const CallOptions& options);
    bbt_co_async(result<std::vector<StreamEntry>>)
        XRange(std::string key, std::string start, std::string end, const CallOptions& options);
    bbt_co_async(result<void>)
        XGroupCreate(std::string key, std::string group, std::string id, bool make_stream, const CallOptions& options);
    bbt_co_async(result<std::vector<StreamEntry>>)
        XRead(std::string key, std::string id, StreamReadOptions read, const CallOptions& options);
    bbt_co_async(result<std::vector<StreamEntry>>) XReadGroup(
        std::string key,
        std::string group,
        std::string consumer,
        std::string id,
        StreamReadOptions read,
        const CallOptions& options);
    bbt_co_async(result<std::int64_t>)
        XAck(std::string key, std::string group, std::vector<std::string> ids, const CallOptions& options);
    bbt_co_async(result<ScanPage<std::string>>)
        Scan(std::uint64_t cursor, ScanOptions scan, const CallOptions& options);
    bbt_co_async(result<ScanPage<HashEntries::value_type>>)
        HScan(std::string key, std::uint64_t cursor, ScanOptions scan, const CallOptions& options);
    bbt_co_async(result<ScanPage<std::string>>)
        SScan(std::string key, std::uint64_t cursor, ScanOptions scan, const CallOptions& options);
    bbt_co_async(result<ScanPage<ScoredMember>>)
        ZScan(std::string key, std::uint64_t cursor, ScanOptions scan, const CallOptions& options);
    bbt_co_async(result<std::string>) ScriptLoad(std::string script, const CallOptions& options);
    bbt_co_async(result<std::string>) FunctionLoad(std::string library, bool replace, const CallOptions& options);
    bbt_co_async(result<RespValue>) Eval(
        std::string script,
        std::vector<std::string> keys,
        std::vector<std::string> args,
        const CallOptions& options);
    bbt_co_async(result<RespValue>) EvalSha(
        std::string sha,
        std::vector<std::string> keys,
        std::vector<std::string> args,
        const CallOptions& options);
    bbt_co_async(result<RespValue>) FCall(
        std::string function,
        std::vector<std::string> keys,
        std::vector<std::string> args,
        const CallOptions& options);

    result<RedisPipeline> BeginPipeline();

    /**
     * Reserve the idle Session until EXEC, DISCARD, or Close settles the transaction.
     */
    result<RedisTransaction> BeginTransaction();

    /**
     * Read the next RESP3 Push using the Session's single reader; concurrent I/O is refused.
     * A wait timeout permits another read. Cancellation or queue overflow retires the stream.
     */
    bbt_co_async(result<RespValue>) NextPush(const CallOptions& options);

    /**
     * Transfer this Session to an RESP3 subscription for distinct binary-safe channels.
     * The source handle is consumed even on failure or if the operation is never awaited.
     */
    bbt_co_async(result<RedisSubscription>) Subscribe(std::vector<std::string> topics, const CallOptions& options) &&;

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
    static bbt_co_async(result<RespValue>) ExecuteChecked(
        std::shared_ptr<Lease> lease,
        std::vector<std::string> args,
        const CallOptions& options,
        ReplyProjector project);
    template <class T, class Projection>
    bbt_co_async(result<T>) Project(std::vector<std::string> args, const CallOptions& options, Projection projection);

    result<void> CheckPipelineAdmission() const;
    static result<void> CloseLease(
        std::shared_ptr<Lease> lease,
        std::optional<bbt::coroutine::Deadline> deadline,
        const std::optional<Error>& reason,
        const std::shared_ptr<RedisTransaction::State>& transaction = {});
    static bbt_co_async(result<RedisPipelineResult>) ExecutePipeline(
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
