#include <bbt/infra/redis/RedisTransaction.hpp>

#include <utility>

namespace bbt::infra::redis {

RedisTransaction::RedisTransaction(std::shared_ptr<State> state) noexcept
    : state_(std::move(state))
{
}

RedisTransaction& RedisTransaction::operator=(RedisTransaction&& other) noexcept
{
    if (this != &other) {
        (void)Close();
        state_ = std::move(other.state_);
    }
    return *this;
}

RedisTransaction::~RedisTransaction() noexcept
{
    (void)Close();
}

bbt_co_async(result<void>)
    RedisTransaction::ExecuteStatus(Step step, std::vector<std::string> args, CallOptions options)
{
    return bbt_co_bind([state = state_, step, args = std::move(args), options]() mutable -> result<void> {
        auto reply = bbt_co_await Execute(std::move(state), step, std::move(args), options);
        return reply ? result<void>::ok() : result<void>::err(std::move(reply.error()));
    });
}

bbt_co_async(result<void>) RedisTransaction::Watch(std::vector<std::string> keys, const CallOptions& options)
{
    keys.insert(keys.begin(), "WATCH");
    return ExecuteStatus(Step::Watch, std::move(keys), options);
}

bbt_co_async(result<void>) RedisTransaction::Multi(const CallOptions& options)
{
    return ExecuteStatus(Step::Multi, {"MULTI"}, options);
}

bbt_co_async(result<void>) RedisTransaction::Queue(std::vector<std::string> args, const CallOptions& options)
{
    return ExecuteStatus(Step::Queue, std::move(args), options);
}

bbt_co_async(result<RespValue>) RedisTransaction::Exec(const CallOptions& options)
{
    return Execute(state_, Step::Exec, {"EXEC"}, options);
}

bbt_co_async(result<void>) RedisTransaction::Discard(const CallOptions& options)
{
    return ExecuteStatus(Step::Discard, {"DISCARD"}, options);
}

// clang-format off
}
// clang-format on
