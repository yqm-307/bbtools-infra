#include <bbt/infra/redis/CoRedisCli.hpp>
#include <bbt/infra/redis/CoRedisPool.hpp>
#include <bbt/infra/redis/interface/IRedisCli.hpp>
#include <bbt/infra/redis/RedisValueCodec.hpp>
#include <bbt/infra/redis/RedisSession.hpp>

#include <cstdint>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

using namespace bbt::infra;
static_assert(std::is_abstract_v<redis::IRedisCli>);
static_assert(std::has_virtual_destructor_v<redis::IRedisCli>);
static_assert(std::is_convertible_v<redis::CoRedisCli*, redis::IRedisCli*>);
static_assert(std::is_convertible_v<redis::CoRedisPool*, redis::IRedisCli*>);
static_assert(!std::is_abstract_v<redis::CoRedisCli>);
static_assert(!std::is_abstract_v<redis::CoRedisPool>);

struct CustomCodecValue {};

namespace bbt::infra {

template <> struct ValueCodec<CustomCodecValue, redis::RespValue> {
    static result<redis::RespValue> Encode(const CustomCodecValue&);
    static result<CustomCodecValue> Decode(const redis::RespValue&);
};

// clang-format off
}
// clang-format on

using Int64Codec = bbt::infra::ValueCodec<std::int64_t, redis::RespValue>;
using OptionalCodec = bbt::infra::ValueCodec<std::optional<std::string>, redis::RespValue>;
using VectorCodec = bbt::infra::ValueCodec<std::vector<std::uint32_t>, redis::RespValue>;
using CustomCodec = bbt::infra::ValueCodec<CustomCodecValue, redis::RespValue>;

static_assert(std::is_same_v<decltype(Int64Codec::Encode(std::declval<std::int64_t>())), result<redis::RespValue>>);
static_assert(
    std::is_same_v<decltype(Int64Codec::Decode(std::declval<const redis::RespValue&>())), result<std::int64_t>>);
static_assert(std::is_same_v<
              decltype(OptionalCodec::Encode(std::declval<const std::optional<std::string>&>())),
              result<redis::RespValue>>);
static_assert(std::is_same_v<
              decltype(VectorCodec::Decode(std::declval<const redis::RespValue&>())),
              result<std::vector<std::uint32_t>>>);
static_assert(
    std::is_same_v<decltype(CustomCodec::Encode(std::declval<const CustomCodecValue&>())), result<redis::RespValue>>);
static_assert(
    std::is_same_v<decltype(CustomCodec::Decode(std::declval<const redis::RespValue&>())), result<CustomCodecValue>>);

void Consume(redis::CoRedisCli& client, redis::CoRedisPool& pool, const CallOptions& options)
{
    auto one = bbt_co_await client.Ping(options);
    auto many = bbt_co_await pool.Ping(options);
    redis::IRedisCli& one_interface = client;
    redis::IRedisCli& pool_interface = pool;
    auto abstract_one = bbt_co_await one_interface.Ping(options);
    auto abstract_many = bbt_co_await pool_interface.Ping(options);
    static_assert(std::is_same_v<decltype(one), result<void>>);
    static_assert(std::is_same_v<decltype(many), result<void>>);
    static_assert(std::is_same_v<decltype(abstract_one), result<void>>);
    static_assert(std::is_same_v<decltype(abstract_many), result<void>>);
}

void ConsumeSession(redis::RedisSession& session, const CallOptions& options)
{
    auto raw = bbt_co_await session.Execute({"PING"}, options);
    static_assert(std::is_same_v<decltype(raw), result<redis::RespValue>>);
    (void)raw;
}
