/**
 * PoolOptions 旧聚合用法的编译探针：默认构造 + 成员赋值 + 花括号列表，
 * 只做语法检查（不链接、不运行），由 PoolOptionsLegacyCompile.cmake 驱动。
 */
#include <bbt/infra/redis/CoRedisPool.hpp>

#include <cstddef>
#include <utility>

namespace {

using PoolOptions = bbt::infra::redis::CoRedisPool::PoolOptions;

void LegacyDefaultConstruct()
{
    PoolOptions options;
    options.connections = 2;
    options.max_waiters = 1;
}

void LegacyBraceLists()
{
    PoolOptions pair{2, 4};
    PoolOptions copied = {1, 0};
    bbt::infra::redis::RedisHandshake handshake;
    PoolOptions full{1, 1, std::move(handshake)};
}

// clang-format off
}
// clang-format on

int main()
{
    LegacyDefaultConstruct();
    LegacyBraceLists();
    return 0;
}
