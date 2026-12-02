#pragma once

#include "TestSupport.hpp"

#include <bbt/infra/redis/CoRedisPool.hpp>

#include <csignal>
#include <cstdlib>
#include <string>

namespace redis_net_test {

inline int SentinelPort(const char* name)
{
    const char* value = std::getenv(name);
    CHECK(value != nullptr);
    return std::atoi(value);
}

inline pid_t SentinelPid()
{
    const char* value = std::getenv("BBT_SENTINEL_MASTER_PID");
    CHECK(value != nullptr);
    return static_cast<pid_t>(std::atoi(value));
}

inline redis::CoRedisPool::PoolOptions SentinelPoolOptions()
{
    redis::RedisSentinelOptions sentinel;
    sentinel.addresses = {Loopback(SentinelPort("BBT_SENTINEL_BAD_PORT")), Loopback(SentinelPort("BBT_SENTINEL_PORT"))};
    sentinel.master_name = "mymaster";
    return {1, 2, {}, std::move(sentinel)};
}

inline void SentinelTopology()
{
    Host host;
    auto created = redis::CoRedisPool::Create(host.engine, Loopback(1), SentinelPoolOptions());
    CHECK(created);
    auto pool = std::move(created).value();

    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until(5s)); }));
    CHECK(pool->Generation() == 1);
    CHECK(pool->DataAddress().ToString() == Loopback(SentinelPort("BBT_SENTINEL_MASTER_PORT")).ToString());

    auto held = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(held);
    auto old_session = std::move(held).value();

    const std::string unknown_key("sentinel:unknown");
    CHECK(::kill(SentinelPid(), SIGSTOP) == 0);
    auto unknown =
        host.Submit([&] { return bbt_co_await old_session.Execute({"SET", unknown_key, "committed"}, Until(3s)); });
    std::this_thread::sleep_for(100ms);
    CHECK(::kill(SentinelPid(), SIGKILL) == 0);
    auto unknown_result = Get(unknown);
    CHECK(!unknown_result);
    CHECK(unknown_result.error().code == ErrorCode::OutcomeUnknown);
    CHECK(unknown_result.error().request_phase == RequestPhase::RequestCommitted);

    CHECK(WaitUntil(
        [&] {
            auto attempt = host.Call([&] { return bbt_co_await pool->Connect(Until(300ms)); });
            return attempt && pool->Generation() == 2;
        },
        8s));
    CHECK(pool->Generation() == 2);
    CHECK(pool->DataAddress().ToString() == Loopback(SentinelPort("BBT_SENTINEL_REPLICA_PORT")).ToString());

    auto old_result = host.Call([&] { return bbt_co_await old_session.Execute({"PING"}, Until()); });
    CHECK(!old_result);
    CHECK(
        old_result.error().code == ErrorCode::Closed || old_result.error().code == ErrorCode::TransportError
        || old_result.error().code == ErrorCode::RuntimeUnavailable);
    CHECK(host.Call([&] { return bbt_co_await pool->Set("sentinel:after", "new", Until()); }));

    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
    CHECK(pool->Generation() == 2);
    CHECK(pool->DataAddress().ToString() == Loopback(SentinelPort("BBT_SENTINEL_REPLICA_PORT")).ToString());

    (void)pool->Close();
    host.Finish();
    std::cout << "sentinel_topology discovery=1 ordered_fallback=1 unknown_write=OutcomeUnknown/RequestCommitted"
                 " master_switch=1 old_retired=1 explicit_repair=1 generation=2 control_data_separate=1\n";
}

inline void SentinelDiscoveryFailure()
{
    Host host;
    redis::RedisSentinelOptions sentinel;
    sentinel.addresses = {Loopback(SentinelPort("BBT_SENTINEL_BAD_PORT"))};
    sentinel.master_name = "mymaster";
    auto created = redis::CoRedisPool::Create(host.engine, Loopback(1), {1, 0, {}, std::move(sentinel)});
    CHECK(created);
    auto pool = std::move(created).value();
    auto failed = host.Call([&] { return bbt_co_await pool->Connect(Until(500ms)); });
    CHECK(!failed);
    CHECK(
        failed.error().code == ErrorCode::TransportError || failed.error().code == ErrorCode::RuntimeUnavailable
        || failed.error().code == ErrorCode::TimedOut);
    CHECK(pool->Generation() == 0);
    (void)pool->Close();
    host.Finish();
    std::cout << "sentinel_discovery_failure failed=1 unready=1 generation=0\n";
}

// clang-format off
}
// clang-format on
