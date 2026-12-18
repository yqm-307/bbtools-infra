#pragma once

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/mongo/Collection.hpp>
#include <bbt/infra/mongo/Database.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/redis/CoRedisPool.hpp>
#include <bbt/infra/rpc/CoRpcClient.hpp>
#include <bbt/infra/rpc/CoRpcServer.hpp>
#include <atomic>
#include <exception>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <unistd.h>

namespace co = bbt::coroutine;
using namespace bbt::infra;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

struct Args {
    std::string mode;
    unsigned seconds;
    std::uint64_t seed;
    unsigned redis_port;
    unsigned mongo_port;
    std::filesystem::path evidence;
    bool negative;
};

inline void Check(bool ok, const char* label)
{
    if (!ok)
        throw std::runtime_error(label);
}

template <class T> T Take(result<T> value, const char* label)
{
    if (!value) {
        throw std::runtime_error(
            std::string(label) + " code=" + std::to_string(static_cast<int>(value.error().code)) + " "
            + value.error().message);
    }
    if constexpr (!std::is_void_v<T>)
        return std::move(value).value();
}

inline CallOptions Until(std::chrono::milliseconds duration = 2s)
{
    return {Clock::now() + duration};
}

inline net::Address Loopback(unsigned port = 0)
{
    std::error_code error;
    auto address = net::Address::Ip("127.0.0.1", port, error);
    Check(!error, "loopback_address");
    return address;
}

bbt_co_async inline void Pause(std::chrono::milliseconds ms)
{
    (void)bbt_co_await bbtco_sleep(ms.count());
}

template <class Pred> bbt_co_async void Await(Pred pred, const char* label)
{
    const auto end = Clock::now() + 2s;
    while (!pred()) {
        Check(Clock::now() < end, label);
        bbt_co_await Pause(1ms);
    }
}

/**
 * @brief 每个分离协程仅回传一次结果；异常展开时析构仍等待任务结束。
 */
class Task {
public:
    template <class F>
    explicit Task(F fn) :
        done_(co::Chan<std::exception_ptr, 1>())
    {
        bbtco [done = done_, fn = std::move(fn)]() mutable {
            std::exception_ptr failure;
            try {
                fn();
            } catch (...) {
                failure = std::current_exception();
            }
            if (done->TryWrite(failure) != 0)
                std::terminate();
        };
    }

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    bbt_co_async void Join()
    {
        if (!done_)
            return;
        std::exception_ptr failure;
        if (bbt_co_await done_->TryRead(failure, 6000) != 0) {
            std::cerr << "FAIL task_drain_deadline\n" << std::flush;

            /**
             * 不能继续展开栈，否则任务捕获的引用可能悬空。
             */
            std::terminate();
        }
        done_.reset();
        if (failure)
            std::rethrow_exception(failure);
    }

    ~Task()
    {
        try {
            bbt_co_await Join();
        } catch (const std::exception& e) {
            std::cerr << "SECONDARY_FAILURE " << e.what() << '\n';
        }
    }

private:
    decltype(co::Chan<std::exception_ptr, 1>()) done_;
};

class Gate {
public:
    std::atomic_bool entered{false};
    std::atomic_bool released{false};

    bbt_co_async void Hold()
    {
        entered.store(true);
        bbt_co_await Await([&] { return released.load(); }, "gate_deadline");
    }

    void Release() { released.store(true); }
};

inline std::pair<std::size_t, std::size_t> Resources()
{
    using Iter = std::filesystem::directory_iterator;
    return {std::distance(Iter("/proc/self/fd"), Iter{}), std::distance(Iter("/proc/self/task"), Iter{})};
}

/**
 * @brief Run/Join 留在原生线程；共享 engine 的组件必须先关闭。
 */
class EngineHost {
public:
    std::shared_ptr<net::Engine> engine = net::Engine::Create(nullptr);
    std::shared_ptr<net::TcpClient> source = std::make_shared<net::TcpClient>(engine);

    bbt_co_native_only void Start(int socket_send_buffer = 0)
    {
        Check(!co::IsInCoroutineContext(), "engine_start_requires_native_host");
        acceptor_ = std::make_shared<net::TcpServer>(engine);
        Check(!acceptor_->EnableAcceptHandoff(32), "accept_handoff");
        net::EngineConfig config;
        config.runtime_progress = net::RuntimeProgress::Independent;
        config.options.num_event_loop = 1;
        config.options.socket_send_buffer = socket_send_buffer;
        config.listen_addresses = {Loopback()};
        runner_ = std::thread([this, config] { error_ = engine->Run(config); });
        const auto end = Clock::now() + 3s;
        while (engine->Phase() != net::EnginePhase::Running) {
            if (engine->Phase() == net::EnginePhase::Stopped || Clock::now() >= end) {
                Close();
                throw std::runtime_error("engine_start: " + error_.message());
            }
            std::this_thread::sleep_for(1ms);
        }
    }

    auto Acceptor() const { return acceptor_; }

    unsigned Port()
    {
        std::vector<net::Address> addresses;
        Check(!engine->LocalAddresses(addresses) && addresses.size() == 1, "bound_listener");
        return addresses[0].Port();
    }

    bbt_co_native_only void Close()
    {
        if (runner_.joinable()) {
            (void)engine->Close();
            runner_.join();
        }
    }

    void VerifyClosed()
    {
        Close();
        Check(
            !error_ && engine->Phase() == net::EnginePhase::Stopped && engine->CountConnections() == 0,
            "engine_reclaimed");
        std::cout << "ENGINE_CLEAN connections=0 joined=1\n";
    }

    ~EngineHost() { Close(); }

private:
    std::shared_ptr<net::TcpServer> acceptor_;
    std::error_code error_;
    std::thread runner_;
};

inline auto RpcClient(const EngineHost& host, std::string id)
{
    rpc::ClientOptions options;
    options.SetLocalIdentity(std::move(id)).SetTrustedNetworkPlaintext(true);
    return Take(rpc::CoRpcClient::Create(host.source, options), "rpc_client_create");
}

inline auto RpcServer(EngineHost& host, const std::shared_ptr<rpc::CoRpcClient>& owner)
{
    rpc::ServerOptions options;
    options.SetListenAddress(Loopback());
    return Take(
        rpc::CoRpcServer::Create(
            host.Acceptor(),
            owner,
            [](rpc::AdmissionItem&&) {
                return result<void>::err(MakeError(ErrorCode::InvalidArgument, "unexpected unregistered admission"));
            },
            options),
        "rpc_server_create");
}

inline auto Reply(const rpc::Request& req, const std::string& payload)
{
    auto res = rpc::Response::FromRequest(req);
    res.SetPayload({payload.begin(), payload.end()});
    return result<rpc::Response>::ok(std::move(res));
}

inline auto RpcRequest(const std::string& method, std::uint64_t id, const std::string& payload)
{
    rpc::Request req("mixed", method);
    req.SetRequestId(std::to_string(id))
        .SetReply(rpc::ReplyMode::Required)
        .SetTraffic(rpc::TrafficClass::Service)
        .SetOrderingKey(std::to_string(id))
        .SetSequence(1)
        .SetRequestSchema("mixed.request")
        .SetResponseSchema("mixed.response")
        .SetPayload({payload.begin(), payload.end()});
    return req;
}

inline auto HttpClient(const EngineHost& host, unsigned port, bool short_connections = false)
{
    http::ClientOptions options;
    options.base_url = "http://127.0.0.1:" + std::to_string(port);
    options.SetTimeout(2s);
    if (short_connections)
        options.limits.max_keepalive_connections = 0;
    return Take(http::Client::Create(host.source, options), "http_client_create");
}

inline auto Doc(const std::string& json)
{
    return Take(mongo::Document::FromJson(json), "fixture_bson");
}

inline auto Mongo(unsigned port)
{
    const auto uri = "mongodb://127.0.0.1:" + std::to_string(port) + "/?directConnection=true&retryWrites=false";
    auto client = Take(mongo::MongoClient::Create({uri, 2, 16, 900ms, 900ms, 900ms, 900ms}), "mongo_create");
    Take(client->Start(), "mongo_start");
    return client;
}

inline auto Redis(const EngineHost& host, unsigned port, std::size_t connections = 2, std::size_t waiters = 8)
{
    redis::CoRedisPool::PoolOptions options;
    options.connections = connections;
    options.max_waiters = waiters;
    return Take(redis::CoRedisPool::Create(host.source, Loopback(port), options), "redis_create");
}
