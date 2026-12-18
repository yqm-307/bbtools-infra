/**
 * 双进程 RPC 示例：服务端打印动态 loopback 端口，客户端发起 Call/Send。
 * 宿主把 stdin 的停止请求传给主协程，不持有 RPC 对象。
 */
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/rpc/CoRpcClient.hpp>
#include <bbt/infra/rpc/CoRpcServer.hpp>

#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <poll.h>
#include <string>
#include <thread>
#include <unistd.h>

using namespace std::chrono_literals;
namespace co = bbt::coroutine;
namespace rpc = bbt::infra::rpc;
namespace net = bbt::infra::net;
using bbt::infra::CallOptions;
using bbt::infra::result;
using Clock = std::chrono::steady_clock;

namespace {

/**
 * 原生宿主只持有配置、停止信号与引擎发布门；协议与网络对象在运行时启动后创建。
 */
struct Host {
    std::mutex mutex;
    std::condition_variable cv;
    bool published{false};
    bool server_mode{false};
    std::shared_ptr<net::Engine> engine;
    net::EngineConfig config;
    co::sync::CoSignal stop;
    std::atomic<bool> main_done{false};
    std::atomic<bool> normal_stop{false};
    std::uint16_t peer_port{0};
};

Host* g_host = nullptr;

int Fail(const char* message)
{
    std::cerr << "FAIL " << message << '\n';
    return 1;
}

/**
 * stdin 由原生线程有界读取。主任务提前结束时无需等 stdin，宿主也能收回此线程。
 */
void WatchStdin(Host& host)
{
    const auto deadline = Clock::now() + 60s;
    std::string line;
    while (!host.main_done.load() && Clock::now() < deadline) {
        pollfd input{STDIN_FILENO, POLLIN, 0};
        const int ready = ::poll(&input, 1, 50);
        if (ready == 0 || (ready < 0 && errno == EINTR))
            continue;
        if (ready < 0 || (input.revents & (POLLERR | POLLNVAL)))
            break;
        char data[64];
        const auto count = ::read(STDIN_FILENO, data, sizeof(data));
        if (count < 0 && errno == EINTR)
            continue;
        if (count < 0)
            break;
        bool requested = count == 0;
        for (ssize_t i = 0; i < count && !requested; ++i) {
            if (data[i] == '\n') {
                requested = line == "shutdown";
                line.clear();
            } else if (line.size() < sizeof(data)) {
                line.push_back(data[i]);
            }
        }
        if (requested) {
            host.normal_stop.store(true);
            break;
        }
    }
    host.stop.Notify();
}

bbt_co_async int Serve(
    Host& host,
    const std::shared_ptr<net::TcpServer>& acceptor,
    const std::shared_ptr<rpc::CoRpcClient>& owner)
{
    auto admitted = std::make_shared<std::atomic<unsigned>>(0);
    auto created = rpc::CoRpcServer::Create(
        acceptor,
        owner,
        [admitted](rpc::AdmissionItem&&) {
            ++*admitted;
            return result<void>::ok();
        },
        rpc::ServerOptions{}.SetListenAddress(host.config.listen_addresses.front()));
    if (!created)
        return Fail("server create failed");
    auto server = std::move(created).value();
    if (!server->RegisterRpc(
            "svc/Echo",
            [admitted](rpc::Request request) {
                ++*admitted;
                auto reply = rpc::Response::FromRequest(request);
                reply.SetPayload(request.Payload());
                return result<rpc::Response>::ok(std::move(reply));
            })
        || !server->Start())
        return Fail("server start failed");
    const auto local = server->LocalAddress();
    if (!local)
        return Fail("server address unavailable");
    std::cout << "PORT " << local.value().Port() << '\n' << std::flush;

    const auto stopped = bbt_co_await host.stop.Wait({Clock::now() + 60s});
    const auto drained = bbt_co_await server->Shutdown(Clock::now() + 3s);
    if (!drained) {
        (void)server->Close();
        return Fail("server graceful close failed");
    }
    if (stopped != co::WaitStatus::Completed || !host.normal_stop.load())
        return Fail("server stopped without a stdin request");
    const auto stats = server->Stats();
    std::cout << "SERVER CLOSED ok admitted=" << admitted->load() << " accepted=" << stats.accepted_connections
              << " active=" << stats.active_connections << '\n'
              << std::flush;
    return 0;
}

bbt_co_async int CallPeer(const std::shared_ptr<rpc::CoRpcClient>& client, std::uint16_t port)
{
    const std::string target = "tcp://127.0.0.1:" + std::to_string(port);
    rpc::Request request("svc", "Echo");
    request.SetRequestId("consumer-call")
        .SetReply(rpc::ReplyMode::Required)
        .SetTraffic(rpc::TrafficClass::Service)
        .SetOrderingKey("k")
        .SetSequence(1)
        .SetRequestSchema("req")
        .SetResponseSchema("resp");
    const std::string payload = "consumer-payload";
    request.SetPayload({payload.begin(), payload.end()});
    const auto reply = bbt_co_await client->Call(target, std::move(request), CallOptions{Clock::now() + 5s});
    if (!reply || reply.value().RequestId() != "consumer-call"
        || std::string(reply.value().Payload().begin(), reply.value().Payload().end()) != payload)
        return Fail("call or echo correlation failed");

    rpc::Request message("svc", "Tell");
    message.SetMessageId("consumer-send")
        .SetReply(rpc::ReplyMode::None)
        .SetTraffic(rpc::TrafficClass::Service)
        .SetOrderingKey("k")
        .SetSequence(2)
        .SetRequestSchema("req")
        .SetResponseSchema("resp");
    rpc::SendOptions options;
    options.SetDeadline(Clock::now() + 5s);
    options.RequireRemoteAcceptance(true);
    if (!(bbt_co_await client->Send(target, std::move(message), options)))
        return Fail("send acceptance failed");
    const auto stats = client->Stats();
    if (stats.sessions != 1 || stats.links != 1)
        return Fail("expected exactly one session and one link");
    std::cout << "CONSUMER PASS sessions=" << stats.sessions << " links=" << stats.links << '\n' << std::flush;
    return 0;
}

bbt_co_async int RunRpc()
{
    auto& host = *g_host;
    auto engine = net::Engine::Create(nullptr);
    std::shared_ptr<net::TcpServer> acceptor;
    if (host.server_mode) {
        acceptor = std::make_shared<net::TcpServer>(engine);
        if (acceptor->EnableAcceptHandoff(64))
            return Fail("accept handoff configuration failed");
    }
    {
        std::lock_guard<std::mutex> lock(host.mutex);
        host.engine = engine;
        host.published = true;
        host.cv.notify_all();
    }
    if (!engine->CoWaitRunning({Clock::now() + 5s}))
        return Fail("engine not running");
    rpc::ClientOptions options;
    options.SetLocalIdentity(host.server_mode ? "session-server" : "session-client").SetTrustedNetworkPlaintext(true);
    auto created = rpc::CoRpcClient::Create(std::make_shared<net::TcpClient>(engine), options);
    if (!created)
        return Fail("client create failed");
    auto client = std::move(created).value();
    const int code = host.server_mode ? (bbt_co_await Serve(host, acceptor, client))
                                      : (bbt_co_await CallPeer(client, host.peer_port));
    if (!(bbt_co_await client->Shutdown(Clock::now() + 3s))) {
        (void)client->Close();
        if (code == 0)
            return Fail("client graceful close failed");
    }
    return code;
}

int RunHost(co::HostHookContext& context)
{
    auto& host = *g_host;
    context.OnMainTaskDone([&host] {
        std::shared_ptr<net::Engine> engine;
        {
            std::lock_guard<std::mutex> lock(host.mutex);
            host.main_done.store(true);
            engine = host.engine;
            host.cv.notify_all();
        }
        if (engine)
            (void)engine->Close();
    });
    std::shared_ptr<net::Engine> engine;
    {
        std::unique_lock<std::mutex> lock(host.mutex);
        if (!host.cv.wait_for(lock, 10s, [&host] { return host.published || host.main_done.load(); }))
            return Fail("host hook timed out waiting for engine publication");
        if (!host.published || host.main_done.load())
            return 0;
        engine = host.engine;
    }
    std::thread stdin_watcher;
    if (host.server_mode)
        stdin_watcher = std::thread([&host] { WatchStdin(host); });
    const auto error = engine->Run(host.config);
    host.main_done.store(true);
    host.stop.Notify();
    if (stdin_watcher.joinable())
        stdin_watcher.join();
    if (engine->Phase() == net::EnginePhase::Closing && engine->FinalizeNative())
        return Fail("engine native finalization failed");
    if (error || engine->Phase() != net::EnginePhase::Stopped || engine->CountConnections() != 0)
        return Fail("engine did not reach a clean Stopped phase");
    return 0;
}

void SetupRuntime()
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
    g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    Host host;
    host.config.runtime_progress = net::RuntimeProgress::Independent;
    host.config.options.num_event_loop = 1;
    if (argc == 2 && std::strcmp(argv[1], "server") == 0) {
        std::error_code error;
        host.config.listen_addresses = {net::Address::Ip("127.0.0.1", 0, error)};
        if (error)
            return Fail("listen address configuration failed");
        host.server_mode = true;
    } else if (argc == 3 && std::strcmp(argv[1], "client") == 0) {
        const auto* end = argv[2] + std::strlen(argv[2]);
        const auto parsed = std::from_chars(argv[2], end, host.peer_port);
        if (parsed.ec != std::errc{} || parsed.ptr != end || host.peer_port == 0)
            return Fail("invalid port");
    } else {
        return Fail("usage: server|client <port>");
    }
    g_host = &host;
    return co::RuntimeMain::RunWithSetupAndHostHook(&SetupRuntime, &RunRpc, &RunHost).exit_code;
}
