#include "LoopbackHost.hpp"

#include <condition_variable>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <vector>

namespace net = bbt::infra::net;

namespace {
struct HostGate {
    std::mutex mutex;
    std::condition_variable changed;
    std::shared_ptr<net::Engine> engine;
    net::EngineConfig config;
    bool main_done{false};
};

HostGate gate;
// clang-format off
}
// clang-format on

void loopback::Check(bool condition, const char* message)
{
    if (!condition) {
        std::cerr << message << '\n';
        throw std::runtime_error(message);
    }
}

net::Address loopback::StartListener(const std::shared_ptr<net::Engine>& engine)
{
    Check(!engine->EnableAcceptHandoff(4), "enable accept handoff");
    net::EngineConfig config;
    std::error_code error;
    config.listen_addresses = {net::Address::Ip("127.0.0.1", 0, error)};
    Check(!error, "listen address");
    config.runtime_progress = net::RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    {
        std::lock_guard<std::mutex> lock(gate.mutex);
        gate.engine = engine;
        gate.config = std::move(config);
    }
    gate.changed.notify_one();
    Check(static_cast<bool>(engine->CoWaitRunning(Soon())), "engine not running");
    std::vector<net::Address> addresses;
    Check(!engine->LocalAddresses(addresses) && addresses.size() == 1, "bound address");
    return addresses.front();
}

std::string loopback::CoReadBytes(net::IConnection& conn, std::size_t size, const bbt::coroutine::WaitOptions& wait)
{
    std::string data;
    while (data.size() < size) {
        auto [buffer, error] = conn.CoRead(wait);
        Check(!error && !buffer.Empty(), "CoRead bytes");
        data += buffer.CopyTo();
    }
    return data;
}

void setup_runtime()
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_bbt_coroutine_config->m_cfg_stack_size = 128 * 1024;
    g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
}

int bbtco_main_host_hook(bbt::coroutine::HostHookContext& ctx)
{
    ctx.OnMainTaskDone([] {
        std::shared_ptr<net::Engine> engine;
        {
            std::lock_guard<std::mutex> lock(gate.mutex);
            gate.main_done = true;
            engine = gate.engine;
        }
        gate.changed.notify_one();
        if (engine) {
            (void)engine->Close();
        }
    });

    std::unique_lock<std::mutex> lock(gate.mutex);
    gate.changed.wait(lock, [] { return gate.engine || gate.main_done; });
    if (gate.main_done) {
        return 0;
    }
    const auto engine = gate.engine;
    lock.unlock();
    const auto error = engine->Run(gate.config);
    if (error) {
        std::cerr << "Engine::Run: " << error.message() << '\n';
        if (engine->Phase() == net::EnginePhase::Closing) {
            if (const auto close_error = engine->FinalizeNative()) {
                std::cerr << "Engine::FinalizeNative: " << close_error.message() << '\n';
            }
        }
        return 1;
    }
    return engine->Phase() == net::EnginePhase::Stopped && engine->CountConnections() == 0 ? 0 : 1;
}
