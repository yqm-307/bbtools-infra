#pragma once

/**
 * @file LoopbackHost.hpp
 * @brief 两个 TCP 示例共用的单 Engine 宿主入口；主协程发布，原生主线程 Run。
 */
#include <chrono>
#include <memory>
#include <string>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/Engine.hpp>

namespace loopback {
namespace net = bbt::infra::net;

inline bbt::co::WaitOptions Soon()
{
    return {std::chrono::steady_clock::now() + std::chrono::seconds(3)};
}

void Check(bool condition, const char* message);
net::Address StartListener(const std::shared_ptr<net::Engine>& engine);
std::string CoReadBytes(net::IConnection& conn, std::size_t size, const bbt::co::WaitOptions& wait);
// clang-format off
}
// clang-format on

bbt::co::RuntimeOptions loopback_runtime_options();

inline void setup_runtime() {}

int bbtco_main_host_hook(bbt::co::HostHookContext& ctx);
