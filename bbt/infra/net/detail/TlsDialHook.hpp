#pragma once

#include <functional>
#include <bbt/infra/net/interface/ISource.hpp>

namespace bbt::infra::net {

class TlsSource;

struct TlsDialHook {
    static std::error_code PreflightConfig(const TlsSource& source) noexcept;

    /**
     * Report the connected TCP handle before starting the handshake so the caller can close it.
     */
    static ConnectionResult ConnectWithTransportHook(
        TlsSource& source,
        const Address& address,
        const bbt::coroutine::WaitOptions& options,
        const std::function<void(const std::shared_ptr<IConnection>&)>& on_transport);
};

// clang-format off
}
// clang-format on
