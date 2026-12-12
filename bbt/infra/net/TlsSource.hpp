#pragma once

#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <bbt/infra/net/ISource.hpp>

namespace bbt::infra::net {

class TlsContext;

struct TlsClientOptions {
    std::string server_name;
    std::string ca_file;

    /* Optional PEM client identity. Set both paths or leave both empty. */
    std::string certificate_chain_file{};
    std::string private_key_file{};

    /* Maximum time allotted to the TLS handshake after TCP connect. */
    std::chrono::milliseconds handshake_timeout{std::chrono::seconds{5}};

    /* TLS 1.3 is opt-in for server-authentication-only clients. */
    bool allow_tls13{false};
};

/**
 * @brief TLS client over a source that delivers TCP connections. Verifies the required DNS name or IP
 * against the peer certificate, using system trust when ca_file is empty. Defaults to TLS 1.2 AEAD suites.
 *
 * The handshake uses the existing execution domain and has a separate bounded budget. The optional client
 * identity is used for mutual TLS when configured by the server. Only a successful handshake delivers a connection.
 * Native TLS types are private. See IConnection::CoWrite for TLS retirement.
 */
class TlsSource final : public ISource, public IPhysicalDialSource {
public:
    TlsSource(std::shared_ptr<ISource> source, TlsClientOptions options);
    ConnectionResult Connect(const Address& address, const bbt::coroutine::WaitOptions& options = {}) override;

    PhysicalDialResult ConnectPhysical(
        const Address& address,
        const bbt::coroutine::WaitOptions& options,
        PhysicalDialReservation reservation) override;

    bool SupportsTransportHandoff() const noexcept override;

    bool IsRunning() const noexcept override { return m_source->IsRunning(); }

    bool IsStopped() const noexcept override { return m_source->IsStopped(); }

    RoleDomain GetDomain() const noexcept override { return m_source->GetDomain(); }

private:
    friend struct DialAccess;
    friend struct TlsDialHook;
    PhysicalDialResult ConnectPhysical(
        const Address& address,
        const bbt::coroutine::WaitOptions& options,
        PhysicalDialReservation reservation,
        const std::function<void(const std::shared_ptr<IConnection>&)>& on_transport);

    std::shared_ptr<ISource> m_source;
    std::shared_ptr<const TlsContext> m_context;
};

// clang-format off
}
// clang-format on
