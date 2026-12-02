#pragma once

#include <chrono>
#include <memory>
#include <string>
#include <bbt/infra/net/IAcceptor.hpp>

namespace bbt::infra::net {

class TlsContext;

struct TlsServerOptions {
    std::string certificate_chain_file;
    std::string private_key_file;

    /* A PEM trust bundle. When set, require and verify the client's certificate. */
    std::string client_ca_file{};

    /* Maximum time allotted to each peer TLS handshake after TCP accept. */
    std::chrono::milliseconds handshake_timeout{std::chrono::seconds{5}};
};

/**
 * @brief TLS server over an acceptor that delivers TCP connections. Loads a PEM certificate chain
 * and private key and uses TLS 1.2 AEAD suites. An empty client_ca_file disables client authentication.
 *
 * Only a successful handshake yields a connection. A failed peer handshake returns protocol_error with
 * the original TCP reclaim receipt, allowing the accept loop to continue. The handshake has its own bounded
 * budget. Native TLS types are private. See ICoConnection::Write for TLS retirement.
 */
class TlsAcceptor final : public IAcceptor {
public:
    TlsAcceptor(std::shared_ptr<IAcceptor> acceptor, TlsServerOptions options);
    ConnectionResult Accept(const bbt::coroutine::WaitOptions& options = {}) override;

    void StopAccepting() noexcept override { m_acceptor->StopAccepting(); }

    std::error_code Close(const CloseOptions& options = {}) noexcept override { return m_acceptor->Close(options); }

    bool AcceptingStopped() const noexcept override { return m_acceptor->AcceptingStopped(); }

    bool IsRunning() const noexcept override { return m_acceptor->IsRunning(); }

    bool IsDeliveryConfigured() const noexcept override { return m_acceptor->IsDeliveryConfigured(); }

    std::error_code LocalAddresses(std::vector<Address>& out) const override { return m_acceptor->LocalAddresses(out); }

    RoleDomain GetDomain() const noexcept override { return m_acceptor->GetDomain(); }

private:
    std::shared_ptr<IAcceptor> m_acceptor;
    std::shared_ptr<const TlsContext> m_context;
};

// clang-format off
}
// clang-format on
