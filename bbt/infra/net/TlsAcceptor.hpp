#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <bbt/infra/net/interface/IAcceptor.hpp>

namespace bbt::infra::net {

class TlsContext;

/**
 * @brief TLS 服务端配置：证书链、私钥、可选客户端 CA 信任集与握手超时。
 */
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
 * Only a successful handshake yields a connection. A peer protocol error closes the TCP connection
 * and returns protocol_error, allowing the accept loop to continue. The handshake has a bounded budget.
 * Native TLS types are private. See IConnection::CoWrite for TLS retirement.
 */
class BBT_INFRA_API TlsAcceptor final : public IAcceptor {
public:
    /**
     * @brief 在已有 TCP 接纳角色之上构造 TLS 接纳器。
     *
     * @param acceptor 下层 TCP 接纳角色，不得为空（为空时抛 std::invalid_argument），由本对象共享持有
     * @param options 服务端证书链、私钥、客户端 CA 与握手超时配置
     */
    TlsAcceptor(std::shared_ptr<IAcceptor> acceptor, TlsServerOptions options);
    ConnectionResult Accept(const bbt::co::WaitOptions& options = {}) override;

    void Close() noexcept override { m_acceptor->Close(); }

    std::error_code LocalAddresses(std::vector<Address>& out) const override { return m_acceptor->LocalAddresses(out); }

    RoleDomain GetDomain() const noexcept override { return m_acceptor->GetDomain(); }

private:
    std::shared_ptr<IAcceptor> m_acceptor;
    std::shared_ptr<const TlsContext> m_context;
};

// clang-format off
}
// clang-format on
