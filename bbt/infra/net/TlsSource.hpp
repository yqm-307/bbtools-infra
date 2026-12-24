#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <bbt/infra/net/interface/ISource.hpp>

namespace bbt::infra::net {

class TlsContext;

/**
 * @brief TLS 客户端配置：对端校验名、CA 信任集、可选客户端证书、握手超时与 TLS 1.3 开关。
 */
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
class BBT_INFRA_API TlsSource final : public ISource {
public:
    /**
     * @brief 在已有 TCP 连接源之上构造 TLS 连接源。
     *
     * @param source 下层 TCP 连接源，不得为空（为空时抛 std::invalid_argument），由本对象共享持有
     * @param options 对端证书校验、可选双向认证与握手超时配置
     */
    TlsSource(std::shared_ptr<ISource> source, TlsClientOptions options);
    ConnectionResult Connect(const Address& address, const bbt::co::WaitOptions& options = {}) override;

    bool IsRunning() const noexcept override { return m_source->IsRunning(); }

    bool IsStopped() const noexcept override { return m_source->IsStopped(); }

    RoleDomain GetDomain() const noexcept override { return m_source->GetDomain(); }

private:
    friend struct TlsDialHook;

    std::shared_ptr<ISource> m_source;
    std::shared_ptr<const TlsContext> m_context;
};

// clang-format off
}
// clang-format on
