#pragma once

/**
 * Client TLS over the existing reactor-owned byte stream. One active caller per stream.
 */
#include <memory>
#include <string>
#include <string_view>

#include <bbt/infra/Result.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/CoTcpConnection.hpp>

namespace bbt::infra::net {

class TlsClientStream {
public:
    struct Config {
        std::string peer_name;
        std::string ca_file;
        std::string certificate_file;
        std::string private_key_file;
    };

    static result<std::unique_ptr<TlsClientStream>> Create(const Address& address, Config config);
    ~TlsClientStream();

    std::error_code Handshake(CoTcpConnection& tcp, const bbt::coroutine::WaitOptions& wait);
    std::tuple<Buffer, std::error_code> Read(CoTcpConnection& tcp, const bbt::coroutine::WaitOptions& wait);
    std::tuple<Buffer, std::error_code> TryRead(CoTcpConnection& tcp, const bbt::coroutine::WaitOptions& wait);
    std::tuple<std::size_t, std::error_code> Write(
        CoTcpConnection& tcp,
        std::string_view data,
        const bbt::coroutine::WaitOptions& wait);

private:
    struct State;
    explicit TlsClientStream(std::unique_ptr<State> state);
    std::tuple<Buffer, std::error_code> Read(
        CoTcpConnection& tcp,
        const bbt::coroutine::WaitOptions& wait,
        bool blocking);
    std::unique_ptr<State> m_state;
};

// clang-format off
}
// clang-format on
