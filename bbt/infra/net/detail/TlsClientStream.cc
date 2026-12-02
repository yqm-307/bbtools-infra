#include <bbt/infra/net/detail/TlsClientStream.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <utility>

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <bbt/infra/net/Error.hpp>

namespace bbt::infra::net {
namespace {

constexpr std::size_t kPlaintextRecord = SSL3_RT_MAX_PLAIN_LENGTH;

std::error_code TlsIoError()
{
    ERR_clear_error();
    return std::make_error_code(std::errc::io_error);
}

std::string AddressIdentity(const Address& address)
{
    auto text = address.ToString();
    if (address.Family() == AddressFamily::IPv6) {

        /**
         * The scope selects the interface, not the certificate identity.
         */
        return text.substr(1, text.find_first_of("%]") - 1);
    }
    return text.substr(0, text.rfind(':'));
}

int RefusePassword(char*, int, int, void*)
{
    return 0;
}

int RefuseUnconfirmedClientAuth(SSL* ssl, X509**, EVP_PKEY**)
{

    /**
     * TLS 1.3 has no server Finished after the client presents its identity.
     * Do not report success (or write Redis bytes) if a TLS 1.3 peer asks for one.
     */
    return SSL_version(ssl) == TLS1_3_VERSION ? -1 : 0;
}

/**
 * No OpenSSL error queue or borrowed BIO storage may cross a coroutine wait.
 */
int Classify(SSL* ssl, int rc)
{
    const int status = SSL_get_error(ssl, rc);
    ERR_clear_error();
    return status;
}

std::error_code CheckDeadline(const bbt::coroutine::WaitOptions& wait)
{
    if (std::chrono::steady_clock::now() >= wait.deadline) {
        return std::make_error_code(std::errc::timed_out);
    }
    return {};
}

std::error_code Feed(SSL* ssl, const Buffer& encrypted)
{
    for (const auto& segment : encrypted.Segments()) {
        std::size_t written = 0;
        if (BIO_write_ex(SSL_get_rbio(ssl), segment.data, segment.size, &written) != 1 || written != segment.size) {
            return TlsIoError();
        }
    }
    return {};
}

std::tuple<bool, std::error_code> Flush(SSL* ssl, CoTcpConnection& tcp, const bbt::coroutine::WaitOptions& wait)
{
    auto* bio = SSL_get_wbio(ssl);

    /**
     * Only the reactor's terminal byte ledger can prove these bytes left the queue.
     * Slice the BIO output so e.g. a multi-record client certificate flight never needs one giant net write.
     */
    while (const auto pending = BIO_ctrl_pending(bio)) {
        if (auto error = CheckDeadline(wait)) {
            return {false, error};
        }
        std::string wire(std::min(pending, kPlaintextRecord), '\0');
        const auto size = wire.size();
        std::size_t read = 0;
        if (BIO_read_ex(bio, wire.data(), size, &read) != 1 || read != size) {
            return {false, TlsIoError()};
        }
        const auto [sent, error] = tcp.Write(std::move(wire), wait);
        if (error || sent != size) {
            return {sent == size && pending == size, error ? error : TlsIoError()};
        }
    }
    return {true, {}};
}

// clang-format off
}
// clang-format on

struct TlsClientStream::State {
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, &SSL_free};
};

TlsClientStream::TlsClientStream(std::unique_ptr<State> state)
    : m_state(std::move(state))
{
}

TlsClientStream::~TlsClientStream() = default;

result<std::unique_ptr<TlsClientStream>> TlsClientStream::Create(const Address& address, Config config)
{
    using Result = result<std::unique_ptr<TlsClientStream>>;
    auto invalid = [] {
        ERR_clear_error();
        return Result::err(
            MakeError(ErrorCode::InvalidArgument, "redis TLS: invalid trust or client identity configuration"));
    };
    if (config.peer_name.empty()) {
        config.peer_name = AddressIdentity(address);
    }
    const auto& name = config.peer_name;
    const auto local_pem = [](const std::string& path) {
        std::error_code error;
        return path.empty() || (path.find('\0') == std::string::npos && std::filesystem::is_regular_file(path, error));
    };
    if (config.certificate_file.empty() != config.private_key_file.empty() || name.empty()
        || name.find('\0') != std::string::npos || !local_pem(config.ca_file) || !local_pem(config.certificate_file)
        || !local_pem(config.private_key_file)) {
        return invalid();
    }

    ERR_clear_error();
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> ctx(SSL_CTX_new(TLS_client_method()), &SSL_CTX_free);
    if (!ctx || SSL_CTX_set_min_proto_version(ctx.get(), TLS1_2_VERSION) != 1) {
        return invalid();
    }
    SSL_CTX_set_options(ctx.get(), SSL_OP_NO_COMPRESSION | SSL_OP_NO_RENEGOTIATION);
    SSL_CTX_set_mode(ctx.get(), SSL_MODE_ENABLE_PARTIAL_WRITE);
    SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER, nullptr);
    SSL_CTX_set_default_passwd_cb(ctx.get(), RefusePassword);
    SSL_CTX_set_client_cert_cb(ctx.get(), RefuseUnconfirmedClientAuth);
    if (!config.certificate_file.empty() && SSL_CTX_set_max_proto_version(ctx.get(), TLS1_2_VERSION) != 1) {
        return invalid();
    }
    const int trusted = config.ca_file.empty() ? SSL_CTX_set_default_verify_paths(ctx.get())
                                               : SSL_CTX_load_verify_file(ctx.get(), config.ca_file.c_str());
    if (trusted != 1) {
        return invalid();
    }
    if (!config.certificate_file.empty()
        && (SSL_CTX_use_certificate_chain_file(ctx.get(), config.certificate_file.c_str()) != 1
            || SSL_CTX_use_PrivateKey_file(ctx.get(), config.private_key_file.c_str(), SSL_FILETYPE_PEM) != 1
            || SSL_CTX_check_private_key(ctx.get()) != 1)) {
        return invalid();
    }

    auto state = std::make_unique<State>();
    state->ssl.reset(SSL_new(ctx.get()));
    auto* ssl = state->ssl.get();
    if (!ssl) {
        return invalid();
    }
    std::error_code ip_error;
    if (Address::Ip(name, 0, ip_error).Valid()) {

        /**
         * OpenSSL IP matching checks iPAddress SAN; IP addresses must not use SNI.
         */
        if (X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), name.c_str()) != 1) {
            return invalid();
        }
    } else {
        if (name.size() > 253
            || name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-")
                   != std::string::npos) {
            return invalid();
        }
        SSL_set_hostflags(ssl, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
        if (SSL_set1_host(ssl, name.c_str()) != 1 || SSL_set_tlsext_host_name(ssl, name.c_str()) != 1) {
            return invalid();
        }
    }
    std::unique_ptr<BIO, decltype(&BIO_free)> input(BIO_new(BIO_s_mem()), &BIO_free);
    std::unique_ptr<BIO, decltype(&BIO_free)> output(BIO_new(BIO_s_mem()), &BIO_free);
    if (!input || !output) {
        return invalid();
    }
    BIO_set_mem_eof_return(input.get(), -1);
    SSL_set_bio(ssl, input.release(), output.release());
    SSL_set_connect_state(ssl);
    ERR_clear_error();
    return Result::ok(std::unique_ptr<TlsClientStream>(new TlsClientStream(std::move(state))));
}

std::error_code TlsClientStream::Handshake(CoTcpConnection& tcp, const bbt::coroutine::WaitOptions& wait)
{
    auto* ssl = m_state->ssl.get();
    for (;;) {
        if (auto error = CheckDeadline(wait)) {
            return error;
        }
        ERR_clear_error();
        const int status = Classify(ssl, SSL_do_handshake(ssl));
        if (status == SSL_ERROR_NONE) {
            if (SSL_get_verify_result(ssl) != X509_V_OK || !SSL_get0_peer_certificate(ssl)) {
                return TlsIoError();
            }
            return std::get<1>(Flush(ssl, tcp, wait));
        }
        if (status != SSL_ERROR_WANT_READ && status != SSL_ERROR_WANT_WRITE) {
            return TlsIoError();
        }
        if (auto error = std::get<1>(Flush(ssl, tcp, wait))) {
            return error;
        }
        if (status == SSL_ERROR_WANT_READ) {
            auto [encrypted, error] = tcp.Read(wait);
            if (error) {
                return error;
            }
            if (auto feed = Feed(ssl, encrypted)) {
                return feed;
            }
        }
    }
}

std::tuple<Buffer, std::error_code> TlsClientStream::Read(CoTcpConnection& tcp, const bbt::coroutine::WaitOptions& wait)
{
    return Read(tcp, wait, true);
}

std::tuple<Buffer, std::error_code> TlsClientStream::TryRead(
    CoTcpConnection& tcp,
    const bbt::coroutine::WaitOptions& wait)
{
    return Read(tcp, wait, false);
}

std::tuple<Buffer, std::error_code> TlsClientStream::Read(
    CoTcpConnection& tcp,
    const bbt::coroutine::WaitOptions& wait,
    bool blocking)
{
    auto* ssl = m_state->ssl.get();
    std::array<char, kPlaintextRecord> plaintext;
    for (;;) {
        if (auto error = CheckDeadline(wait)) {
            return {Buffer{}, error};
        }
        std::size_t read = 0;
        ERR_clear_error();
        const int status = Classify(ssl, SSL_read_ex(ssl, plaintext.data(), plaintext.size(), &read));
        if (status == SSL_ERROR_ZERO_RETURN) {
            return {Buffer{}, make_error_code(NetErrc::Eof)};
        }
        if (status != SSL_ERROR_NONE && status != SSL_ERROR_WANT_READ && status != SSL_ERROR_WANT_WRITE) {
            return {Buffer{}, TlsIoError()};
        }
        if (auto error = std::get<1>(Flush(ssl, tcp, wait))) {

            /**
             * Lost control bytes cannot be skipped on a future read, even a passive one.
             */
            (void)tcp.Close({}, make_error_code(NetErrc::Closed));
            return {Buffer{}, error};
        }
        if (status == SSL_ERROR_NONE) {
            Buffer out;
            out.WriteBytes({plaintext.data(), read});
            return {std::move(out), std::error_code{}};
        }
        if (status == SSL_ERROR_WANT_READ) {
            auto [encrypted, error] = blocking ? tcp.Read(wait) : tcp.TryRead();
            if (error) {
                return {Buffer{}, error};
            }
            if (auto feed = Feed(ssl, encrypted)) {
                return {Buffer{}, feed};
            }
        }
    }
}

std::tuple<std::size_t, std::error_code> TlsClientStream::Write(
    CoTcpConnection& tcp,
    std::string_view data,
    const bbt::coroutine::WaitOptions& wait)
{
    auto* ssl = m_state->ssl.get();
    std::size_t sent = 0;
    while (sent < data.size()) {
        if (auto error = CheckDeadline(wait)) {
            return {sent, error};
        }

        /*
         * With partial-write mode each success credits at most one application record,
         * at the end of the BIO flight (any control records precede it).
         * A truncated record cannot be authenticated by the peer. Credit only a fully sent flight.
         */
        const auto size = std::min(data.size() - sent, kPlaintextRecord);
        std::size_t accepted = 0;
        ERR_clear_error();
        const int status = Classify(ssl, SSL_write_ex(ssl, data.data() + sent, size, &accepted));
        if (status != SSL_ERROR_NONE || accepted == 0 || accepted > size || !BIO_ctrl_pending(SSL_get_wbio(ssl))) {

            /**
             * Memory BIOs cannot block on output; renegotiation and early-data writes are disabled.
             */
            (void)tcp.Close();
            return {sent, TlsIoError()};
        }
        const auto [complete, error] = Flush(ssl, tcp, wait);
        if (complete) {
            sent += accepted;
        }
        if (error) {

            /**
             * OpenSSL advanced its record sequence even if the reactor sent nothing.
             */
            (void)tcp.Close();
            return {sent, error};
        }
    }
    return {sent, {}};
}

// clang-format off
}
// clang-format on
