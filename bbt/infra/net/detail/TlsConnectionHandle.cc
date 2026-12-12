#include <bbt/infra/net/TlsAcceptor.hpp>
#include <bbt/infra/net/TlsSource.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <utility>

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <bbt/infra/detail/CloseWait.hpp>
#include <bbt/infra/detail/DialAccess.hpp>
#include <bbt/infra/net/detail/TlsDialHook.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>

namespace bbt::infra::net {
namespace {
using bbt::coroutine::WaitOptions;
constexpr auto kPressure = std::errc::no_buffer_space;
constexpr std::size_t kPlaintext = SSL3_RT_MAX_PLAIN_LENGTH;
constexpr std::size_t kRecordHeader = SSL3_RT_HEADER_LENGTH;

/* TLS 1.2 AES-GCM uses an eight-byte explicit nonce and a sixteen-byte tag. */
constexpr std::size_t kTls12Overhead = kRecordHeader + 8 + 16;

/* TLS 1.3 AEAD records carry one inner content-type byte and a sixteen-byte tag. */
constexpr std::size_t kTls13Overhead = kRecordHeader + 1 + 16;

/* KeyUpdate is a handshake header plus one request byte; this SSL context adds no padding. */
constexpr std::size_t kKeyUpdateRecordSize = kTls13Overhead + SSL3_HM_HEADER_LENGTH + 1;

std::error_code TlsError()
{
    return std::make_error_code(std::errc::protocol_error);
}

bool IsPeerHandshakeClose(std::error_code error)
{
    return error == NetErrc::Eof || error == std::errc::connection_reset || error == std::errc::broken_pipe
           || error == std::errc::connection_aborted;
}

std::error_code ServerTlsError(std::errc fallback)
{
    return std::make_error_code(
        ERR_GET_REASON(ERR_peek_last_error()) == ERR_R_MALLOC_FAILURE ? std::errc::not_enough_memory : fallback);
}

std::error_code CheckWait(const WaitOptions& options)
{
    try {
        auto waiter = CreateWaiter();
        return WaitStatusError(waiter->WaitWithCallback(options, [&] {
            (void)waiter->Notify();
            return true;
        }));
    } catch (const std::bad_alloc&) {
        return std::make_error_code(std::errc::not_enough_memory);
    }
}

WaitOptions HandshakeOptions(const WaitOptions& caller, std::chrono::milliseconds budget)
{
    auto deadline = caller.deadline;
    const auto budget_deadline = std::chrono::steady_clock::now() + budget;
    if (budget_deadline < deadline)
        deadline = budget_deadline;
    return {deadline};
}

struct CipherRecord {
    std::array<char, SSL3_RT_MAX_ENCRYPTED_LENGTH + kRecordHeader> bytes;
    std::size_t size{0};
    std::size_t expected{0};
    std::size_t plaintext{0};
    std::size_t delivered{0};

    bool Complete() const noexcept { return expected != 0 && size == expected && delivered == size; }

    void Clear() noexcept { size = expected = plaintext = delivered = 0; }

    std::string_view Bytes() const noexcept { return {bytes.data(), size}; }
};

int StageRecord(BIO* bio, const char* data, int length)
{
    BIO_clear_retry_flags(bio);
    auto& record = *static_cast<CipherRecord*>(BIO_get_data(bio));
    if (record.expected != 0 && record.size == record.expected) {
        BIO_set_retry_write(bio);
        return -1;
    }
    std::size_t copied = 0;
    const auto available = static_cast<std::size_t>(length);
    if (record.size < kRecordHeader) {
        copied = std::min(available, kRecordHeader - record.size);
        std::memcpy(record.bytes.data() + record.size, data, copied);
        record.size += copied;
        if (record.size != kRecordHeader)
            return static_cast<int>(copied);
        const auto high = static_cast<unsigned char>(record.bytes[3]);
        const auto low = static_cast<unsigned char>(record.bytes[4]);
        record.expected = kRecordHeader + (high << 8) + low;
        if (record.expected > record.bytes.size())
            return -1;
    }
    const auto payload = std::min(available - copied, record.expected - record.size);
    std::memcpy(record.bytes.data() + record.size, data + copied, payload);
    record.size += payload;
    return static_cast<int>(copied + payload);
}

const BIO_METHOD* RecordBioMethod()
{
    static const auto method = [] {
        std::unique_ptr<BIO_METHOD, decltype(&BIO_meth_free)> result(
            BIO_meth_new(BIO_get_new_index() | BIO_TYPE_SOURCE_SINK, "bbt TLS record"), BIO_meth_free);
        if (!result || !BIO_meth_set_write(result.get(), StageRecord)
            || !BIO_meth_set_ctrl(
                result.get(), [](BIO*, int command, long, void*) -> long { return command == BIO_CTRL_FLUSH; }))
            result.reset();
        return result;
    }();
    return method.get();
}

bool ValidText(const std::string& value)
{
    return value.find('\0') == std::string::npos;
}

// clang-format off
}
// clang-format on

class TlsContext {
public:
    TlsContext() :
        ctx(SSL_CTX_new(TLS_method()), SSL_CTX_free)
    {

        /**
         * One non-renegotiating application write emits one record, with fixed GCM overhead.
         */
        if (!ctx || !SSL_CTX_set_min_proto_version(ctx.get(), TLS1_2_VERSION)
            || !SSL_CTX_set_max_proto_version(ctx.get(), TLS1_2_VERSION)
            || !SSL_CTX_set_cipher_list(
                ctx.get(),
                "ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256:"
                "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384")) {
            error = TlsError();
            return;
        }
        SSL_CTX_set_options(ctx.get(), SSL_OP_NO_RENEGOTIATION | SSL_OP_NO_COMPRESSION | SSL_OP_NO_TICKET);
    }

    explicit TlsContext(TlsClientOptions options) :
        TlsContext()
    {
        handshake_timeout = options.handshake_timeout;
        if (error)
            return;
        if (options.server_name.empty() || !ValidText(options.server_name) || !ValidText(options.ca_file)
            || handshake_timeout <= std::chrono::milliseconds::zero()) {
            RejectClientConfiguration(std::make_error_code(std::errc::invalid_argument));
            return;
        }
        name = std::move(options.server_name);
        SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER, nullptr);
        if (options.allow_tls13 && options.certificate_chain_file.empty() && options.private_key_file.empty()) {
            if (!SSL_CTX_set_max_proto_version(ctx.get(), TLS1_3_VERSION)
                || !SSL_CTX_set_ciphersuites(
                    ctx.get(), "TLS_AES_128_GCM_SHA256:TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256")) {
                error = TlsError();
                return;
            }

            /**
             * A TLS 1.3 server cannot confirm client authentication before application data.
             */
            SSL_CTX_set_client_cert_cb(
                ctx.get(), [](SSL* ssl, X509**, EVP_PKEY**) { return SSL_version(ssl) == TLS1_3_VERSION ? -1 : 0; });
        }
        if (!(options.ca_file.empty() ? SSL_CTX_set_default_verify_paths(ctx.get())
                                      : SSL_CTX_load_verify_locations(ctx.get(), options.ca_file.c_str(), nullptr))) {
            RejectClientConfiguration(TlsError());
            return;
        }
        if (!options.certificate_chain_file.empty() || !options.private_key_file.empty()) {
            if (const auto identity = LoadIdentity(options.certificate_chain_file, options.private_key_file))
                RejectClientConfiguration(identity);
        }
    }

    explicit TlsContext(const TlsServerOptions& options) :
        TlsContext()
    {
        handshake_timeout = options.handshake_timeout;
        if (error) {
            error = ServerTlsError(std::errc::invalid_argument);
            return;
        }
        if (!ValidText(options.client_ca_file) || handshake_timeout <= std::chrono::milliseconds::zero()) {
            error = std::make_error_code(std::errc::invalid_argument);
            return;
        }
        ERR_clear_error();
        error = LoadIdentity(options.certificate_chain_file, options.private_key_file);
        if (error == std::errc::protocol_error)
            error = ServerTlsError(std::errc::invalid_argument);
        if (error || options.client_ca_file.empty())
            return;
        ERR_clear_error();
        if (!SSL_CTX_load_verify_locations(ctx.get(), options.client_ca_file.c_str(), nullptr)) {
            error = ServerTlsError(std::errc::invalid_argument);
            return;
        }
        SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
    }

    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> ctx;
    std::string name;
    std::chrono::milliseconds handshake_timeout{std::chrono::seconds{5}};
    std::error_code error;
    bool client_configuration_rejected{false};

private:
    void RejectClientConfiguration(std::error_code role_error) noexcept
    {
        client_configuration_rejected = true;
        error = role_error;
    }

    std::error_code LoadIdentity(const std::string& chain_file, const std::string& key_file)
    {
        if (chain_file.empty() || key_file.empty() || !ValidText(chain_file) || !ValidText(key_file))
            return std::make_error_code(std::errc::invalid_argument);
        SSL_CTX_set_default_passwd_cb(ctx.get(), [](char*, int, int, void*) { return 0; });
        if (!SSL_CTX_use_certificate_chain_file(ctx.get(), chain_file.c_str())
            || !SSL_CTX_use_PrivateKey_file(ctx.get(), key_file.c_str(), SSL_FILETYPE_PEM)
            || !SSL_CTX_check_private_key(ctx.get()))
            return TlsError();
        return {};
    }
};

class TlsConnectionHandle final : public IConnection {
public:
    static ConnectionResult Wrap(
        ConnectionResult result,
        const TlsContext& context,
        const WaitOptions& options,
        std::shared_ptr<Connection> transport = {})
    {
        auto& [error, connection] = result;
        if (error)
            return result;
        if (!transport) {
            if (auto tcp = std::dynamic_pointer_cast<TcpConnectionHandle>(connection))
                transport = tcp->Raw();
        }
        try {
            if (context.error) {
                error = context.error;
            } else if (!connection || !transport) {
                error = std::make_error_code(std::errc::operation_not_supported);
            } else {
                auto tls = std::make_shared<TlsConnectionHandle>(connection, std::move(transport));
                error = tls->m_connection->BindTlsTransport();
                if (!error) {
                    error = tls->Handshake(context, options);
                    if (context.name.empty() && IsPeerHandshakeClose(error))
                        error = TlsError();
                }
                if (!error) {
                    connection = std::move(tls);
                    return result;
                }
            }
        } catch (const std::bad_alloc&) {
            error = std::make_error_code(std::errc::not_enough_memory);
        }
        if (connection)
            connection->Close({}, error);
        connection.reset();
        return result;
    }

    TlsConnectionHandle(std::shared_ptr<IConnection> tcp, std::shared_ptr<Connection> state) :
        m_tcp(std::move(tcp)),
        m_connection(std::move(state))
    {
    }

    std::error_code CoRead(Buffer& out, const WaitOptions& options) override
    {
        if (const auto gate = RequireCoroutineContext())
            return gate;
        if (const auto error = Acquire(m_reading, options))
            return error;
        Activity reader(*this, m_reading);
        for (;;) {
            std::unique_lock<std::mutex> lock(m_mutex);
            const auto error = ReadAvailable(out);
            if (error != NetErrc::Busy && error != NetErrc::WouldBlock)
                return error;
            const auto writer = m_writing;
            lock.unlock();
            if (writer) {
                if (const auto wait = WaitActivity(m_writing, options))
                    return wait;
            } else if (error == NetErrc::Busy) {
                if (const auto wait = m_connection->WaitTlsAdmission(0, options))
                    return wait;
            } else {
                Buffer input;
                const auto lower = m_tcp->CoRead(input, options);
                lock.lock();
                if (m_terminal)
                    return m_terminal;
                if (lower)
                    return FinishRead(lower);
                if (const auto feed = Feed(input))
                    return Retire(feed);
            }
        }
    }

    std::error_code TryRead(Buffer& out) override
    {
        std::unique_lock<std::mutex> lock(m_mutex, std::try_to_lock);
        if (!lock || m_reading)
            return NetErrc::Busy;
        return ReadAvailable(out);
    }

    std::tuple<std::size_t, std::error_code> CoWrite(std::string data, const WaitOptions& options) override
    {
        if (const auto gate = RequireCoroutineContext())
            return {0, gate};
        if (data.empty())
            return {0, std::error_code{}};
        if (const auto error = Acquire(m_writing, options))
            return {0, error};
        Activity writer(*this, m_writing);
        std::size_t written = 0;
        const auto max_fragment = MaxFragment();
        if (max_fragment == 0)
            return {0, std::make_error_code(kPressure)};
        while (written != data.size()) {
            const auto count = std::min(data.size() - written, max_fragment);
            std::unique_lock<std::mutex> lock(m_mutex);
            if (m_terminal)
                return {written, m_terminal};
            const bool key_update = HasPendingKeyUpdate();
            const auto wire_size = key_update ? kKeyUpdateRecordSize : count + m_app_overhead;

            /**
             * The writer slot excludes further SSL input while admission is suspended.
             */
            lock.unlock();
            auto error = m_connection->WaitTlsAdmission(wire_size, options);
            if (!error)
                error = CheckWait(options);
            lock.lock();
            if (m_terminal)
                return {written, m_terminal};
            if (error)
                return {written, error};
            if (const auto encrypt =
                    key_update ? EncryptKeyUpdate() : Encrypt(std::string_view(data).substr(written, count)))
                return {written, Retire(encrypt)};
            const auto record = m_record.Bytes();
            const auto contribution = m_record.plaintext;
            lock.unlock();
            auto [delivered, lower] = SendRecord(record, options);
            lock.lock();
            if (delivered == record.size())
                written += contribution;
            if (lower)
                return {written, Retire(lower)};
            if (m_terminal)
                return {written, m_terminal};
            m_record.delivered = delivered;
            if (!m_record.Complete())
                return {written, Retire(std::make_error_code(std::errc::io_error))};
            m_record.Clear();
        }
        return {written, std::error_code{}};
    }

    std::error_code AsyncWrite(std::string data) override
    {
        if (data.empty())
            return {};
        if (data.size() > MaxFragment())
            return std::make_error_code(kPressure);
        std::unique_lock<std::mutex> lock(m_mutex, std::try_to_lock);
        if (!lock || m_writing)
            return std::make_error_code(kPressure);
        if (m_terminal)
            return m_terminal;
        const bool key_update = HasPendingKeyUpdate();
        const auto wire_size = key_update ? kKeyUpdateRecordSize : data.size() + m_app_overhead;
        if (const auto error = m_connection->TlsAdmission(wire_size))
            return error;
        if (const auto error = key_update ? EncryptKeyUpdate() : Encrypt(data))
            return Retire(error);
        std::uint64_t id = 0;
        if (const auto error = m_connection->SubmitWrite(m_record.Bytes(), id, nullptr, true))
            return Retire(error);

        /**
         * Admission transfers the only record to the TCP ledger. TLS cannot advance until owner settles it.
         */
        m_record.Clear();
        return key_update ? std::make_error_code(kPressure) : std::error_code{};
    }

    std::error_code Close(const ConnectionCloseOptions& options, std::error_code reason) override
    {
        if (const auto error = CheckConnectionClose(options, reason))
            return error;
        if (options.GetIntent() == ConnectionCloseOptions::Intent::Observe)
            return m_tcp->Close(options);
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            Retire(reason ? reason : make_error_code(NetErrc::Closed), reason);
        }
        if (options.GetIntent() == ConnectionCloseOptions::Intent::RequestAndWait)
            return m_tcp->Close(ConnectionCloseOptions::ObserveClosed(options.LogicalWait()));
        return options.RequestOptions().wait_release ? m_tcp->Close(options, reason) : std::error_code{};
    }

    ConnectionStatus Status() const override
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        auto status = m_tcp->Status();
        status.readable_bytes = m_plaintext_size;
        status.read_eof = m_terminal == NetErrc::Eof;
        status.read_error = status.read_eof ? std::error_code{} : m_terminal;
        if (m_terminal && status.write == AcceptanceState::Open)
            status.write = AcceptanceState::Settling;
        return status;
    }

private:
    struct Activity {
        Activity(TlsConnectionHandle& connection, bool& flag) :
            connection(connection),
            flag(flag)
        {
        }

        ~Activity()
        {
            {
                std::lock_guard<std::mutex> lock(connection.m_mutex);
                flag = false;
            }
            connection.m_waiters.Notify(WaitLane::Release);
        }

        TlsConnectionHandle& connection;
        bool& flag;
    };

    std::error_code WaitActivity(const bool& flag, const WaitOptions& options)
    {
        const auto wait = WaitChange(
            m_waiters,
            WaitLane::Release,
            options,
            [&] {
                std::lock_guard<std::mutex> lock(m_mutex);
                return !flag || m_terminal;
            },
            {});
        return wait.problem == WaitProblem::None ? WaitStatusError(wait.status) : std::make_error_code(kPressure);
    }

    std::error_code Acquire(bool& flag, const WaitOptions& options)
    {
        for (;;) {
            {
                std::lock_guard<std::mutex> lock(m_mutex);
                if (!flag) {
                    flag = true;
                    return {};
                }
                if (m_terminal)
                    return m_terminal;
            }
            if (const auto error = WaitActivity(flag, options))
                return error;
        }
    }

    std::size_t MaxFragment() const
    {
        const auto capacity = m_connection->MaxOutboundBytes();
        return capacity > m_app_overhead ? std::min(kPlaintext, capacity - m_app_overhead) : 0;
    }

    std::error_code Retire(std::error_code error) { return Retire(error, error); }

    std::error_code Retire(std::error_code error, std::error_code close_reason)
    {
        if (!m_terminal) {
            m_terminal = error;
            m_record.Clear();
            m_tcp->Close({}, close_reason);
            m_waiters.Notify(WaitLane::Release);
        }
        return error;
    }

    bool HasPendingKeyUpdate() const noexcept
    {
        return SSL_version(m_ssl.get()) == TLS1_3_VERSION
               && SSL_get_key_update_type(m_ssl.get()) != SSL_KEY_UPDATE_NONE;
    }

    std::error_code EncryptKeyUpdate()
    {

        /**
         * A peer-requested update is driven by the write path. A zero-length SSL_write_ex
         * flushes the control record without passing any application data to OpenSSL.
         */
        ERR_clear_error();
        std::size_t plaintext = 0;
        if (SSL_write_ex(m_ssl.get(), "", 0, &plaintext) != 1 || plaintext != 0 || m_record.size != kKeyUpdateRecordSize
            || m_record.size != m_record.expected) {
            return TlsError();
        }
        return {};
    }

    std::error_code Encrypt(std::string_view plaintext)
    {
        ERR_clear_error();
        const int count = SSL_write(m_ssl.get(), plaintext.data(), static_cast<int>(plaintext.size()));
        if (count != static_cast<int>(plaintext.size()) || m_record.size != plaintext.size() + m_app_overhead
            || m_record.size != m_record.expected)
            return TlsError();
        m_record.plaintext = plaintext.size();
        return {};
    }

    std::tuple<std::size_t, std::error_code> SendRecord(std::string_view record, const WaitOptions& options)
    {
        if (const auto error = CheckWait(options))
            return {0, error};
        try {
            return m_connection->Write(record, options, true);
        } catch (const std::bad_alloc&) {
            return {0, std::make_error_code(std::errc::not_enough_memory)};
        }
    }

    std::error_code Feed(const Buffer& input)
    {
        try {
            for (const auto& segment : input.Segments()) {
                const auto size = segment.size;
                if (size > static_cast<std::size_t>(std::numeric_limits<int>::max())
                    || BIO_write(SSL_get_rbio(m_ssl.get()), segment.data, static_cast<int>(size))
                           != static_cast<int>(size))
                    return std::make_error_code(std::errc::not_enough_memory);
            }
        } catch (const std::bad_alloc&) {
            return std::make_error_code(std::errc::not_enough_memory);
        }
        return {};
    }

    std::error_code FinishRead(std::error_code error)
    {
        if (error == std::errc::timed_out || error == std::errc::operation_canceled || error == kPressure
            || error == std::errc::not_enough_memory || error == NetErrc::Busy || error == NetErrc::WouldBlock)
            return error;
        return Retire(error == NetErrc::Eof ? TlsError() : error);
    }

    std::error_code FillPlaintext()
    {
        if (m_plaintext_size != 0)
            return {};
        if (m_terminal)
            return m_terminal;
        if (m_writing)
            return NetErrc::Busy;
        if (const auto error = m_connection->TlsAdmission(0))
            return error == kPressure ? make_error_code(NetErrc::Busy) : Retire(error);
        for (;;) {
            ERR_clear_error();
            const int count = SSL_read(m_ssl.get(), m_plaintext.data(), static_cast<int>(m_plaintext.size()));
            if (count > 0) {
                m_plaintext_size = static_cast<std::size_t>(count);
                return {};
            }
            const auto ssl_error = SSL_get_error(m_ssl.get(), count);
            if (ssl_error == SSL_ERROR_ZERO_RETURN)
                return Retire(NetErrc::Eof);
            if (ssl_error != SSL_ERROR_WANT_READ || m_record.size != 0)
                return Retire(TlsError());
            Buffer input;
            const auto error = m_tcp->TryRead(input);

            /**
             * The managed path waits on the receive ring for either raw read contention or data.
             */
            if (error == NetErrc::Busy || error == NetErrc::WouldBlock)
                return NetErrc::WouldBlock;
            if (error)
                return FinishRead(error);
            if (const auto feed = Feed(input))
                return Retire(feed);
        }
    }

    std::error_code ReadAvailable(Buffer& out)
    {
        if (const auto error = FillPlaintext())
            return error;
        Buffer plaintext;
        try {
            if (!plaintext.WriteBytes({m_plaintext.data(), m_plaintext_size}))
                return plaintext.Error();
        } catch (const std::bad_alloc&) {
            return std::make_error_code(std::errc::not_enough_memory);
        }
        out = std::move(plaintext);
        m_plaintext_size = 0;
        return {};
    }

    std::error_code Handshake(const TlsContext& context, const WaitOptions& options)
    {
        m_ssl.reset(SSL_new(context.ctx.get()));
        const auto* method = RecordBioMethod();
        if (!m_ssl || !method)
            return std::make_error_code(std::errc::not_enough_memory);
        std::unique_ptr<BIO, decltype(&BIO_free)> input(BIO_new(BIO_s_mem()), BIO_free);
        std::unique_ptr<BIO, decltype(&BIO_free)> output(BIO_new(method), BIO_free);
        if (!input || !output)
            return std::make_error_code(std::errc::not_enough_memory);
        BIO_set_data(output.get(), &m_record);
        BIO_set_init(output.get(), 1);
        SSL_set_bio(m_ssl.get(), input.release(), output.release());
        if (context.name.empty()) {
            SSL_set_accept_state(m_ssl.get());
        } else {
            SSL_set_connect_state(m_ssl.get());
            auto* verify = SSL_get0_param(m_ssl.get());
            X509_VERIFY_PARAM_set_hostflags(
                verify, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS | X509_CHECK_FLAG_NEVER_CHECK_SUBJECT);
            if (!X509_VERIFY_PARAM_set1_ip_asc(verify, context.name.c_str())
                && (!SSL_set1_host(m_ssl.get(), context.name.c_str())
                    || !SSL_set_tlsext_host_name(m_ssl.get(), context.name.c_str())))
                return TlsError();
        }
        for (;;) {
            if (const auto error = CheckWait(options))
                return error;
            ERR_clear_error();
            const auto result = SSL_do_handshake(m_ssl.get());
            const auto ssl_error = SSL_get_error(m_ssl.get(), result);
            if (result != 1 && ssl_error != SSL_ERROR_WANT_READ && ssl_error != SSL_ERROR_WANT_WRITE) {
                if (ssl_error == SSL_ERROR_ZERO_RETURN)
                    return NetErrc::Eof;
                return context.name.empty() ? ServerTlsError(std::errc::protocol_error) : TlsError();
            }
            if (m_record.size != 0) {
                if (m_record.size != m_record.expected)
                    return TlsError();
                if (const auto error = m_connection->WaitTlsAdmission(m_record.size, options))
                    return error;
                auto [delivered, error] = SendRecord(m_record.Bytes(), options);
                if (error)
                    return error;
                m_record.delivered = delivered;
                if (!m_record.Complete())
                    return std::make_error_code(std::errc::io_error);
                m_record.Clear();
            }
            if (result == 1) {
                m_app_overhead = SSL_version(m_ssl.get()) == TLS1_3_VERSION ? kTls13Overhead : kTls12Overhead;
                return {};
            }
            if (ssl_error == SSL_ERROR_WANT_READ) {
                Buffer ciphertext;
                if (const auto error = m_tcp->CoRead(ciphertext, options))
                    return error == NetErrc::Eof ? TlsError() : error;
                if (const auto error = Feed(ciphertext))
                    return error;
            }
        }
    }

    std::shared_ptr<IConnection> m_tcp;
    std::shared_ptr<Connection> m_connection;
    mutable std::mutex m_mutex;
    WaitSet m_waiters;
    bool m_reading{false};
    bool m_writing{false};
    std::error_code m_terminal;
    std::size_t m_app_overhead{kTls12Overhead};
    CipherRecord m_record;
    std::unique_ptr<SSL, decltype(&SSL_free)> m_ssl{nullptr, SSL_free};
    std::array<char, kPlaintext> m_plaintext;
    std::size_t m_plaintext_size{0};
};

TlsSource::TlsSource(std::shared_ptr<ISource> source, TlsClientOptions options) :
    m_source(std::move(source)),
    m_context(std::make_shared<TlsContext>(std::move(options)))
{
    if (!m_source)
        throw std::invalid_argument("TlsSource requires a TCP source");
}

std::error_code DialAccess::PreflightTlsConfiguration(const TlsSource& source) noexcept
{
    return TlsDialHook::PreflightConfig(source);
}

std::error_code TlsDialHook::PreflightConfig(const TlsSource& source) noexcept
{
    const auto& context = *source.m_context;
    return context.client_configuration_rejected ? std::make_error_code(std::errc::invalid_argument) : context.error;
}

ConnectionResult TlsDialHook::ConnectWithTransportHook(
    TlsSource& source,
    const Address& address,
    const WaitOptions& options,
    const std::function<void(const std::shared_ptr<IConnection>&)>& on_transport)
{
    if (const auto gate = RequireCoroutineContext())
        return {gate, {}};
    if (const auto error = PreflightConfig(source))
        return {error, {}};

    auto result = source.m_source->Connect(address, options);
    const auto& [error, connection] = result;
    if (!error && connection && on_transport) {
        try {
            on_transport(connection);
        } catch (...) {
            (void)connection->Close();
            throw;
        }
    }
    const auto& context = *source.m_context;
    return TlsConnectionHandle::Wrap(std::move(result), context, HandshakeOptions(options, context.handshake_timeout));
}

bool TlsSource::SupportsTransportHandoff() const noexcept
{
    const auto* physical = dynamic_cast<const IPhysicalDialSource*>(m_source.get());
    return physical && physical->SupportsTransportHandoff();
}

ConnectionResult TlsSource::Connect(const Address& address, const WaitOptions& options)
{
    if (const auto gate = RequireCoroutineContext())
        return {gate, {}};
    return TlsConnectionHandle::Wrap(
        m_source->Connect(address, options), *m_context, HandshakeOptions(options, m_context->handshake_timeout));
}

PhysicalDialResult TlsSource::ConnectPhysical(
    const Address& address,
    const WaitOptions& options,
    PhysicalDialReservation reservation)
{
    return ConnectPhysical(address, options, std::move(reservation), {});
}

PhysicalDialResult TlsSource::ConnectPhysical(
    const Address& address,
    const WaitOptions& options,
    PhysicalDialReservation reservation,
    const std::function<void(const std::shared_ptr<IConnection>&)>& on_transport)
{
    PhysicalDialResult result;
    if (const auto gate = RequireCoroutineContext()) {
        result.error = gate;
        return result;
    }
    auto* physical = dynamic_cast<IPhysicalDialSource*>(m_source.get());
    if (!physical || !physical->SupportsTransportHandoff()) {
        result.error = std::make_error_code(std::errc::operation_not_supported);
        return result;
    }
    auto tcp = physical->ConnectPhysical(address, options, std::move(reservation));
    if (tcp.error)
        return {tcp.error, {}, {}, {}};
    auto transport = tcp.transport;
    if (!transport) {
        if (tcp.connection)
            (void)tcp.connection->Close();
        return {std::make_error_code(std::errc::operation_not_supported), {}, {}, {}};
    }
    transport->AdoptDialReservation(std::move(tcp.reservation));
    if (on_transport)
        on_transport(tcp.connection);
    auto wrapped = TlsConnectionHandle::Wrap(
        {std::error_code{}, tcp.connection},
        *m_context,
        HandshakeOptions(options, m_context->handshake_timeout),
        transport);
    if (std::get<0>(wrapped))
        return {std::get<0>(wrapped), {}, {}, {}};
    result.connection = std::move(std::get<1>(wrapped));
    result.transport = transport;
    result.reservation = transport->TakeDialReservation();
    return result;
}

TlsAcceptor::TlsAcceptor(std::shared_ptr<IAcceptor> acceptor, TlsServerOptions options) :
    m_acceptor(std::move(acceptor)),
    m_context(std::make_shared<TlsContext>(options))
{
    if (!m_acceptor)
        throw std::invalid_argument("TlsAcceptor requires a TCP acceptor");
}

ConnectionResult TlsAcceptor::Accept(const WaitOptions& options)
{
    if (const auto gate = RequireCoroutineContext())
        return {gate, {}};
    try {
        for (;;) {
            const auto poll = std::chrono::steady_clock::now() + std::chrono::milliseconds{50};
            auto result = m_acceptor->Accept({std::min(options.deadline, poll)});
            const auto& [error, connection] = result;
            if (!connection && error == std::errc::timed_out && poll < options.deadline
                && std::chrono::steady_clock::now() >= poll)
                continue;
            return TlsConnectionHandle::Wrap(
                std::move(result), *m_context, HandshakeOptions(options, m_context->handshake_timeout));
        }
    } catch (const std::bad_alloc&) {
        return {std::make_error_code(std::errc::not_enough_memory), {}};
    }
}

// clang-format off
}
// clang-format on
