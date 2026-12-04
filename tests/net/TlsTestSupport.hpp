#pragma once

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>

#include <openssl/pem.h>
#include <openssl/x509v3.h>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/net/TlsAcceptor.hpp>
#include <bbt/infra/net/TlsSource.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>

#include "ProcessRuntimeTestMain.hpp"

namespace tls_test {
using namespace std::chrono_literals;
namespace net = bbt::infra::net;
namespace co = bbt::coroutine;

inline void Check(bool ok, const char* expression, int line)
{
    if (!ok)
        throw std::runtime_error("line " + std::to_string(line) + ": " + expression);
}

#define TLS_CHECK(expression) ::tls_test::Check(static_cast<bool>(expression), #expression, __LINE__)

inline co::WaitOptions Until(std::chrono::milliseconds duration = 3s)
{
    return {std::chrono::steady_clock::now() + duration};
}

template <class Ready> void Await(Ready ready)
{
    const auto deadline = Until().deadline;
    while (!ready()) {
        TLS_CHECK(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(1ms);
    }
}

template <class F> auto StartCo(F run)
{
    using Result = std::invoke_result_t<F>;
    auto promise = std::make_shared<std::promise<Result>>();
    auto future = promise->get_future();
    bool submitted = false;
    bbtco_noexcept (&submitted)([promise, run = std::move(run)]() mutable {
        try {
            if constexpr (std::is_void_v<Result>) {
                run();
                promise->set_value();
            } else {
                promise->set_value(run());
            }
        } catch (...) {
            promise->set_exception(std::current_exception());
        }
    });
    TLS_CHECK(submitted);
    return future;
}

template <class T> T Take(std::future<T> future)
{
    if (future.wait_for(7s) != std::future_status::ready)
        std::terminate();
    return future.get();
}

struct Certificate {
    struct Directory {
        std::filesystem::path path;

        Directory()
        {
            auto pattern = (std::filesystem::temp_directory_path() / "bbt-net-tls-XXXXXX").string();
            TLS_CHECK(::mkdtemp(pattern.data()) != nullptr);
            path = pattern;
        }

        ~Directory()
        {
            std::error_code error;
            std::filesystem::remove_all(path, error);
        }
    } directory;

    std::string cert = (directory.path / "cert.pem").string();
    std::string key = (directory.path / "key.pem").string();

    explicit Certificate(const char* dns_name = "localhost")
    {
        std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> generator(
            EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr), EVP_PKEY_CTX_free);
        TLS_CHECK(generator && EVP_PKEY_keygen_init(generator.get()) == 1);
        TLS_CHECK(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(generator.get(), NID_X9_62_prime256v1) == 1);
        EVP_PKEY* generated = nullptr;
        TLS_CHECK(EVP_PKEY_keygen(generator.get(), &generated) == 1);
        std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> identity(generated, EVP_PKEY_free);
        std::unique_ptr<X509, decltype(&X509_free)> certificate(X509_new(), X509_free);
        auto* x509 = certificate.get();
        TLS_CHECK(x509 && X509_set_version(x509, 2) == 1);
        TLS_CHECK(ASN1_INTEGER_set(X509_get_serialNumber(x509), 1) == 1);
        TLS_CHECK(X509_gmtime_adj(X509_getm_notBefore(x509), -60));
        TLS_CHECK(X509_gmtime_adj(X509_getm_notAfter(x509), 3600));
        TLS_CHECK(X509_set_pubkey(x509, identity.get()) == 1);
        auto* subject = X509_get_subject_name(x509);
        TLS_CHECK(
            X509_NAME_add_entry_by_txt(
                subject, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>(dns_name), -1, -1, 0)
            == 1);
        TLS_CHECK(X509_set_issuer_name(x509, subject) == 1);
        const auto names = std::string("DNS:") + dns_name + ",IP:127.0.0.1";
        std::unique_ptr<X509_EXTENSION, decltype(&X509_EXTENSION_free)> san(
            X509V3_EXT_conf_nid(nullptr, nullptr, NID_subject_alt_name, names.c_str()), X509_EXTENSION_free);
        TLS_CHECK(san && X509_add_ext(x509, san.get(), -1) == 1);
        TLS_CHECK(X509_sign(x509, identity.get(), EVP_sha256()) > 0);
        std::unique_ptr<BIO, decltype(&BIO_free)> cert_file(BIO_new_file(cert.c_str(), "w"), BIO_free);
        std::unique_ptr<BIO, decltype(&BIO_free)> key_file(BIO_new_file(key.c_str(), "w"), BIO_free);
        TLS_CHECK(cert_file && PEM_write_bio_X509(cert_file.get(), x509) == 1);
        TLS_CHECK(
            key_file
            && PEM_write_bio_PrivateKey(key_file.get(), identity.get(), nullptr, nullptr, 0, nullptr, nullptr) == 1);
    }

    net::TlsClientOptions Client() const { return {"localhost", cert}; }

    net::TlsServerOptions Server() const { return {cert, key}; }
};

struct Host {
    std::shared_ptr<net::Engine> engine;
    std::shared_ptr<net::TcpClient> client;
    std::shared_ptr<net::TcpServer> server;
    std::error_code run_error;
    std::thread loop;

    explicit Host(bool listen = true, std::shared_ptr<net::RawHandler> handler = {})
        : engine(net::Engine::Create(std::move(handler)))
        , client(std::make_shared<net::TcpClient>(engine))
        , server(std::make_shared<net::TcpServer>(engine))
    {
        net::EngineConfig config;
        net::EngineTestAccess::ClearConnectInjection(*engine);
        if (listen) {
            std::error_code error;
            config.listen_addresses = {net::Address::Ip("127.0.0.1", 0, error)};
            TLS_CHECK(!error && !server->EnableAcceptHandoff(8));
        }
        config.options.num_event_loop = 1;
        config.runtime_progress = net::RuntimeProgress::Independent;
        loop = std::thread([this, config] { run_error = engine->Run(config); });
        try {
            Take(StartCo([this] { TLS_CHECK(engine->CoWaitRunning(Until())); }));
        } catch (...) {
            Stop();
            throw;
        }
    }

    net::Address Address() const
    {
        std::vector<net::Address> addresses;
        TLS_CHECK(!server->LocalAddresses(addresses) && addresses.size() == 1);
        return addresses.front();
    }

    void Stop()
    {
        if (loop.joinable()) {
            (void)engine->Close();
            loop.join();
        }
    }

    ~Host() { Stop(); }
};

inline void Delivered(const net::ConnectionResult& result)
{
    TLS_CHECK(!result.error && result.connection && result.connection->Valid());
    TLS_CHECK(result.reclaim.Valid() && !result.reclaim.Released() && !result.connection->IsReleased());
}

inline void Release(const net::ConnectionResult& result)
{
    auto options = bbt::infra::CloseOptions::Immediate();
    options.wait_release = true;
    options.deadline = Until().deadline;
    TLS_CHECK(!result.connection->Close(options));
    TLS_CHECK(result.connection->IsReleased() && result.reclaim.Released());
}

inline std::string ReadBytes(net::ICoConnection& receiver, std::size_t size)
{
    const auto deadline = Until();
    std::string received;
    while (received.size() < size) {
        auto [part, error] = receiver.Read(deadline);
        TLS_CHECK(!error && !part.Empty());
        part.AppendTo(received);
    }
    return received;
}

inline void WriteBytes(net::ICoConnection& sender, const std::string& bytes)
{
    const auto [count, error] = sender.Write(bytes, Until());
    TLS_CHECK(!error && count == bytes.size());
}

template <class F> int Run(F test)
{
    return bbt_net_test::RunTestProcessExit([&] {
        try {
            g_bbt_coroutine_config->m_cfg_static_thread_num = 3;
            g_bbt_coroutine_config->m_cfg_stack_size = 65536;
            g_scheduler->Start();
            test();
            return 0;
        } catch (const std::exception& error) {
            std::cerr << error.what() << '\n';
            return 1;
        }
    });
}

// clang-format off
}
// clang-format on
