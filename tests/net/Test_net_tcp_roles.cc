#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>

#include "ProcessRuntimeTestMain.hpp"

using namespace std::chrono_literals;
namespace net = bbt::infra::net;
namespace co = bbt::coroutine;

static_assert(std::is_same_v<decltype(net::ConnectionResult::connection), std::shared_ptr<net::ICoConnection>>);

namespace {
void Check(bool ok, const char* expression, int line)
{
    if (!ok)
        throw std::runtime_error(std::to_string(line) + ": " + expression);
}

#define CHECK(expression) Check(static_cast<bool>(expression), #expression, __LINE__)

co::WaitOptions Until(std::chrono::milliseconds duration)
{
    return {std::chrono::steady_clock::now() + duration};
}

template <class Ready> void Await(Ready ready)
{
    const auto deadline = Until(5s).deadline;
    while (!ready()) {
        CHECK(std::chrono::steady_clock::now() < deadline);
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
    CHECK(submitted);
    return future;
}

template <class T> T Take(std::future<T> future)
{
    if (future.wait_for(7s) != std::future_status::ready)
        std::terminate();
    return future.get();
}

net::EngineConfig LoopbackConfig()
{
    std::error_code error;
    auto address = net::Address::Ip("127.0.0.1", 0, error);
    CHECK(!error);
    net::EngineConfig config;
    config.listen_addresses = {address};
    config.options.num_event_loop = 1;
    config.runtime_progress = net::RuntimeProgress::Independent;
    return config;
}

struct Host {
    std::shared_ptr<net::Engine> engine = net::Engine::Create(nullptr);
    net::TcpClient client{engine};
    net::TcpServer server{engine};
    std::error_code run_error;
    std::thread loop;

    void Start()
    {
        CHECK(!client.IsRunning());
        CHECK(!client.IsStopped());
        CHECK(!server.IsRunning());
        CHECK(!server.IsDeliveryConfigured());
        CHECK(server.EnableAcceptHandoff(0) == std::errc::invalid_argument);
        CHECK(!server.IsDeliveryConfigured());
        CHECK(!server.EnableAcceptHandoff(1));
        CHECK(server.IsDeliveryConfigured());
        loop = std::thread([this, config = LoopbackConfig()] { run_error = engine->Run(config); });
        Take(StartCo([this] { CHECK(engine->CoWaitRunning(Until(3s))); }));
        CHECK(client.IsRunning());
        CHECK(server.IsRunning());
        CHECK(server.IsDeliveryConfigured());
        CHECK(server.EnableAcceptHandoff(1) == std::errc::device_or_resource_busy);
    }

    net::Address Address() const
    {
        std::vector<net::Address> addresses;
        CHECK(!server.LocalAddresses(addresses));
        CHECK(addresses.size() == 1);
        return addresses.front();
    }

    void Join()
    {
        if (loop.joinable()) {
            (void)engine->Close();
            loop.join();
        }
    }

    ~Host() { Join(); }
};

void ExpectFailure(const net::ConnectionResult& result, std::errc error, bool has_receipt = false)
{
    CHECK(result.error == error);
    CHECK(!result.connection);
    CHECK(result.reclaim.Valid() == has_receipt);
    if (!has_receipt)
        CHECK(result.reclaim.Released());
}

void ExpectDelivered(const net::ConnectionResult& result)
{
    CHECK(!result.error);
    CHECK(result.connection && result.connection->Valid());
    CHECK(result.reclaim.Valid());
    CHECK(!result.reclaim.Released() && !result.connection->IsReleased());
}

void Exchange(net::ICoConnection& sender, net::ICoConnection& receiver, const std::string& bytes)
{
    const auto deadline = Until(3s);
    const auto [sent, write_error] = sender.Write(bytes, deadline);
    CHECK(!write_error && sent == bytes.size());
    std::string received;
    while (received.size() < bytes.size()) {
        const auto [part, read_error] = receiver.Read(deadline);
        CHECK(!read_error && !part.Empty());
        part.AppendTo(received);
    }
    CHECK(received == bytes);
}

void CheckRoundtrip(bool close_acceptor)
{
    Host host;
    net::ISource& source = host.client;
    net::IAcceptor& acceptor = host.server;
    CHECK(source.GetDomain().SameDomain(acceptor.GetDomain()));
    CHECK(!source.GetDomain().SameDomain({}));
    net::RoleDomain expired;
    {
        net::TcpClient other(net::Engine::Create(nullptr));
        expired = other.GetDomain();
        CHECK(!source.GetDomain().SameDomain(expired));
    }
    CHECK(!expired.SameDomain(expired));
    auto registered = std::make_shared<std::promise<void>>();
    auto armed = std::make_shared<std::atomic<bool>>(false);
    net::EngineTestAccess::ArmHook(*host.engine, net::HookPoint::AfterAcceptRegistered, [registered, armed] {
        if (armed->exchange(false))
            registered->set_value();
    });
    host.Start();
    const auto address = host.Address();
    ExpectFailure(source.Connect(address), std::errc::operation_not_permitted);
    ExpectFailure(acceptor.Accept(), std::errc::operation_not_permitted);
    const auto dialed = Take(StartCo([&] { return source.Connect(address, Until(3s)); }));
    ExpectDelivered(dialed);
    const auto accepted = Take(StartCo([&] { return acceptor.Accept(Until(3s)); }));
    ExpectDelivered(accepted);
    Take(StartCo([&] {
        Exchange(*dialed.connection, *accepted.connection, "first-");
        Exchange(*dialed.connection, *accepted.connection, "second");
    }));

    CHECK(acceptor.Close(bbt::infra::CloseOptions::Graceful(Until(1s).deadline)) == std::errc::invalid_argument);
    armed->store(true);
    auto waiting = StartCo([&] { return acceptor.Accept(Until(5s)); });
    Take(registered->get_future());
    if (close_acceptor) {
        CHECK(!acceptor.Close());
        CHECK(!acceptor.Close());
    } else {
        acceptor.StopAccepting();
        acceptor.StopAccepting();
    }
    ExpectFailure(Take(std::move(waiting)), std::errc::operation_canceled);
    Await([&] { return acceptor.AcceptingStopped(); });
    CHECK(acceptor.IsRunning());
    CHECK(acceptor.IsDeliveryConfigured());
    CHECK(!source.IsStopped());
    CHECK(!dialed.reclaim.Released() && !accepted.reclaim.Released());
    Take(StartCo([&] {
        ExpectFailure(acceptor.Accept(Until(1s)), std::errc::operation_canceled);
        Exchange(*accepted.connection, *dialed.connection, "reply after stop");
        bbt::infra::CloseOptions close;
        close.wait_release = true;
        close.deadline = Until(3s).deadline;
        CHECK(!dialed.connection->Close(close));
        CHECK(dialed.connection->IsReleased() && dialed.reclaim.Released());
        CHECK(!accepted.connection->Close(close));
        CHECK(accepted.connection->IsReleased() && accepted.reclaim.Released());
    }));
    host.Join();
    CHECK(!host.run_error && source.IsStopped());
}

void CheckWaitFailures()
{
    Host host;
    using Coroutine = co::detail::Coroutine;
    auto registered = std::make_shared<std::promise<Coroutine*>>();
    net::EngineTestAccess::ArmHook(
        *host.engine,
        net::HookPoint::AfterAcceptRegistered,
        [registered] { registered->set_value(g_bbt_tls_coroutine_co); },
        true);
    auto submitted = std::make_shared<std::promise<Coroutine*>>();
    net::EngineTestAccess::ArmHook(
        *host.engine,
        net::HookPoint::AfterDialSubmitBeforeAttach,
        [submitted] { submitted->set_value(g_bbt_tls_coroutine_co); },
        true);
    net::EngineTestAccess::SetConnectDeliveryDelay(*host.engine, 2s);
    host.Start();
    const auto address = host.Address();
    auto waiting = StartCo([&] { return host.server.Accept(Until(5s)); });
    Take(registered->get_future())->RequestCancel();
    ExpectFailure(Take(std::move(waiting)), std::errc::operation_canceled);
    ExpectFailure(Take(StartCo([&] { return host.server.Accept(Until(30ms)); })), std::errc::timed_out);

    auto canceled_dial =
        StartCo([client = host.client, address]() mutable { return client.Connect(address, Until(5s)); });
    auto* caller = Take(submitted->get_future());
    auto peer = Take(StartCo([&] { return host.server.Accept(Until(1s)); }));
    ExpectDelivered(peer);
    caller->RequestCancel();
    const auto canceled = Take(std::move(canceled_dial));
    ExpectFailure(canceled, std::errc::operation_canceled, true);
    CHECK(!peer.connection->Close());
    Await([&] { return canceled.reclaim.Released() && peer.reclaim.Released(); });

    auto dial = StartCo([client = host.client, address]() mutable { return client.Connect(address, Until(300ms)); });
    peer = Take(StartCo([&] { return host.server.Accept(Until(1s)); }));
    ExpectDelivered(peer);
    const auto timed_out = Take(std::move(dial));
    ExpectFailure(timed_out, std::errc::timed_out, true);
    CHECK(!timed_out.reclaim.Released());
    CHECK(!peer.connection->Close());
    Await([&] { return timed_out.reclaim.Released() && peer.reclaim.Released(); });
    host.Join();
    CHECK(!host.run_error);
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    return bbt_net_test::RunTestProcessExit([&] {
        try {
            CHECK(argc == 2);
            g_bbt_coroutine_config->m_cfg_static_thread_num = 3;
            g_bbt_coroutine_config->m_cfg_stack_size = 65536;
            g_scheduler->Start();
            const std::string test = argv[1];
            if (test == "stop_accepting")
                CheckRoundtrip(false);
            else if (test == "close")
                CheckRoundtrip(true);
            else if (test == "wait_failures")
                CheckWaitFailures();
            else
                CHECK(false);
            return 0;
        } catch (const std::exception& error) {
            std::cerr << error.what() << '\n';
            return 1;
        }
    });
}
