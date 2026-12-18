/**
 * Co 入口快路径门禁与 native Engine 的非拥有观测回归。
 */
#define BOOST_TEST_MODULE net.co_lifecycle
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <functional>
#include <exception>
#include <memory>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/object/CoObject.hpp>
#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>

namespace net = bbt::infra::net;
namespace co = bbt::coroutine;
using namespace std::chrono_literals;

namespace {
struct Runtime {
    Runtime()
    {
        if (!g_scheduler->IsInitialized())
            g_scheduler->Start();
    }
};

void OnCo(std::function<void()> action)
{
    auto done = std::make_shared<std::promise<void>>();
    auto future = done->get_future();
    bool submitted = false;
    bbtco_noexcept(&submitted) [done, action = std::move(action)]() {
        try {
            action();
            done->set_value();
        } catch (...) {
            done->set_exception(std::current_exception());
        }
    };
    BOOST_REQUIRE(submitted);
    if (future.wait_for(std::chrono::seconds(5)) != std::future_status::ready)

        /**
         * 超时不允许在途 action 借用已退出的用例栈。
         */
        std::terminate();
    future.get();
}

// clang-format off
}
// clang-format on

BOOST_FIXTURE_TEST_SUITE(co_lifecycle, Runtime)

BOOST_AUTO_TEST_CASE(non_co_dial_accept_have_no_submission)
{
    net::Engine engine(nullptr);
    std::error_code error;
    const auto address = net::Address::Ip("127.0.0.1", 1, error);
    BOOST_REQUIRE(!error);
    const auto dialed = engine.CoDial(address, {});
    const auto accepted = engine.CoAccept({});
    BOOST_CHECK(dialed.error == std::errc::operation_not_permitted);
    BOOST_CHECK(accepted.error == std::errc::operation_not_permitted);
    BOOST_CHECK(!dialed.connection.Valid());
    BOOST_CHECK(!accepted.connection.Valid());
    BOOST_CHECK(engine.Phase() == net::EnginePhase::Idle);
    BOOST_CHECK_EQUAL(engine.CountConnections(), 0U);
    (void)engine.Close();

    /**
     * 同一封口对象的 Co 调用返回真实终态，不再是上下文错误。
     */
    BOOST_CHECK(engine.CoAccept({}).error == std::errc::operation_not_permitted);
    OnCo([&] { BOOST_CHECK(engine.CoAccept({}).error == std::errc::operation_canceled); });
}

BOOST_AUTO_TEST_CASE(non_co_connection_ready_paths_do_not_consume)
{
    auto state = net::ConnectionTestAccess::Make(1, 4096, 4096, 8, nullptr);
    net::TcpConnectionHandle connection(state);
    static_assert(!std::is_base_of_v<co::CoRuntimeOnly, net::Connection>);
    const auto before = connection.Status();
    const auto read = connection.CoRead({});
    const auto written = connection.CoWrite("payload", {});
    BOOST_CHECK(std::get<1>(read) == std::errc::operation_not_permitted);
    BOOST_CHECK(std::get<0>(read).Empty());
    BOOST_CHECK(std::get<1>(written) == std::errc::operation_not_permitted);
    BOOST_CHECK_EQUAL(std::get<0>(written), 0U);
    BOOST_CHECK(!net::ConnectionTestAccess::Inspect(state).close_requested);
    const auto after = connection.Status();
    BOOST_CHECK_EQUAL(after.readable_bytes, before.readable_bytes);
    BOOST_CHECK(after.write == before.write);
    BOOST_CHECK(!after.closed);

    /**
     * fire 提交可在 native 域调用；协程 Write 仍遵守等待门禁。
     */
    BOOST_REQUIRE(!connection.AsyncWrite(""));
    OnCo([&] {
        const auto [sent, error] = connection.CoWrite("");
        BOOST_REQUIRE(!error);
        BOOST_CHECK_EQUAL(sent, 0U);
    });
    (void)connection.Close();
    (void)connection.Close();
    BOOST_CHECK(connection.Status().closed);
}

BOOST_AUTO_TEST_CASE(engine_observation_does_not_require_co_or_own_engine)
{
    static_assert(!std::is_base_of_v<co::CoRuntimeOnly, net::Engine>);
    static_assert(!std::is_base_of_v<co::CoObject, net::Engine>);
    const auto before = net::Engine::LifecycleStats();
    auto engine = net::Engine::Create(nullptr);
    std::weak_ptr<net::Engine> weak = engine;
    const auto identity = engine->GetObjectInfo();
    BOOST_CHECK(identity.id != 0);
    (void)engine->Close();
    (void)engine->Close();
    const auto live = net::Engine::LifecycleStats();
    BOOST_CHECK_EQUAL(live.alive, before.alive + 1);
    BOOST_CHECK_EQUAL(live.destroyed_total, before.destroyed_total);
    engine.reset();
    BOOST_CHECK(weak.expired());
    const auto after = net::Engine::LifecycleStats();
    BOOST_CHECK_EQUAL(after.created_total, before.created_total + 1);
    BOOST_CHECK_EQUAL(after.destroyed_total, before.destroyed_total + 1);
    BOOST_CHECK_EQUAL(after.alive, before.alive);
}

BOOST_AUTO_TEST_CASE(engine_stats_tracks_loopback_io_and_reclaim)
{
    auto engine = net::Engine::Create(nullptr);
    BOOST_CHECK(engine->Stats().phase == net::EnginePhase::Idle);
    BOOST_REQUIRE(!engine->EnableAcceptHandoff(4));
    std::error_code address_error;
    net::EngineConfig config;
    config.listen_addresses.push_back(net::Address::Ip("127.0.0.1", 0, address_error));
    BOOST_REQUIRE(!address_error);
    config.runtime_progress = net::RuntimeProgress::Independent;
    config.options.num_event_loop = 1;

    struct Runner {
        net::Engine& engine;
        std::error_code error;
        std::thread thread;

        void Stop()
        {
            (void)engine.Close();
            if (thread.joinable())
                thread.join();
        }

        ~Runner() { Stop(); }
    } host{*engine, {}, {}};

    host.thread = std::thread([&] { host.error = engine->Run(config); });

    const auto startup_deadline = std::chrono::steady_clock::now() + 3s;
    while (engine->Phase() == net::EnginePhase::Starting || engine->Phase() == net::EnginePhase::Idle) {
        if (std::chrono::steady_clock::now() >= startup_deadline)
            break;
        std::this_thread::sleep_for(1ms);
    }
    const auto running = engine->Stats();
    BOOST_REQUIRE(running.phase == net::EnginePhase::Running);
    BOOST_CHECK_EQUAL(running.listeners_active, 1U);
    std::vector<net::Address> addresses;
    BOOST_REQUIRE(!engine->LocalAddresses(addresses));
    BOOST_REQUIRE_EQUAL(addresses.size(), 1U);

    OnCo([&] {
        const co::WaitOptions wait{std::chrono::steady_clock::now() + 3s};
        auto dialed = engine->CoDial(addresses.front(), wait);
        BOOST_REQUIRE(!dialed.error);
        auto accepted = engine->CoAccept(wait);
        BOOST_REQUIRE(!accepted.error);
        BOOST_CHECK_EQUAL(engine->Stats().connections_active, 2U);

        const std::string payload = "stats";
        const auto [sent, write_error] = dialed.connection.CoWrite(payload, wait);
        BOOST_REQUIRE(!write_error);
        BOOST_CHECK_EQUAL(sent, payload.size());
        std::string received;
        while (received.size() < payload.size()) {
            auto [bytes, read_error] = accepted.connection.CoRead(wait);
            BOOST_REQUIRE(!read_error && !bytes.Empty());
            bytes.AppendTo(received);
        }
        BOOST_CHECK_EQUAL(received, payload);
    });

    host.Stop();
    BOOST_REQUIRE(!host.error);
    const auto stopped = engine->Stats();
    BOOST_CHECK(stopped.phase == net::EnginePhase::Stopped);
    BOOST_CHECK_EQUAL(stopped.listeners_active, 0U);
    BOOST_CHECK_EQUAL(stopped.connections_active, 0U);
    BOOST_CHECK_EQUAL(stopped.connections_reclaimed_total, 2U);
    BOOST_CHECK_EQUAL(stopped.bytes_read_total, 5U);
    BOOST_CHECK_EQUAL(stopped.bytes_written_total, 5U);
    BOOST_CHECK_EQUAL(stopped.pending_write_bytes, 0U);
}

BOOST_AUTO_TEST_SUITE_END()
