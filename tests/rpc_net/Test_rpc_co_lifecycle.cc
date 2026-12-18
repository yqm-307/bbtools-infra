/**
 * RPC Co 门禁、关闭回调及会话 wire 失效边界；不启动网络线程。
 * Client 由 Engine + ClientOptions 装配，Server 由
 * Engine + 同一 Client owner + admission handler 装配。
 */
#define BOOST_TEST_MODULE rpc.co_lifecycle
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <functional>
#include <exception>
#include <memory>
#include <type_traits>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/object/CoObject.hpp>
#include <bbt/coroutine/sync/CoSignal.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/rpc/Admission.hpp>
#include <bbt/infra/rpc/CoRpcClient.hpp>
#include <bbt/infra/rpc/Options.hpp>
#include <bbt/infra/rpc/CoRpcServer.hpp>
#include <bbt/infra/rpc/SessionCodec.hpp>

namespace rpc = bbt::infra::rpc;
namespace co = bbt::coroutine;
using bbt::infra::ErrorCode;
using bbt::infra::result;

namespace {
static_assert(!std::is_base_of_v<bbt::coroutine::CoObject, rpc::CoRpcClient>);
static_assert(!std::is_base_of_v<bbt::coroutine::CoObject, rpc::CoRpcServer>);

struct Runtime {
    Runtime()
    {
        if (!g_scheduler->IsInitialized())
            g_scheduler->Start();
    }
};

std::future<void> SubmitCo(std::function<void()> action)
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
    return future;
}

template <class T> T Take(std::future<T>& future)
{
    if (future.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
        std::terminate();
    return future.get();
}

void OnCo(std::function<void()> action)
{
    auto done = SubmitCo(std::move(action));
    Take(done);
}

template <class T> void ExpectCode(const result<T>& value, ErrorCode code)
{
    BOOST_CHECK(!value && value.error().code == code);
}

void ExpectUnchangedStats(const bbt::infra::ObjectLifecycleStats& before, const bbt::infra::ObjectLifecycleStats& after)
{
    BOOST_CHECK_EQUAL(after.created_total, before.created_total);
    BOOST_CHECK_EQUAL(after.destroyed_total, before.destroyed_total);
    BOOST_CHECK_EQUAL(after.alive, before.alive);
    BOOST_CHECK_EQUAL(after.peak_alive, before.peak_alive);
}

// clang-format off
}
// clang-format on

BOOST_FIXTURE_TEST_SUITE(co_lifecycle, Runtime)

/**
 * 非协程线程进入 Call/Send 时，由入口自身的协程域检查拒绝，不产生 pending
 * 工作；封口后仍优先报告域错误。bbt_co_await 只是调用标记。
 */
BOOST_AUTO_TEST_CASE(non_co_session_call_send_do_not_create_pending_work)
{
    auto engine = bbt::infra::net::Engine::Create(nullptr);
    rpc::ClientOptions options;
    options.SetLocalIdentity("gate-test").SetTrustedNetworkPlaintext(true);
    for (const bool closed : {false, true}) {
        std::promise<rpc::CoRpcClient*> published;
        auto borrowed = published.get_future();
        co::sync::CoSignal tested;
        auto done = SubmitCo([&] {
            auto created = rpc::CoRpcClient::Create(std::make_shared<bbt::infra::net::TcpClient>(engine), options);
            if (!created)
                published.set_value(nullptr);
            BOOST_REQUIRE(created);
            auto client = std::move(created).value();
            if (closed) {
                const auto sealed = client->Close();
                if (!sealed)
                    published.set_value(nullptr);
                BOOST_REQUIRE(sealed);
                rpc::Request request("echo", "call");
                request.SetReply(rpc::ReplyMode::Required);
                bbt::infra::CallOptions call;
                call.deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
                ExpectCode(bbt_co_await client->Call("tcp://127.0.0.1:1", request, call), ErrorCode::Closed);
            }
            published.set_value(client.get());
            if (bbt_co_await tested.Wait({co::Deadline::max()}) != co::WaitStatus::Completed)
                std::terminate();
        });
        auto* client = Take(borrowed);
        if (!client) {
            Take(done);
            BOOST_FAIL("RPC client was not published");
        }

        /**
         * Call/Send 在进入会话处理前抛 std::logic_error，而不是返回
         * InvalidContext；下方同时检查没有产生 pending 工作。
         */
        BOOST_CHECK_THROW((void)(bbt_co_await client->Call("invalid", rpc::Request{}, {})), std::logic_error);
        BOOST_CHECK_THROW(
            (void)(bbt_co_await client->Send("invalid", rpc::Request{}, rpc::SendOptions{})), std::logic_error);
        const auto stats = client->Stats();
        BOOST_CHECK_EQUAL(stats.closed, closed);
        BOOST_CHECK_EQUAL(stats.service.dequeued, 0U);
        BOOST_CHECK_EQUAL(stats.service.bytes_transferred, 0U);
        BOOST_CHECK_EQUAL(stats.sessions, 0U);
        BOOST_CHECK_EQUAL(stats.links, 0U);
        BOOST_CHECK_EQUAL(stats.remote_acceptance_pending, 0U);
        BOOST_CHECK_EQUAL(stats.service.queued, 0U);
        BOOST_CHECK_EQUAL(stats.actor.inflight, 0U);
        BOOST_CHECK_EQUAL(engine->CountConnections(), 0U);
        BOOST_CHECK(engine->Phase() == bbt::infra::net::EnginePhase::Idle);
        tested.Notify();
        Take(done);
    }
}

/**
 * Close 幂等，生命周期统计不延长 Server 寿命（弱引用与创建/销毁计数）。
 */
BOOST_AUTO_TEST_CASE(close_callback_once_and_observation_does_not_retain_server)
{
    OnCo([] {
        const auto before = rpc::CoRpcServer::LifecycleStats();
        auto engine = bbt::infra::net::Engine::Create(nullptr);
        rpc::ClientOptions client_options;
        client_options.SetLocalIdentity("close-observer").SetTrustedNetworkPlaintext(true);
        auto made_client =
            rpc::CoRpcClient::Create(std::make_shared<bbt::infra::net::TcpClient>(engine), client_options);
        BOOST_REQUIRE(made_client);
        auto client = std::move(made_client).value();

        rpc::ServerOptions server_options;
        std::error_code address_error;
        server_options.SetListenAddress(bbt::infra::net::Address::Ip("127.0.0.1", 0, address_error));
        BOOST_REQUIRE(!address_error);
        rpc::AdmissionHandler handler = [](rpc::AdmissionItem&& item) {
            (void)item;
            return result<void>::err(bbt::infra::MakeError(ErrorCode::Unavailable, "not started"));
        };
        auto created = rpc::CoRpcServer::Create(
            std::make_shared<bbt::infra::net::TcpServer>(engine), client, std::move(handler), server_options);
        BOOST_REQUIRE(created);
        auto server = std::move(created).value();
        std::weak_ptr<rpc::CoRpcServer> weak = server;
        const auto identity = server->GetObjectInfo();
        BOOST_CHECK(identity.id != 0);
        BOOST_CHECK(!server->Stats().closed);
        BOOST_CHECK(server->Close());
        BOOST_CHECK(server->Close());
        BOOST_CHECK(server->IsClosed());
        const auto stats = server->Stats();
        BOOST_CHECK(stats.closed);
        BOOST_CHECK_EQUAL(stats.open_replies, 0U);
        BOOST_CHECK_EQUAL(stats.service.dequeued, 0U);
        BOOST_CHECK_EQUAL(stats.service.bytes_transferred, 0U);
        const auto live = rpc::CoRpcServer::LifecycleStats();
        BOOST_CHECK_EQUAL(live.alive, before.alive + 1);
        BOOST_CHECK_EQUAL(live.destroyed_total, before.destroyed_total);
        server.reset();
        BOOST_CHECK(weak.expired());
        const auto after = rpc::CoRpcServer::LifecycleStats();
        BOOST_CHECK_EQUAL(after.alive, before.alive);
        BOOST_CHECK_EQUAL(after.created_total, before.created_total + 1);
        BOOST_CHECK_EQUAL(after.destroyed_total, before.destroyed_total + 1);
    });
}

/**
 * Create 因 source 缺失或 identity 为空失败时不得更新生命周期统计。
 */
BOOST_AUTO_TEST_CASE(failed_create_has_no_committed_observation)
{
    OnCo([] {
        const auto before = rpc::CoRpcClient::LifecycleStats();
        rpc::ClientOptions options;
        options.SetLocalIdentity("create-gate").SetTrustedNetworkPlaintext(true);
        ExpectCode(rpc::CoRpcClient::Create(nullptr, options), ErrorCode::InvalidArgument);
        rpc::ClientOptions empty_identity;
        empty_identity.SetTrustedNetworkPlaintext(true);
        ExpectCode(
            rpc::CoRpcClient::Create(
                std::make_shared<bbt::infra::net::TcpClient>(bbt::infra::net::Engine::Create(nullptr)), empty_identity),
            ErrorCode::InvalidArgument);
        ExpectUnchangedStats(before, rpc::CoRpcClient::LifecycleStats());
    });
}

BOOST_AUTO_TEST_CASE(wire_terminal_error_survives_move_and_valid_followup)
{
    rpc::SessionFrameDecoder decoder;
    const std::uint8_t zero[4] = {};
    BOOST_REQUIRE(decoder.Feed(zero, sizeof(zero)));
    ExpectCode(decoder.Next(), ErrorCode::ProtocolError);
    BOOST_CHECK(decoder.IsTerminal());
    rpc::SessionFrameDecoder moved(std::move(decoder));
    rpc::SessionFrame hello;
    hello.kind = rpc::FrameKind::Hello;
    hello.peer_identity = "peer";
    hello.session_epoch = 1;
    hello.connection_nonce = 1;
    auto valid = rpc::EncodeFramedSessionFrame(hello);
    BOOST_REQUIRE(valid);
    ExpectCode(moved.Feed(valid.value()), ErrorCode::ProtocolError);
    ExpectCode(moved.Next(), ErrorCode::ProtocolError);
    BOOST_CHECK(moved.IsTerminal());
}

BOOST_AUTO_TEST_CASE(wire_budget_and_acceptance_presence_boundaries)
{
    rpc::SessionFrame frame;
    frame.kind = rpc::FrameKind::Call;
    frame.traffic = rpc::TrafficClass::Service;
    frame.session_epoch = 1;
    frame.request_id = "request";
    frame.service = "echo";
    frame.method = "call";
    frame.reply = rpc::ReplyMode::Required;

    /**
     * Call 必填 request_schema/response_schema（ValidateKindRules 的必填路由
     * 字段）；缺它们会把预算边界测试误报成 schema 缺失。
     */
    frame.request_schema = "req";
    frame.response_schema = "resp";
    frame.remaining_budget_ms = 1;
    BOOST_REQUIRE(rpc::ValidateSessionFrame(frame));
    frame.remaining_budget_ms = 0;
    ExpectCode(rpc::ValidateSessionFrame(frame), ErrorCode::InvalidArgument);
    frame.remaining_budget_ms = rpc::kRpcV2MaxRemainingBudgetMs;
    BOOST_REQUIRE(rpc::ValidateSessionFrame(frame));
    frame.remaining_budget_ms += 1;
    ExpectCode(rpc::ValidateSessionFrame(frame), ErrorCode::InvalidArgument);
    frame.remaining_budget_ms = 1;

    /**
     * presence is forbidden on Call, even false.
     */
    frame.acceptance_requested = false;
    ExpectCode(rpc::ValidateSessionFrame(frame), ErrorCode::InvalidArgument);
}

/**
 * 原生 Create/Close 在副作用前拒绝；受管协程关闭且重复关闭不覆盖首因。
 */
BOOST_AUTO_TEST_CASE(native_lifecycle_is_rejected_and_co_close_keeps_first_reason)
{
    auto engine = bbt::infra::net::Engine::Create(nullptr);
    rpc::ClientOptions client_options;
    client_options.SetLocalIdentity("close-immediate").SetTrustedNetworkPlaintext(true);
    rpc::AdmissionHandler handler = [](rpc::AdmissionItem&& item) {
        (void)item;
        return result<void>::err(bbt::infra::MakeError(ErrorCode::Unavailable, "not started"));
    };
    rpc::ServerOptions server_options;
    std::error_code address_error;
    server_options.SetListenAddress(bbt::infra::net::Address::Ip("127.0.0.1", 0, address_error));
    BOOST_REQUIRE(!address_error);
    auto source = std::make_shared<bbt::infra::net::TcpClient>(engine);
    auto acceptor = std::make_shared<bbt::infra::net::TcpServer>(engine);
    const auto clients = rpc::CoRpcClient::LifecycleStats();
    const auto servers = rpc::CoRpcServer::LifecycleStats();
    ExpectCode(rpc::CoRpcClient::Create(source, client_options), ErrorCode::InvalidContext);
    ExpectCode(rpc::CoRpcServer::Create(acceptor, nullptr, handler, server_options), ErrorCode::InvalidContext);
    ExpectUnchangedStats(clients, rpc::CoRpcClient::LifecycleStats());
    ExpectUnchangedStats(servers, rpc::CoRpcServer::LifecycleStats());

    std::promise<std::pair<rpc::CoRpcClient*, rpc::CoRpcServer*>> published;
    auto borrowed = published.get_future();
    co::sync::CoSignal tested;
    auto done = SubmitCo([&] {
    auto made_client = rpc::CoRpcClient::Create(source, client_options);
    if (!made_client)
        published.set_value({});
    BOOST_REQUIRE(made_client);
    auto client = std::move(made_client).value();
    auto made_server = rpc::CoRpcServer::Create(acceptor, client, handler, server_options);
    if (!made_server)
        published.set_value({});
    BOOST_REQUIRE(made_server);
    auto server = std::move(made_server).value();
    published.set_value({client.get(), server.get()});
    if (bbt_co_await tested.Wait({co::Deadline::max()}) != co::WaitStatus::Completed)
        std::terminate();

    const auto client_closed = client->Close(bbt::infra::MakeError(ErrorCode::Unavailable, "qa: client immediate"));
    BOOST_CHECK(client_closed);
    BOOST_CHECK(client->IsClosed());
    const auto client_reason = client->CloseReason();
    BOOST_CHECK(client_reason.has_value());
    if (client_reason) {
        BOOST_CHECK(client_reason->code == ErrorCode::Unavailable);
        BOOST_CHECK_EQUAL(client_reason->message, "qa: client immediate");
    }

    const auto server_closed = server->Close(bbt::infra::MakeError(ErrorCode::Unavailable, "qa: server immediate"));
    BOOST_CHECK(server_closed);
    BOOST_CHECK(server->IsClosed());
    const auto server_reason = server->CloseReason();
    BOOST_CHECK(server_reason.has_value());
    if (server_reason) {
        BOOST_CHECK(server_reason->code == ErrorCode::Unavailable);
        BOOST_CHECK_EQUAL(server_reason->message, "qa: server immediate");
    }

    BOOST_CHECK(client->Close(bbt::infra::MakeError(ErrorCode::TimedOut, "qa: later reason")));
    const auto repeated = client->CloseReason();
    BOOST_CHECK(repeated.has_value());
    if (repeated) {
        BOOST_CHECK_EQUAL(repeated->message, "qa: client immediate");
    }
    });
    const auto [client, server] = Take(borrowed);
    if (!client || !server) {
        Take(done);
        BOOST_FAIL("RPC objects were not published");
    }

    /* 原生线程只借用；所有者等反例结束后才关闭并释放对象。 */
    const auto live_clients = rpc::CoRpcClient::LifecycleStats();
    const auto live_servers = rpc::CoRpcServer::LifecycleStats();
    const auto finite_deadline = std::chrono::steady_clock::now() + std::chrono::seconds{1};
    ExpectCode(server->Start(), ErrorCode::InvalidContext);
    ExpectCode(client->Close(), ErrorCode::InvalidContext);
    ExpectCode(server->Close(), ErrorCode::InvalidContext);
    ExpectCode(client->Shutdown(finite_deadline), ErrorCode::InvalidContext);
    ExpectCode(client->Shutdown(co::Deadline::max()), ErrorCode::InvalidContext);
    ExpectCode(server->Shutdown(finite_deadline), ErrorCode::InvalidContext);
    ExpectCode(server->Shutdown(co::Deadline::max()), ErrorCode::InvalidContext);
    BOOST_CHECK(!client->IsClosed() && !client->CloseReason());
    BOOST_CHECK(!server->IsClosed() && !server->CloseReason());
    ExpectUnchangedStats(live_clients, rpc::CoRpcClient::LifecycleStats());
    ExpectUnchangedStats(live_servers, rpc::CoRpcServer::LifecycleStats());
    tested.Notify();
    Take(done);
    const auto stopped_clients = rpc::CoRpcClient::LifecycleStats();
    const auto stopped_servers = rpc::CoRpcServer::LifecycleStats();
    BOOST_CHECK_EQUAL(stopped_clients.alive, clients.alive);
    BOOST_CHECK_EQUAL(stopped_clients.created_total, clients.created_total + 1);
    BOOST_CHECK_EQUAL(stopped_clients.destroyed_total, clients.destroyed_total + 1);
    BOOST_CHECK_EQUAL(stopped_servers.alive, servers.alive);
    BOOST_CHECK_EQUAL(stopped_servers.created_total, servers.created_total + 1);
    BOOST_CHECK_EQUAL(stopped_servers.destroyed_total, servers.destroyed_total + 1);
}

/**
 * RpcInvoker 可跨域保存、不延长 CoRpcClient 寿命；owner 在协程内释放后返回 Closed，
 * 原生域调用 Call/Send 仍被拒绝。
 */
BOOST_AUTO_TEST_CASE(rpc_invoker_is_non_owning_and_enforces_coroutine_domain)
{
    static_assert(!co::HasCoDomainRestriction_v<rpc::RpcInvoker>);
    static_assert(co::IsCrossDomainSafe_v<rpc::RpcInvoker>);

    auto engine = bbt::infra::net::Engine::Create(nullptr);
    auto source = std::make_shared<bbt::infra::net::TcpClient>(engine);
    rpc::ClientOptions options;
    options.SetLocalIdentity("invoker-owner").SetTrustedNetworkPlaintext(true);

    rpc::RpcInvoker invoker;
    BOOST_CHECK(invoker.Expired());

    co::sync::CoSignal release;
    std::promise<rpc::RpcInvoker> published;
    auto got = published.get_future();
    auto owner_done = SubmitCo([&] {
        auto made = rpc::CoRpcClient::Create(source, options);
        BOOST_REQUIRE(made);
        auto client = std::move(made).value();
        auto handle = client->Invoker();
        BOOST_CHECK(!handle.Expired());
        published.set_value(handle);
        if (bbt_co_await release.Wait({co::Deadline::max()}) != co::WaitStatus::Completed)
            std::terminate();
        BOOST_CHECK(client->Close());
        client.reset();
        BOOST_CHECK(handle.Expired());
    });

    invoker = Take(got);
    BOOST_CHECK(!invoker.Expired());

    rpc::Request call_req("svc", "Echo");
    call_req.SetReply(rpc::ReplyMode::Required).SetTraffic(rpc::TrafficClass::Service);
    rpc::Request send_req("svc", "Tell");
    send_req.SetReply(rpc::ReplyMode::None).SetTraffic(rpc::TrafficClass::Service);
    BOOST_CHECK_THROW((void)invoker.Call("tcp://127.0.0.1:1", call_req, bbt::infra::CallOptions{}), std::logic_error);
    BOOST_CHECK_THROW((void)invoker.Send("tcp://127.0.0.1:1", send_req, rpc::SendOptions{}), std::logic_error);

    release.Notify();
    Take(owner_done);
    BOOST_CHECK(invoker.Expired());

    OnCo([&] {
        ExpectCode(
            bbt_co_await invoker.Call("tcp://127.0.0.1:1", call_req, bbt::infra::CallOptions{}), ErrorCode::Closed);
        ExpectCode(bbt_co_await invoker.Send("tcp://127.0.0.1:1", send_req, rpc::SendOptions{}), ErrorCode::Closed);
    });
}

BOOST_AUTO_TEST_SUITE_END()
