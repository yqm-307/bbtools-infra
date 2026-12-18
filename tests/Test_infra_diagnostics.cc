/**
 * @file Test_infra_diagnostics.cc
 * @brief 验证诊断窗口、查询上限及真实操作的关系寿命。
 */
#define BOOST_TEST_MODULE infra.diagnostics
#include <boost/test/included/unit_test.hpp>

#include <bbt/infra/diagnostic/Diagnostics.hpp>

namespace diag = bbt::infra::diagnostics;

#ifndef BBT_INFRA_ENABLE_DIAGNOSTICS
BOOST_AUTO_TEST_CASE(diagnostics_not_compiled)
{
    BOOST_CHECK(diag::Enable() == diag::SwitchStatus::NotCompiled);
    BOOST_CHECK(diag::Disable() == diag::SwitchStatus::NotCompiled);
    BOOST_CHECK(diag::QueryRelations().status == diag::SwitchStatus::NotCompiled);
    const auto status = diag::Status();
    BOOST_CHECK(!status.compiled);
    BOOST_CHECK(!status.enabled);
    BOOST_CHECK_EQUAL(status.memory_used_bytes, 0U);
}
#else
#include <chrono>
#include <cstdint>
#include <bbt/infra/diagnostic/detail/DiagHooks.hpp>

#if defined(BBT_DIAG_TEST_HTTP_NET) || defined(BBT_DIAG_TEST_RPC_NET) || defined(BBT_DIAG_TEST_CONFIG)
#include <array>
#include <exception>
#include <future>
#include <memory>
#include <thread>
#include <utility>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoSignal.hpp>
#endif
#if defined(BBT_DIAG_TEST_HTTP_NET) || defined(BBT_DIAG_TEST_RPC_NET)
#include <string>
#include <vector>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#endif
#ifdef BBT_DIAG_TEST_HTTP_NET
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>
#endif
#ifdef BBT_DIAG_TEST_RPC_NET
#include <optional>
#include <bbt/infra/rpc/Admission.hpp>
#include <bbt/infra/rpc/CoRpcClient.hpp>
#include <bbt/infra/rpc/CoRpcServer.hpp>
#endif
#ifdef BBT_DIAG_TEST_CONFIG
#include <algorithm>
#include <bbt/infra/config/MemorySource.hpp>
#include <bbt/infra/config/Watch.hpp>
#endif

using namespace std::chrono_literals;
using diag::RelationKind;
using diag::RelationPhase;
using diag::SwitchStatus;
namespace capture = bbt::infra::diagnostic_detail;

namespace {

/**
 * 在任何用例开启窗口之前采样，不依赖 Boost.Test 的执行顺序。
 */
struct ColdStart {
    ColdStart() { status = diag::Status(); }

    inline static diag::ControlStatus status;
};

struct DisableOnExit {
    ~DisableOnExit() { (void)diag::Disable(); }
};

capture::RelationToken BeginSample()
{
    return capture::RecordRelationBegin(RelationKind::Unknown, RelationPhase::Active, 1, 1, 0, 0, 0, 0, false, "test");
}

#if defined(BBT_DIAG_TEST_HTTP_NET) || defined(BBT_DIAG_TEST_RPC_NET) || defined(BBT_DIAG_TEST_CONFIG)
namespace co = bbt::coroutine;
using Clock = std::chrono::steady_clock;

constexpr auto kDeadline = 5s;

void EnsureRuntime()
{
    if (!g_scheduler->IsInitialized())
        g_scheduler->Start();
}

template <class F> std::future<void> SubmitCo(F run)
{
    EnsureRuntime();
    auto done = std::make_shared<std::promise<void>>();
    auto future = done->get_future();
    bool registered = false;
    // NOLINTNEXTLINE(coroutine-sugar) -- explicit 256 KiB stack for RPC/protobuf
    g_scheduler->RegistCoroutineTask(
        256 * 1024,
        [done, run = std::move(run)]() {
            try {
                run();
                done->set_value();
            } catch (...) {
                done->set_exception(std::current_exception());
            }
        },
        registered);
    BOOST_REQUIRE(registered);
    return future;
}

void Take(std::future<void>& done)
{
    if (done.wait_for(2 * kDeadline) != std::future_status::ready)
        std::terminate();
    done.get();
}

diag::RelationSnapshot Query(RelationKind kind)
{
    return diag::QueryRelations({.kind_filter = kind});
}

/**
 * 只在处理器进入后取快照；原生测试线程负责放行，协议对象不离开协程。
 */
struct Gate {
    std::promise<void> entered;
    co::sync::CoSignal release;
    co::sync::CoSignal finished;

    bbt_co_async bool Pause()
    {
        entered.set_value();
        const bool released = bbt_co_await release.Wait({Clock::now() + kDeadline}) == co::WaitStatus::Completed;
        finished.Notify();
        return released;
    }

    template <class... Kinds> auto Observe(Kinds... kinds)
    {
        std::array<diag::RelationSnapshot, sizeof...(Kinds)> snapshots;
        if (entered.get_future().wait_for(kDeadline) == std::future_status::ready)
            snapshots = {Query(kinds)...};
        release.Notify();
        return snapshots;
    }
};

[[maybe_unused]] const diag::RelationRecord& OnlyActive(const diag::RelationSnapshot& snapshot, RelationKind kind)
{
    BOOST_REQUIRE(snapshot.status == SwitchStatus::Ok);
    BOOST_REQUIRE_NE(snapshot.generation, 0U);
    BOOST_REQUIRE_EQUAL(snapshot.active_relations.size(), 1U);
    BOOST_CHECK(snapshot.active_relations.front().kind == kind);
    return snapshot.active_relations.front();
}

[[maybe_unused]] bbt_co_async void ExpectCleared(RelationKind kind)
{
    const auto deadline = Clock::now() + kDeadline;
    auto snapshot = Query(kind);
    while ((snapshot.partial || !snapshot.active_relations.empty()) && Clock::now() < deadline) {
        bbt_co_await bbtco_sleep(1);
        snapshot = Query(kind);
    }
    BOOST_CHECK(snapshot.status == SwitchStatus::Ok);
    BOOST_CHECK_NE(snapshot.generation, 0U);
    BOOST_CHECK(!snapshot.partial);
    BOOST_CHECK(snapshot.active_relations.empty());
}
#endif

#if defined(BBT_DIAG_TEST_HTTP_NET) || defined(BBT_DIAG_TEST_RPC_NET)
namespace net = bbt::infra::net;

/**
 * Engine 的阻塞生命周期由原生测试线程持有；协议对象在协程中关闭。
 */
struct LoopbackHost {
    std::shared_ptr<net::Engine> engine;
    std::shared_ptr<net::TcpServer> acceptor;
    net::Address listen;
    std::thread runner;

    LoopbackHost()
    {
        EnsureRuntime();
        engine = net::Engine::Create(nullptr);
        acceptor = std::make_shared<net::TcpServer>(engine);
        std::error_code error;
        listen = net::Address::Ip("127.0.0.1", 0, error);
        BOOST_REQUIRE(!error);
        BOOST_REQUIRE(!acceptor->EnableAcceptHandoff(16));
        net::EngineConfig config;
        config.runtime_progress = net::RuntimeProgress::Independent;
        config.options.num_event_loop = 1;
        config.listen_addresses = {listen};
        runner = std::thread([engine = engine, config] {
            (void)engine->Run(config);
            if (engine->Phase() == net::EnginePhase::Closing)
                (void)engine->FinalizeNative();
        });
    }

    ~LoopbackHost()
    {
        (void)engine->Close();
        runner.join();
    }
};
#endif

#ifdef BBT_DIAG_TEST_RPC_NET
namespace rpc = bbt::infra::rpc;
constexpr auto kInboundAttempt = RelationKind::RpcInboundAttempt;

diag::RelationSnapshot QueryInboundAttempt(std::uint64_t id)
{
    return diag::QueryRelations({100, 100ms, kInboundAttempt, 0, 0, id});
}

void CheckInboundSnapshot(const diag::RelationSnapshot& snapshot)
{
    BOOST_REQUIRE(snapshot.status == SwitchStatus::Ok);
    BOOST_REQUIRE_NE(snapshot.generation, 0U);
    BOOST_REQUIRE(!snapshot.partial);
    BOOST_REQUIRE(!snapshot.timed_out);
}

void CheckInboundCompleted(std::uint64_t id)
{
    const auto snapshot = QueryInboundAttempt(id);
    CheckInboundSnapshot(snapshot);
    BOOST_CHECK(snapshot.active_relations.empty());
    BOOST_REQUIRE_EQUAL(snapshot.recent_events.size(), 1U);
    const auto& completed = snapshot.recent_events.front();
    BOOST_CHECK(completed.kind == kInboundAttempt);
    BOOST_CHECK_EQUAL(completed.local_attempt_id, id);
    BOOST_CHECK(completed.phase == RelationPhase::Completed);
}

struct InboundCallProbe {
    rpc::AdmissionItem item;
    diag::RelationSnapshot handling;
    co::sync::CoSignal admitted;
    std::optional<bbt::infra::result<rpc::Response>> response;
    co::sync::CoSignal returned;
};

struct InboundAdmissionProbe {
    std::array<InboundCallProbe, 3> calls;

    /* 只有 FIFO 接纳回调读写此计数。 */
    unsigned next{0};
};
#endif
// clang-format off
}
// clang-format on

BOOST_TEST_GLOBAL_FIXTURE(ColdStart);

BOOST_AUTO_TEST_CASE(diagnostics_window_control)
{
    DisableOnExit cleanup;
    BOOST_CHECK(ColdStart::status.compiled);
    BOOST_CHECK(!ColdStart::status.enabled);
    BOOST_CHECK_EQUAL(ColdStart::status.memory_used_bytes, 0U);
    BOOST_CHECK(diag::Enable({0ms}) == SwitchStatus::InvalidArgument);
    BOOST_REQUIRE(diag::Enable({60s}) == SwitchStatus::Ok);
    const auto first = diag::Status();
    BOOST_REQUIRE(first.enabled);
    BOOST_REQUIRE_GT(first.window_deadline_ns, first.window_start_ns);
    BOOST_CHECK_LE(first.window_deadline_ns - first.window_start_ns, std::chrono::nanoseconds{30s}.count());
    BOOST_CHECK(diag::Enable() == SwitchStatus::Busy);
    BOOST_REQUIRE(BeginSample().valid());
    BOOST_REQUIRE_EQUAL(diag::QueryRelations().active_relations.size(), 1U);
    BOOST_REQUIRE(diag::Disable() == SwitchStatus::Ok);
    const auto disabled = diag::QueryRelations();
    BOOST_CHECK(disabled.status == SwitchStatus::Ok);
    BOOST_CHECK_EQUAL(disabled.generation, 0U);
    BOOST_CHECK(disabled.active_relations.empty());
    BOOST_CHECK(disabled.recent_events.empty());

    auto generation = first.generation;
    for (int i = 0; i < 4; ++i) {
        BOOST_REQUIRE(diag::Enable() == SwitchStatus::Ok);
        const auto status = diag::Status();
        BOOST_CHECK_GT(status.generation, generation);
        BOOST_CHECK_LE(status.memory_used_bytes, 2U * 1024U * 1024U);
        BOOST_CHECK_EQUAL(status.memory_used_bytes, first.memory_used_bytes);
        generation = status.generation;
        BOOST_REQUIRE(diag::Disable() == SwitchStatus::Ok);
        BOOST_CHECK_EQUAL(diag::Status().memory_used_bytes, first.memory_used_bytes);
    }
}

BOOST_AUTO_TEST_CASE(diagnostics_query_caps_combined_results)
{
    DisableOnExit cleanup;
    BOOST_REQUIRE(diag::Enable() == SwitchStatus::Ok);
    for (int i = 0; i < 101; ++i) {
        const auto token = BeginSample();
        BOOST_REQUIRE(token.valid());
        capture::RecordRelationEnd(token, RelationPhase::Completed);
    }
    BOOST_REQUIRE(BeginSample().valid());
    const auto snapshot = diag::QueryRelations({.max_items = 500, .timeout = 100ms, .kind_filter = {}});
    BOOST_REQUIRE(snapshot.status == SwitchStatus::Ok);
    BOOST_CHECK(!snapshot.timed_out);
    BOOST_CHECK(snapshot.partial);
    BOOST_CHECK_EQUAL(snapshot.active_relations.size(), 1U);
    BOOST_CHECK_EQUAL(snapshot.active_relations.size() + snapshot.recent_events.size(), 100U);
}

BOOST_AUTO_TEST_CASE(diagnostics_zero_quota_and_stale_token_isolation)
{
    DisableOnExit cleanup;
    const auto dropped_before = diag::Status().dropped_total;
    BOOST_REQUIRE(diag::Enable({30s, 0}) == SwitchStatus::Ok);
    BOOST_CHECK(!BeginSample().valid());
    const auto zero_snap = diag::QueryRelations();
    BOOST_REQUIRE(zero_snap.status == SwitchStatus::Ok);
    BOOST_CHECK(zero_snap.active_relations.empty());
    BOOST_CHECK_GT(zero_snap.dropped_total, dropped_before);
    BOOST_REQUIRE(diag::Disable() == SwitchStatus::Ok);

    BOOST_REQUIRE(diag::Enable({30s, 4096}) == SwitchStatus::Ok);
    const auto old_token = BeginSample();
    BOOST_REQUIRE(old_token.valid());
    BOOST_REQUIRE(diag::Disable() == SwitchStatus::Ok);

    BOOST_REQUIRE(diag::Enable({30s, 4096}) == SwitchStatus::Ok);
    const auto new_token = BeginSample();
    BOOST_REQUIRE(new_token.valid());
    BOOST_CHECK_NE(new_token.generation, old_token.generation);
    capture::RecordRelationUpdate(old_token, RelationPhase::Handling, 42, 0, 1234, false);
    capture::RecordRelationEnd(old_token, RelationPhase::Completed);

    const auto isolated = diag::QueryRelations();
    BOOST_REQUIRE(isolated.status == SwitchStatus::Ok);
    BOOST_REQUIRE_EQUAL(isolated.active_relations.size(), 1U);
    BOOST_CHECK_EQUAL(isolated.active_relations.front().generation, new_token.generation);
    BOOST_CHECK(isolated.active_relations.front().phase == RelationPhase::Active);
    BOOST_CHECK(isolated.recent_events.empty());
    capture::RecordRelationEnd(new_token, RelationPhase::Completed);
}

#ifdef BBT_DIAG_TEST_HTTP_NET
BOOST_AUTO_TEST_CASE(diagnostics_http_attempt_and_pool_borrow)
{
    namespace http = bbt::infra::http;
    using bbt::infra::result;
    DisableOnExit cleanup;
    LoopbackHost host;
    auto gate = std::make_shared<Gate>();
    BOOST_REQUIRE(diag::Enable() == SwitchStatus::Ok);
    auto done = SubmitCo([&host, gate] {
        BOOST_REQUIRE(bbt_co_await host.engine->CoWaitRunning({Clock::now() + kDeadline}));
        std::vector<net::Address> addresses;
        BOOST_REQUIRE(!host.acceptor->LocalAddresses(addresses));
        BOOST_REQUIRE_EQUAL(addresses.size(), 1U);
        auto server = http::Server::Create(host.acceptor, [gate](auto, auto) {
            return result<http::Response>::ok({bbt_co_await gate->Pause() ? 200 : 500, {}, "diagnostics"});
        });
        auto client = http::Client::Create(std::make_shared<net::TcpClient>(host.engine), {});
        BOOST_REQUIRE(server && client);
        BOOST_REQUIRE(server.value()->Start());
        const auto url = "http://127.0.0.1:" + std::to_string(addresses.front().Port()) + "/";
        auto response = bbt_co_await client.value()->Get(url, {}, {Clock::now() + kDeadline});
        BOOST_REQUIRE_MESSAGE(static_cast<bool>(response), (response ? std::string{} : response.error().message));
        BOOST_CHECK_EQUAL(response.value().status_code, 200);
        BOOST_CHECK_EQUAL(response.value().body, "diagnostics");
        bbt_co_await ExpectCleared(RelationKind::HttpServerAttempt);
        bbt_co_await ExpectCleared(RelationKind::HttpPoolBorrow);
        BOOST_CHECK(client.value()->Close());
        BOOST_CHECK(bbt_co_await server.value()->Shutdown(Clock::now() + kDeadline));
    });
    const auto [attempts, borrows] = gate->Observe(RelationKind::HttpServerAttempt, RelationKind::HttpPoolBorrow);
    Take(done);
    const auto& attempt = OnlyActive(attempts, RelationKind::HttpServerAttempt);
    BOOST_CHECK_NE(attempt.local_attempt_id, 0U);
    BOOST_CHECK_NE(attempt.coroutine_id, 0U);
    BOOST_CHECK(OnlyActive(borrows, RelationKind::HttpPoolBorrow).shared_resource);
}
#endif

#ifdef BBT_DIAG_TEST_RPC_NET
BOOST_AUTO_TEST_CASE(diagnostics_rpc_attempt_ids_are_per_call)
{
    namespace rpc = bbt::infra::rpc;
    using bbt::infra::result;
    DisableOnExit cleanup;
    LoopbackHost host;
    const std::array gates{std::make_shared<Gate>(), std::make_shared<Gate>()};
    BOOST_REQUIRE(diag::Enable() == SwitchStatus::Ok);
    auto done = SubmitCo([&host, gates] {
        BOOST_REQUIRE(bbt_co_await host.engine->CoWaitRunning({Clock::now() + kDeadline}));
        auto source = std::make_shared<net::TcpClient>(host.engine);
        rpc::ClientOptions client_options;
        client_options.SetLocalIdentity("diag-caller").SetTrustedNetworkPlaintext(true);
        auto client = rpc::CoRpcClient::Create(source, client_options);
        client_options.SetLocalIdentity("diag-server");
        auto owner = rpc::CoRpcClient::Create(source, client_options);
        BOOST_REQUIRE(client && owner);
        rpc::ServerOptions server_options;
        server_options.SetListenAddress(host.listen);
        auto next = std::make_shared<std::atomic<unsigned>>(0U);
        auto server = rpc::CoRpcServer::Create(
            host.acceptor, owner.value(), [gates, next](rpc::AdmissionItem&& item) {
                const auto index = next->fetch_add(1U, std::memory_order_relaxed);
                if (index >= gates.size() || !item.reply || !item.lease || !(bbt_co_await gates[index]->Pause()))
                    return result<void>::err(bbt::infra::MakeError(bbt::infra::ErrorCode::InternalError, "RPC gate failed"));
                auto response = rpc::Response::FromRequest(item.request);
                response.SetPayload(item.request.Payload());
                auto sent = bbt_co_await item.reply->Complete(std::move(response));
                (void)item.lease->Release();
                return sent;
            }, server_options);
        BOOST_REQUIRE(server && server.value()->Start());
        const auto local = server.value()->LocalAddress();
        BOOST_REQUIRE(local);
        const auto target = "tcp://127.0.0.1:" + std::to_string(local.value().Port());
        for (unsigned i = 0; i < gates.size(); ++i) {
            rpc::Request request("diagnostics", "echo");
            request.SetRequestId("diag-" + std::to_string(i))
                .SetReply(rpc::ReplyMode::Required)
                .SetRequestSchema("request")
                .SetResponseSchema("response")
                .SetPayload({'o', 'k'});
            const auto reply = bbt_co_await client.value()->Call(target, request, {Clock::now() + kDeadline});
            BOOST_REQUIRE_MESSAGE(static_cast<bool>(reply), (reply ? std::string{} : reply.error().message));
            BOOST_CHECK(reply.value().Payload() == request.Payload());
        }
        BOOST_CHECK(bbt_co_await server.value()->Shutdown(Clock::now() + kDeadline));
        BOOST_CHECK(client.value()->Close());
        BOOST_CHECK(owner.value()->Close());
    });
    constexpr auto inbound = RelationKind::RpcInboundAttempt;
    constexpr auto outbound = RelationKind::RpcOutboundCall;
    const auto first = gates[0]->Observe(inbound, outbound);
    const auto second = gates[1]->Observe(inbound, outbound);
    Take(done);
    for (unsigned i = 0; i < first.size(); ++i) {
        const auto kind = i == 0 ? inbound : outbound;
        const auto a = OnlyActive(first[i], kind).local_attempt_id;
        const auto b = OnlyActive(second[i], kind).local_attempt_id;
        BOOST_CHECK_NE(a, 0U);
        BOOST_CHECK_NE(b, 0U);
        BOOST_CHECK_NE(a, b);
    }
}

BOOST_AUTO_TEST_CASE(diagnostics_rpc_framework_inbound_attempt_lifecycle)
{
    using bbt::infra::result;
    DisableOnExit cleanup;
    LoopbackHost host;
    auto probe = std::make_shared<InboundAdmissionProbe>();
    std::array<std::future<void>, 3> callers;
    BOOST_REQUIRE(diag::Enable() == SwitchStatus::Ok);
    auto done = SubmitCo([&host, &callers, probe] {
        BOOST_REQUIRE(bbt_co_await host.engine->CoWaitRunning({Clock::now() + kDeadline}));
        auto source = std::make_shared<net::TcpClient>(host.engine);
        rpc::ClientOptions client_options;
        client_options.SetLocalIdentity("diag-caller").SetTrustedNetworkPlaintext(true);
        auto client = rpc::CoRpcClient::Create(source, client_options);
        client_options.SetLocalIdentity("diag-server");
        auto owner = rpc::CoRpcClient::Create(source, client_options);
        BOOST_REQUIRE(client && owner);
        rpc::ServerOptions server_options;
        server_options.SetListenAddress(host.listen);
        auto server = rpc::CoRpcServer::Create(
            host.acceptor, owner.value(), [probe](rpc::AdmissionItem&& item) {
                if (probe->next >= probe->calls.size()) {
                    return result<void>::err(
                        bbt::infra::MakeError(bbt::infra::ErrorCode::InternalError, "Unexpected RPC admission"));
                }
                auto& slot = probe->calls[probe->next++];
                slot.handling = QueryInboundAttempt(item.local_attempt_id);
                slot.item = std::move(item);
                slot.admitted.Notify();
                return result<void>::ok();
            }, server_options);
        BOOST_REQUIRE(server && server.value()->Start());
        const auto local = server.value()->LocalAddress();
        BOOST_REQUIRE(local);
        const auto target = "tcp://127.0.0.1:" + std::to_string(local.value().Port());

        rpc::Request request("diagnostics", "echo");
        request.SetRequestId("dup-req-42")
            .SetReply(rpc::ReplyMode::Required)
            .SetRequestSchema("request")
            .SetResponseSchema("response")
            .SetPayload({'o', 'k'});
        auto start_call = [&](unsigned index, rpc::Request call) {
            callers[index] = SubmitCo([client = client.value(), target, call = std::move(call), probe, index] {
                auto& slot = probe->calls[index];
                slot.response.emplace(bbt_co_await client->Call(target, call, {Clock::now() + kDeadline}));
                slot.returned.Notify();
            });
        };
        auto take_admission = [probe](unsigned index) {
            auto& slot = probe->calls[index];
            BOOST_REQUIRE(bbt_co_await slot.admitted.Wait({Clock::now() + kDeadline}) == co::WaitStatus::Completed);
            auto item = std::move(slot.item);
            BOOST_REQUIRE(item.reply && item.lease);
            BOOST_REQUIRE_NE(item.local_attempt_id, 0U);
            CheckInboundSnapshot(slot.handling);
            const auto& active = OnlyActive(slot.handling, kInboundAttempt);
            BOOST_CHECK_EQUAL(active.local_attempt_id, item.local_attempt_id);
            BOOST_CHECK(active.phase == RelationPhase::Handling);
            BOOST_CHECK_EQUAL(active.coroutine_id, 0U);
            return item;
        };
        auto wait_for_reply = [probe, &request](unsigned index) {
            auto& slot = probe->calls[index];
            BOOST_REQUIRE(bbt_co_await slot.returned.Wait({Clock::now() + kDeadline}) == co::WaitStatus::Completed);
            const auto& reply = *slot.response;
            BOOST_REQUIRE_MESSAGE(static_cast<bool>(reply), (reply ? std::string{} : reply.error().message));
            BOOST_CHECK(reply.value().Payload() == request.Payload());
        };

        auto abandoned_request = request;
        abandoned_request.SetRequestId("abandoned");
        start_call(0, std::move(abandoned_request));
        const auto abandoned_id = take_admission(0).local_attempt_id;

        start_call(1, request);
        auto reply_first = take_admission(1);
        const auto first_id = reply_first.local_attempt_id;
        BOOST_CHECK_EQUAL(reply_first.request.RequestId(), request.RequestId());
        BOOST_REQUIRE_NE(first_id, abandoned_id);

        /*
         * 下一次 FIFO 回调已开始：worker 已放下上一项的副本。此时仍有另一项活跃，
         * 用已丢弃项的 ID 查询也验证过滤器不会返回该活跃项。
         */
        const auto abandoned = QueryInboundAttempt(abandoned_id);
        CheckInboundSnapshot(abandoned);
        BOOST_CHECK(abandoned.active_relations.empty());

        auto response = rpc::Response::FromRequest(reply_first.request);
        response.SetPayload(reply_first.request.Payload());
        BOOST_REQUIRE(bbt_co_await reply_first.reply->Complete(std::move(response)));
        wait_for_reply(1);
        const auto held = QueryInboundAttempt(first_id);
        CheckInboundSnapshot(held);
        const auto& lease_held = OnlyActive(held, kInboundAttempt);
        BOOST_CHECK_EQUAL(lease_held.local_attempt_id, first_id);
        BOOST_CHECK(lease_held.phase == RelationPhase::LeaseHeld);
        BOOST_CHECK_EQUAL(lease_held.coroutine_id, 0U);
        BOOST_REQUIRE(reply_first.lease->Release());
        CheckInboundCompleted(first_id);

        start_call(2, request);
        auto lease_first = take_admission(2);
        const auto second_id = lease_first.local_attempt_id;
        BOOST_CHECK_EQUAL(lease_first.request.RequestId(), request.RequestId());
        BOOST_REQUIRE_NE(second_id, first_id);
        BOOST_REQUIRE(lease_first.lease->Release());
        const auto unsettled = QueryInboundAttempt(second_id);
        CheckInboundSnapshot(unsettled);
        const auto& replying = OnlyActive(unsettled, kInboundAttempt);
        BOOST_CHECK_EQUAL(replying.local_attempt_id, second_id);
        BOOST_CHECK(replying.phase == RelationPhase::Replying);
        BOOST_CHECK(replying.caller_exited);
        response = rpc::Response::FromRequest(lease_first.request);
        response.SetPayload(lease_first.request.Payload());
        BOOST_REQUIRE(bbt_co_await lease_first.reply->Complete(std::move(response)));
        wait_for_reply(2);
        CheckInboundCompleted(second_id);
        const auto completed_late = QueryInboundAttempt(second_id);
        BOOST_REQUIRE_EQUAL(completed_late.recent_events.size(), 1U);
        BOOST_CHECK(completed_late.recent_events.front().caller_exited);

        BOOST_CHECK(server.value()->Close());
        auto& dropped = probe->calls[0];
        BOOST_REQUIRE(bbt_co_await dropped.returned.Wait({Clock::now() + kDeadline}) == co::WaitStatus::Completed);
        BOOST_CHECK(!*dropped.response);
        BOOST_CHECK(client.value()->Close());
        BOOST_CHECK(owner.value()->Close());
    });
    if (done.wait_for(2 * kDeadline) != std::future_status::ready)
        std::terminate();
    for (auto& caller : callers) {
        if (caller.valid())
            Take(caller);
    }
    Take(done);
}
#endif

#ifdef BBT_DIAG_TEST_CONFIG
BOOST_AUTO_TEST_CASE(diagnostics_watch_relation_clears_after_delivery)
{
    namespace config = bbt::infra::config;
    DisableOnExit cleanup;
    auto gate = std::make_shared<Gate>();
    BOOST_REQUIRE(diag::Enable() == SwitchStatus::Ok);
    auto done = SubmitCo([gate] {
        auto source = std::make_shared<config::MemorySource>("diagnostics", "watch");
        source->Set(config::Value::FromMap({{"value", "initial"}}));
        auto watcher = config::Watcher::Create(source, [gate](const config::WatchEvent&) {
            (void)(bbt_co_await gate->Pause());
        }, {1h, true});
        BOOST_REQUIRE(watcher);
        BOOST_REQUIRE(bbt_co_await gate->finished.Wait({Clock::now() + kDeadline}) == co::WaitStatus::Completed);
        BOOST_REQUIRE(bbt_co_await watcher.value()->Shutdown(Clock::now() + kDeadline));
        bbt_co_await ExpectCleared(RelationKind::ConfigWatchPoll);
    });
    const auto [poll] = gate->Observe(RelationKind::ConfigWatchPoll);
    Take(done);
    BOOST_REQUIRE(poll.status == SwitchStatus::Ok);
    BOOST_CHECK(std::any_of(poll.active_relations.begin(), poll.active_relations.end(), [](const auto& relation) {
        return relation.kind == RelationKind::ConfigWatchPoll && relation.phase == RelationPhase::Handling;
    }));
}
#endif
#endif
