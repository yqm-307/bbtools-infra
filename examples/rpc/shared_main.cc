/**
 * 通过共享库公开入口验证 RPC 帧往返和动态端口上的真实会话。
 */
#include "../net/LoopbackHost.hpp"

#include <iostream>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/rpc/rpc.hpp>

namespace rpc = bbt::infra::rpc;
namespace net = bbt::infra::net;
using bbt::infra::ErrorCode;
using bbt::infra::result;
using loopback::Check;
using loopback::Soon;

namespace {
rpc::Request MakeCall(std::string id, std::uint64_t sequence)
{
    rpc::Request request("svc", "Echo");
    request.SetRequestId(std::move(id))
        .SetReply(rpc::ReplyMode::Required)
        .SetTraffic(rpc::TrafficClass::Service)
        .SetOrderingKey("example")
        .SetSequence(sequence)
        .SetRequestSchema("req")
        .SetResponseSchema("resp")
        .SetPayload({1, 2, 3});
    return request;
}

// clang-format off
}
// clang-format on

bbt_co_async int bbtco_main()
{
    auto frame = rpc::ToSessionFrame(MakeCall("wire", 1), rpc::FrameKind::Call, 17, 500);
    const auto encoded = rpc::EncodeSessionFrame(frame.value());
    const auto decoded = rpc::DecodeSessionFrame(encoded.value());
    Check(decoded && decoded.value().request_id == "wire" && decoded.value().session_epoch == 17, "wire roundtrip");
    const auto invalid = rpc::DecodeSessionFrame(std::vector<std::uint8_t>{0x0f});
    Check(!invalid && invalid.error().code == ErrorCode::ProtocolError, "invalid wire must be rejected");

    auto engine = net::Engine::Create(nullptr);
    const auto address = loopback::StartListener(engine);
    auto acceptor = std::make_shared<net::TcpServer>(engine);
    auto source = std::make_shared<net::TcpClient>(engine);
    auto owner = rpc::CoRpcClient::Create(
                     source, rpc::ClientOptions{}.SetLocalIdentity("server").SetTrustedNetworkPlaintext(true))
                     .value();
    auto client = rpc::CoRpcClient::Create(
                      source, rpc::ClientOptions{}.SetLocalIdentity("client").SetTrustedNetworkPlaintext(true))
                      .value();
    auto server = rpc::CoRpcServer::Create(
                      acceptor,
                      owner,
                      [](rpc::AdmissionItem&&) { return result<void>::ok(); },
                      rpc::ServerOptions{}.SetListenAddress(address))
                      .value();
    Check(
        static_cast<bool>(server->RegisterRpc(
            "svc/Echo",
            [weak = std::weak_ptr<rpc::CoRpcClient>(client)](rpc::Request req) {
                if (req.RequestId() == "close") {

                    /* 进入服务端处理函数，才能确认关闭前请求已经提交。 */
                    const auto active = weak.lock();
                    Check(active && active->Close(), "close client after server receives request");
                }
                auto reply = rpc::Response::FromRequest(req);
                reply.SetPayload(req.Payload());
                return result<rpc::Response>::ok(std::move(reply));
            })),
        "register echo");
    Check(static_cast<bool>(server->Start()), "start RPC server");

    const auto target = "tcp://127.0.0.1:" + std::to_string(address.Port());
    const auto call = MakeCall("session", 1);
    const auto reply = bbt_co_await client->Call(target, call, {Soon().deadline});
    Check(
        reply && reply.value().RequestId() == call.RequestId() && reply.value().Payload() == call.Payload(),
        "real RPC session echo");
    const auto closed = bbt_co_await client->Call(target, MakeCall("close", 2), {Soon().deadline});
    Check(
        !closed && closed.error().code == ErrorCode::OutcomeUnknown
            && closed.error().request_phase == bbt::infra::RequestPhase::RequestCommitted,
        "closing a committed call keeps outcome unknown");
    const auto sealed = bbt_co_await client->Call(target, MakeCall("late", 3), {Soon().deadline});
    Check(!sealed && sealed.error().code == ErrorCode::Closed, "post-close call rejected");
    Check(static_cast<bool>(bbt_co_await server->Shutdown(Soon().deadline)), "drain RPC server");
    Check(static_cast<bool>(bbt_co_await owner->Shutdown(Soon().deadline)), "drain server's session owner");
    std::cout << "RPC wire=roundtrip+reject session=echo close=OutcomeUnknown/RequestCommitted then Closed\n";
    return 0;
}

BBTCO_MAIN_WITH_SETUP_HOST_HOOK_AND_OPTIONS(loopback_runtime_options())
