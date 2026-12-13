/**
 * 公共头正对照：退役根名称不影响共用装配值或模块内同名入口。
 */
#include <bbt/infra/NetworkTypes.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Router.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/net/NativeSocket.hpp>

#include <type_traits>
#include <utility>

namespace {
using namespace bbt::infra;

[[maybe_unused]] result<void> UseNetworkOptions()
{
    CallOptions call{bbt::coroutine::Deadline::max()};
    ListenAddress addr{"127.0.0.1", 1234};
    IncomingCallContext context{call.deadline, addr.host};
    (void)context;
    const NetworkLimits limits{
        kNetworkLimitsMaxConnections,
        kNetworkLimitsMaxInflight,
        kNetworkLimitsMaxHeaderBytes,
        kNetworkLimitsMaxBodyBytes,
        kNetworkLimitsMaxIncomingTimeout};
    return ValidateNetworkLimits(limits);
}

static_assert(!std::is_same_v<http::Request, http::ClientRequest>);
static_assert(std::is_same_v<decltype(std::declval<net::NativeSocket&>().Receive(nullptr, 0)), net::IoResult>);

[[maybe_unused]] void UseDocument(mongo::Document& document)
{
    document.MutableBytes().clear();
}

[[maybe_unused]] bbt_co_async(result<http::Response>) UseHttp(http::Client& client)
{
    http::ServerHandler handler = [](IncomingCallContext, http::IncomingRequest) -> result<http::Response> {
        return result<http::Response>::ok(http::Response{200, {}, "ok"});
    };
    (void)handler;
    http::ClientRequest request{"GET", "http://127.0.0.1/", {}, {}};
    bbt_co_return bbt_co_await client.Send(request);
}

// clang-format off
}
// clang-format on
