/**
 * 会话客户端生命周期；状态与网络责任统一由 session owner 持有。
 */
#include <bbt/infra/rpc/CoRpcClient.hpp>

#include <utility>

#include <bbt/infra/rpc/detail/RpcSessionState.hpp>
#include <bbt/infra/rpc/detail/Session.hpp>

namespace bbt::infra::rpc {

CoRpcClient::CoRpcClient(std::shared_ptr<SessionOwnerState> owner) noexcept
    : m_owner(std::move(owner))
{
}

result<std::shared_ptr<CoRpcClient>> CoRpcClient::Create(std::shared_ptr<net::ISource> source, ClientOptions options)
{
    using R = result<std::shared_ptr<CoRpcClient>>;
    if (!source) {
        return R::err(Err(ErrorCode::InvalidArgument, "source required"));
    }
    if (auto valid = options.Validate(); !valid) {
        return R::err(valid.error());
    }
    if (!options.TrustedNetworkPlaintext()) {
        return R::err(Err(ErrorCode::UnsupportedRoute, "no verifier: trusted-network plaintext required"));
    }
    auto owner = std::make_shared<SessionOwnerState>();
    owner->source = std::move(source);
    owner->options = std::move(options);
    return R::ok(
        bbt::coroutine::MakeCoObject<CoRpcClient>("infra.rpc.CoRpcClient", owner->options.LocalIdentity(), [&] {
            return std::shared_ptr<CoRpcClient>(new CoRpcClient(std::move(owner)));
        }));
}

bbt_co_async(result<Response>) CoRpcClient::Call(std::string_view target, Request request, const CallOptions& options)
{
    return bbt_co_bind(
        [owner = m_owner, target = std::string(target), request = std::move(request), options]() mutable
            -> result<Response> { return detail::SessionOwnerCall(owner, target, std::move(request), options); });
}

bbt_co_async(result<void>) CoRpcClient::Send(std::string_view target, Request message, const SendOptions& options)
{
    return bbt_co_bind(
        [owner = m_owner, target = std::string(target), message = std::move(message), options]() mutable
            -> result<void> { return detail::SessionOwnerSend(owner, target, std::move(message), options); });
}

std::shared_ptr<SessionHooks> CoRpcClient::Hooks() const noexcept
{
    return m_owner->hooks;
}

ClientStats CoRpcClient::Stats() const noexcept
{
    return detail::SessionOwnerStats(m_owner);
}

CoRpcClient::~CoRpcClient() noexcept
{
    detail::SessionOwnerSeal(m_owner, SettleCloseReason(std::nullopt, "rpc client: closed by owner"));
}

bbt_co_async(result<void>) CoRpcClient::Close(const CloseOptions& options)
{
    return bbt_co_bind(
        [owner = m_owner, options]() -> result<void> { return detail::SessionOwnerClose(owner, options); });
}

result<void> CoRpcClient::CloseImmediate(const CloseOptions& options)
{
    auto immediate = CloseOptions::Immediate();
    immediate.reason = options.reason;
    return detail::SessionOwnerClose(m_owner, immediate);
}

bool CoRpcClient::IsClosed() const noexcept
{
    return detail::SessionOwnerSealed(*m_owner);
}

std::optional<Error> CoRpcClient::CloseReason() const noexcept
{
    return detail::SessionOwnerCloseReason(*m_owner);
}

// clang-format off
}
// clang-format on
