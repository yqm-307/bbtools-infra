/**
 * 会话客户端生命周期；状态与网络责任统一由 session owner 持有。
 */
#include <bbt/infra/rpc/CoRpcClient.hpp>

#include <new>
#include <utility>

#include <bbt/coroutine/object/CoObject.hpp>
#include <bbt/infra/rpc/detail/RpcSessionState.hpp>
#include <bbt/infra/rpc/detail/Session.hpp>

namespace bbt::infra::rpc {

namespace {

/**
 * The bucket outlives client handles released during static teardown.
 */
bbt::infra::detail::LifecycleCounterBucket& ClientLifecycle() noexcept
{
    using Bucket = bbt::infra::detail::LifecycleCounterBucket;
    alignas(Bucket) static unsigned char storage[sizeof(Bucket)];
    static auto* const bucket = ::new (storage) Bucket;
    return *bucket;
}

// clang-format off
}
// clang-format on

RpcInvoker::RpcInvoker(std::weak_ptr<SessionOwnerState> owner) noexcept :
    m_owner(std::move(owner))
{
}

bbt_co_async result<Response> RpcInvoker::Call(
    std::string_view target,
    Request request,
    const CallOptions& options) const
{
    bbt::coroutine::RequireCoroutineContext();
    auto owner = m_owner.lock();
    if (!owner) {
        return result<Response>::err(Err(ErrorCode::Closed, "rpc invoker: client owner released"));
    }
    const auto call_options = options;
    return detail::SessionOwnerCall(owner, std::string(target), std::move(request), call_options);
}

bbt_co_async result<void> RpcInvoker::Send(std::string_view target, Request message, const SendOptions& options) const
{
    bbt::coroutine::RequireCoroutineContext();
    auto owner = m_owner.lock();
    if (!owner) {
        return ErrV(ErrorCode::Closed, "rpc invoker: client owner released");
    }
    const auto call_options = options;
    return detail::SessionOwnerSend(owner, std::string(target), std::move(message), call_options);
}

bool RpcInvoker::Expired() const noexcept
{
    return m_owner.expired();
}

CoRpcClient::CoRpcClient(std::shared_ptr<SessionOwnerState> owner) noexcept :
    m_owner(std::move(owner))
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    ,
    m_diag_flag(0)
#endif
{
}

result<std::shared_ptr<CoRpcClient>> CoRpcClient::Create(std::shared_ptr<net::ISource> source, ClientOptions options)
{
    using R = result<std::shared_ptr<CoRpcClient>>;
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return R::err(Err(ErrorCode::InvalidContext, "rpc client: Create requires coroutine context"));
    }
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
    auto info = bbt::coroutine::CreateObjectInfo("infra.rpc.CoRpcClient", owner->options.LocalIdentity());
    auto client = std::shared_ptr<CoRpcClient>(new CoRpcClient(std::move(owner)));
    client->m_info = std::move(info);
    ClientLifecycle().OnCreate();
    client->m_counted = true;
    return R::ok(std::move(client));
}

bbt_co_async result<Response> CoRpcClient::Call(std::string_view target, Request request, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto owner = m_owner;
    const auto call_options = options;
    return detail::SessionOwnerCall(owner, std::string(target), std::move(request), call_options);
}

bbt_co_async result<void> CoRpcClient::Send(std::string_view target, Request message, const SendOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto owner = m_owner;
    const auto call_options = options;
    return detail::SessionOwnerSend(owner, std::string(target), std::move(message), call_options);
}

std::shared_ptr<SessionHooks> CoRpcClient::Hooks() const noexcept
{
    return m_owner->hooks;
}

RpcInvoker CoRpcClient::Invoker() const noexcept
{
    return RpcInvoker(m_owner);
}

ClientStats CoRpcClient::Stats() const noexcept
{
    return detail::SessionOwnerStats(m_owner);
}

bbt::coroutine::CoObjectInfo CoRpcClient::GetObjectInfo() const noexcept
{
    return m_info;
}

ObjectLifecycleStats CoRpcClient::LifecycleStats() noexcept
{
    return ClientLifecycle().Snapshot();
}

CoRpcClient::~CoRpcClient() noexcept
{
    detail::SessionOwnerSeal(m_owner, SettleCloseReason(std::nullopt, "rpc client: closed by owner"));
    if (m_counted) {
        ClientLifecycle().OnDestroy();
    }
}

bbt_co_async result<void> CoRpcClient::Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason)
{
    const auto owner = m_owner;
    return detail::SessionOwnerShutdown(owner, deadline, reason);
}

result<void> CoRpcClient::Close(std::optional<Error> reason)
{
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return ErrV(ErrorCode::InvalidContext, "rpc client: Close requires coroutine context");
    }
    detail::SessionOwnerSeal(m_owner, SettleCloseReason(reason, "rpc client: closed by owner"));
    return result<void>::ok();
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
