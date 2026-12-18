#include <bbt/infra/net/detail/EngineState.hpp>
#include <bbt/infra/net/detail/Reactor.hpp>
#include <bbt/infra/net/Engine.hpp>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <exception>
#include <functional>
#include <stdexcept>
#include <future>
#include <memory>
#include <mutex>
#include <new>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <unistd.h>

#include <boost/asio/post.hpp>
#include <boost/asio/posix/stream_descriptor.hpp>
#include <boost/asio/steady_timer.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/object/CoObject.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/infra/net/LoadBalancing.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/detail/DriverBinder.hpp>
#include <bbt/infra/net/detail/OptionsNormalize.hpp>
#include <bbt/infra/net/detail/ReactorDriver.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>

namespace bbt::infra::net {
namespace {

/**
 * 计数桶必须活过静态析构期间释放的 Engine。
 */
bbt::infra::detail::LifecycleCounterBucket& EngineLifecycle() noexcept
{
    using Bucket = bbt::infra::detail::LifecycleCounterBucket;
    alignas(Bucket) static unsigned char storage[sizeof(Bucket)];
    static auto* const bucket = ::new (storage) Bucket;
    return *bucket;
}

// clang-format off
}
// clang-format on

/**
 * ---- Engine ----
 */
Engine::Engine(std::shared_ptr<RawHandler> handler) :
    m_impl(std::make_shared<EngineImpl>(std::move(handler)))
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    ,
    m_diag_flag(0)
#endif
{
}

Engine::~Engine()
{

    /**
     * 合法控制域上的最后兜底：Run 因解绑失败保留 Closing 时，析构前再尝试
     * 同代同步解绑 + 冻结收口；成功才释放责任，失败则无 reaper 可再保证。
     */
    (void)FinalizeNative();
    if (m_counted) {
        EngineLifecycle().OnDestroy();
    }
}

void Engine::_CommitCreated()
{
    m_info = bbt::coroutine::CreateObjectInfo("infra.net.Engine", "");
    m_counted = true;
    EngineLifecycle().OnCreate();
}

bbt::coroutine::CoObjectInfo Engine::GetObjectInfo() const noexcept
{
    return m_info;
}

bbt::infra::ObjectLifecycleStats Engine::LifecycleStats() noexcept
{
    return EngineLifecycle().Snapshot();
}

std::error_code Engine::Close() noexcept
{
    return m_impl->Close();
}

void Engine::Shutdown() noexcept
{
    m_impl->Shutdown();
}

EnginePhase Engine::Phase() const noexcept
{
    return m_impl->Phase();
}

EngineStats Engine::Stats() const noexcept
{
    return m_impl->Metrics()->Snapshot(m_impl->Phase());
}

std::error_code Engine::LastError() const
{
    return m_impl->LastError();
}

std::exception_ptr Engine::LastFailure() const
{
    return m_impl->LastFailure();
}

std::error_code Engine::EnableAcceptHandoff(std::size_t capacity)
{
    return m_impl->EnableAcceptHandoff(capacity);
}

std::error_code Engine::Run(const EngineConfig& config)
{
    return m_impl->Run(config);
}

std::error_code Engine::FinalizeNative() noexcept
{
    return m_impl->FinalizeNative();
}

std::error_code Engine::LocalAddresses(std::vector<Address>& out) const
{
    return m_impl->LocalAddresses(out);
}

std::size_t Engine::HandlerErrorCount() const
{
    return m_impl->HandlerErrorCount();
}

std::size_t Engine::CountConnections() const
{
    return m_impl->CountConnections();
}

std::error_code Engine::ReactorOwnerIds(
    std::vector<std::uint64_t>& main_owners,
    std::vector<std::uint64_t>& sub_owners) const
{
    return m_impl->ReactorOwnerIds(main_owners, sub_owners);
}

std::error_code Engine::AsyncConnect(const Address& address, std::uint64_t& out_connect_id)
{

    /**
     * OnConnect 是唯一交付：成功或失败恰一次，operation 等于本次
     * out_connect_id；拒绝路径不改 out_connect_id，也不产生本次回调。
     */
    std::shared_ptr<ConnectOp> op;
    if (auto error = m_impl->StartConnect(address, op, false)) {
        return error;
    }
    out_connect_id = op->Id();
    return {};
}

/**
 * ---- Co 成员入口（docs/decisions/0012-icoconn-member-interface.md）：薄转发到既有私有步骤，不新增第二路径。----
 * 判定优先级依次为门禁、终态、配置。
 * 成员形态返回 TcpResult{error, conn}：失败不交付连接；最终物理回收由宿主等待
 * Run 返回并确认 Phase 为 Stopped。
 */
Engine::TcpResult Engine::CoAccept(const bbt::coroutine::WaitOptions& options)
{
    TcpResult result;

    /**
     * 门禁先于一切状态判定：非法域即使
     * handoff 已有连接也返回 operation_not_permitted。
     */
    if (const auto gate = RequireCoroutineContext()) {
        result.error = gate;
        return result;
    }
    std::shared_ptr<Connection> conn;
    result.error = CoWaitAccepted(conn, options);
    if (!result.error) {

        result.connection = TcpConnectionHandle(std::move(conn));
    }
    return result;
}

Engine::TcpResult Engine::CoDial(const Address& address, const bbt::coroutine::WaitOptions& options)
{
    TcpResult result;

    /**
     * gate 先于提交：非法域不产生拨号副作用。
     */
    if (const auto gate = RequireCoroutineContext()) {
        result.error = gate;
        return result;
    }

    const auto impl = m_impl;
    std::shared_ptr<ConnectOp> op;
    if (const auto error = impl->StartConnect(address, op, true)) {
        result.error = error;
        return result;
    }
    impl->InvokeHook(HookPoint::AfterDialSubmitBeforeAttach);
    std::shared_ptr<Connection> conn;
    result.error = op->Wait(conn, options);
    if (!result.error) {
        result.connection = TcpConnectionHandle(std::move(conn));
    }
    return result;
}

result<void> Engine::CoWaitRunning(const bbt::coroutine::WaitOptions& options)
{
    return m_impl->CoWaitRunning(options);
}

std::error_code Engine::CoWaitAccepted(std::shared_ptr<Connection>& out, const bbt::coroutine::WaitOptions& options)
{
    return m_impl->CoWaitAccepted(out, options);
}

// clang-format off
}
// clang-format on
