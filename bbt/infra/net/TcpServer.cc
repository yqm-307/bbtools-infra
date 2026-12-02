#include <bbt/infra/net/TcpServer.hpp>

#include <stdexcept>
#include <utility>

#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/detail/EngineState.hpp>

namespace bbt::infra::net {

TcpServer::TcpServer(std::shared_ptr<Engine> engine)
    : m_engine(std::move(engine))
{
    if (!m_engine)
        throw std::invalid_argument("TcpServer requires an Engine");
}

std::error_code TcpServer::EnableAcceptHandoff(std::size_t capacity)
{
    return m_engine->EnableAcceptHandoff(capacity);
}

ConnectionResult TcpServer::Accept(const bbt::coroutine::WaitOptions& options)
{
    if (const auto gate = RequireCoroutineContext())
        return {gate, {}, {}};

    /*
     * 不能在摘取队列中的连接后才分配交付视图；此时关闭责任已转移。
     */
    auto connection = std::make_shared<CoTcpConnection>();
    const auto engine = m_engine;
    auto result = engine->CoAccept(options);
    if (result.error)
        return {result.error, {}, std::move(result.reclaim)};
    *connection = std::move(result.connection);
    return {{}, std::move(connection), std::move(result.reclaim)};
}

void TcpServer::StopAccepting() noexcept
{
    m_engine->RequestStopAccepting();
}

std::error_code TcpServer::Close(const CloseOptions& options) noexcept
{
    if (options.mode != CloseMode::Immediate || options.wait_release || options.reason)
        return std::make_error_code(std::errc::invalid_argument);
    StopAccepting();
    return {};
}

bool TcpServer::AcceptingStopped() const noexcept
{
    return m_engine->AcceptingStopped();
}

bool TcpServer::IsRunning() const noexcept
{
    return m_engine->Phase() == EnginePhase::Running;
}

bool TcpServer::IsDeliveryConfigured() const noexcept
{
    return m_engine->m_impl->IsAcceptHandoffConfigured();
}

std::error_code TcpServer::LocalAddresses(std::vector<Address>& out) const
{
    return m_engine->LocalAddresses(out);
}

RoleDomain TcpServer::GetDomain() const noexcept
{
    return RoleDomain(m_engine->m_impl);
}

// clang-format off
}
// clang-format on