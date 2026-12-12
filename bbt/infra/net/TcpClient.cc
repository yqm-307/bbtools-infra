#include <bbt/infra/net/TcpClient.hpp>

#include <stdexcept>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>

namespace bbt::infra::net {

TcpClient::TcpClient(std::shared_ptr<Engine> engine) :
    m_engine(std::move(engine))
{
    if (!m_engine)
        throw std::invalid_argument("TcpClient requires an Engine");
}

ConnectionResult TcpClient::Connect(const Address& address, const bbt::coroutine::WaitOptions& options)
{
    if (const auto gate = RequireCoroutineContext())
        return {gate, {}};
    auto facade = std::make_shared<TcpConnectionHandle>();
    auto result = m_engine->CoDial(address, options);
    if (result.error)
        return {result.error, {}};
    *facade = std::move(result.connection);
    return {std::error_code{}, std::move(facade)};
}

bool TcpClient::IsRunning() const noexcept
{
    return m_engine->Phase() == EnginePhase::Running;
}

bool TcpClient::IsStopped() const noexcept
{
    return m_engine->Phase() == EnginePhase::Stopped;
}

RoleDomain TcpClient::GetDomain() const noexcept
{
    return RoleDomain(m_engine->m_impl);
}

// clang-format off
}
// clang-format on
