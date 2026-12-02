#include <bbt/infra/net/TcpClient.hpp>

#include <stdexcept>
#include <utility>

#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>

namespace bbt::infra::net {

TcpClient::TcpClient(std::shared_ptr<Engine> engine)
    : m_engine(std::move(engine))
{
    if (!m_engine)
        throw std::invalid_argument("TcpClient requires an Engine");
}

ConnectionResult TcpClient::Connect(const Address& address, const bbt::coroutine::WaitOptions& options)
{
    if (const auto gate = RequireCoroutineContext())
        return {gate, {}, {}};

    /*
     * 先分配交付视图，避免拨号成功后因类型擦除分配失败而遗失关闭责任。
     */
    auto connection = std::make_shared<CoTcpConnection>();
    const auto engine = m_engine;
    auto result = engine->CoDial(address, options);
    if (result.error)
        return {result.error, {}, std::move(result.reclaim)};
    *connection = std::move(result.connection);
    return {{}, std::move(connection), std::move(result.reclaim)};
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