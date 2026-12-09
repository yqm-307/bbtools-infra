#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TlsSource.hpp>

#include <new>
#include <stdexcept>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/detail/DialAccess.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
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
        return {gate, {}};
    auto facade = std::make_shared<TcpConnectionHandle>();
    auto result = m_engine->_Dial(address, options, {});
    if (result.error)
        return {result.error, {}};
    *facade = std::move(result.connection);
    return {std::error_code{}, std::move(facade)};
}

PhysicalDialResult TcpClient::ConnectPhysical(
    const Address& address,
    const bbt::coroutine::WaitOptions& options,
    PhysicalDialReservation reservation)
{
    PhysicalDialResult result;
    if (const auto gate = RequireCoroutineContext()) {
        result.error = gate;
        return result;
    }
    try {
        auto facade = std::make_shared<TcpConnectionHandle>();
        auto dial = m_engine->_Dial(address, options, std::move(reservation));
        result.error = dial.error;
        if (result.error)
            return result;
        *facade = std::move(dial.connection);
        result.connection = std::move(facade);
        auto tcp = std::dynamic_pointer_cast<TcpConnectionHandle>(result.connection);
        result.transport = tcp->Raw();
        result.reservation = tcp->Raw()->TakeDialReservation();
    } catch (const std::bad_alloc&) {
        result.error = std::make_error_code(std::errc::not_enough_memory);
        result.connection.reset();
    }
    return result;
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

PhysicalDialResult DialAccess::Connect(
    ISource& source,
    const Address& address,
    const bbt::coroutine::WaitOptions& options,
    const PhysicalDialBudget& budget,
    const std::function<void(const std::shared_ptr<IConnection>&)>& on_tls_transport)
{
    auto* physical = dynamic_cast<IPhysicalDialSource*>(&source);
    if (!physical)
        return {std::make_error_code(std::errc::operation_not_supported), {}, {}, {}};
    try {
        if (on_tls_transport) {
            if (auto* tls = dynamic_cast<TlsSource*>(&source)) {
                return tls->ConnectPhysical(address, options, budget.Reserve(), on_tls_transport);
            }
        }
        return physical->ConnectPhysical(address, options, budget.Reserve());
    } catch (const std::bad_alloc&) {
        return {std::make_error_code(std::errc::not_enough_memory), {}, {}, {}};
    }
}

// clang-format off
}
// clang-format on
