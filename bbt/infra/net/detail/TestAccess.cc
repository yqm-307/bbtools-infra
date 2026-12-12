#include <bbt/infra/net/detail/TestAccess.hpp>

#include <cassert>
#include <utility>

#include <bbt/infra/net/detail/ConnectionSocket.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>

/**
 * 内部测试接缝实现：与产品实现同库（bbt_infra_net），但归属 detail 头，
 * 不进公共头自检白名单。CoTestAccess 的屏障定义在 CoInternal.cc，
 * 这里只做声明链接。
 */
namespace bbt::infra::net {

std::shared_ptr<Connection> ConnectionTestAccess::Make(
    std::uint64_t id,
    std::size_t inbound,
    std::size_t outbound,
    std::size_t max_ops,
    std::shared_ptr<TestHooks> hooks)
{
    return std::shared_ptr<Connection>(
        new Connection(id, inbound, outbound, max_ops, {}, std::move(hooks), {}, {}, {}));
}

bool ConnectionTestAccess::OwnerReclaimed(const Connection& connection) noexcept
{
    return connection.Released();
}

ReadResult ConnectionTestAccess::Receive(const std::shared_ptr<Connection>& connection, int fd, std::size_t budget)
{
    return connection->m_receive->Receive(fd, budget);
}

ConnectionTestAccess::Observation ConnectionTestAccess::Inspect(const std::shared_ptr<Connection>& connection)
{
    if (!connection)
        return {};
    return {
        reinterpret_cast<std::uintptr_t>(connection.get()),
        connection->ReadableBytes(),
        connection->m_receive->AccessGeneration(),
        connection->m_close_requested.load(),
        connection->CanAcceptWrite(1)};
}

bool ConnectionTestAccess::ExerciseReadContention(
    const std::shared_ptr<Connection>& connection,
    const std::function<void()>& during)
{
    return connection && connection->m_receive->ExerciseReadContentionForTest(during);
}

Buffer BufferTestAccess::Make(std::shared_ptr<void> backing, std::vector<BufferSegment> segments)
{
    return Buffer(std::move(backing), std::move(segments));
}

// clang-format off
}
// clang-format on
