// expect-error: CoRead
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/coroutine/coroutine.hpp>
using namespace bbt::infra::net;

void Probe(Engine& engine, Connection& connection, const Address& address)
{
    std::string out;

    /**
     * 已删除：协程读是 conn.CoRead()
     */
    (void)CoRead(connection, out, {});

    /**
     * 已删除：conn.CoWrite()
     */
    (void)CoWrite(connection, "x", {});

    /**
     * 已删除：engine.CoAccept()
     */
    (void)CoAccept(engine, connection, {});

    /**
     * 已删除：engine.CoDial()
     */
    (void)CoDial(engine, address, connection, {});
}
