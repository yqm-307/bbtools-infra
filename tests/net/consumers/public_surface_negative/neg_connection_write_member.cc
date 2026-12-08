/**
 * expect-error: Write
 */
#include <bbt/infra/net/TcpConnectionHandle.hpp>

void Probe(bbt::infra::net::TcpConnectionHandle& conn)
{
    (void)conn.Write("x");
}
