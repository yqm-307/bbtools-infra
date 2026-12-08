/**
 * expect-error: Read
 */
#include <bbt/infra/net/TcpConnectionHandle.hpp>

void Probe(bbt::infra::net::TcpConnectionHandle& conn)
{
    (void)conn.Read();
}
