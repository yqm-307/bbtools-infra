/**
 * expect-error: ObserveClosed
 */
#include <bbt/infra/net/IConnection.hpp>

void Probe(bbt::infra::net::IConnection& target)
{
    (void)target.ObserveClosed();
}
