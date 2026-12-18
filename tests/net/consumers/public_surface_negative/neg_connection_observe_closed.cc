/**
 * expect-error: ObserveClosed
 */
#include <bbt/infra/net/interface/IConnection.hpp>

void Probe(bbt::infra::net::IConnection& target)
{
    (void)target.ObserveClosed();
}
