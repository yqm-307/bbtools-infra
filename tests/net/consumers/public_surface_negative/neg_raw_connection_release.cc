/**
 * expect-error: Released
 */
#include <bbt/infra/net/Connection.hpp>

void Probe(bbt::infra::net::Connection& target)
{
    (void)target.Released();
}
