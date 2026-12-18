/**
 * expect-error: IsReleased
 */
#include <bbt/infra/net/interface/IConnection.hpp>

void Probe(bbt::infra::net::IConnection& target)
{
    (void)target.IsReleased();
}
