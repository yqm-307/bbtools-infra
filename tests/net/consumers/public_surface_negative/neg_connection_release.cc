/**
 * expect-error: IsReleased
 */
#include <bbt/infra/net/IConnection.hpp>

void Probe(bbt::infra::net::IConnection& target)
{
    (void)target.IsReleased();
}
