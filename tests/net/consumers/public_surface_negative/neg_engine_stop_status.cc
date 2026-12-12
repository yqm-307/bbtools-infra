/**
 * expect-error: AcceptingStopped
 */
#include <bbt/infra/net/Engine.hpp>

void Probe(bbt::infra::net::Engine& target)
{
    (void)target.AcceptingStopped();
}
