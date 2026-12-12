/**
 * expect-error: AcceptingStopped
 */
#include <bbt/infra/net/IAcceptor.hpp>

void Probe(bbt::infra::net::IAcceptor& target)
{
    (void)target.AcceptingStopped();
}
