/**
 * expect-error: AcceptingStopped
 */
#include <bbt/infra/net/interface/IAcceptor.hpp>

void Probe(bbt::infra::net::IAcceptor& target)
{
    (void)target.AcceptingStopped();
}
