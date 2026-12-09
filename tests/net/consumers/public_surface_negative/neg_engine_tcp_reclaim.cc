/**
 * expect-error: no member named
 */
#include <bbt/infra/net/Engine.hpp>

void UseRemovedReceipt(const bbt::infra::net::Engine::TcpResult& result)
{
    (void)result.reclaim;
}
