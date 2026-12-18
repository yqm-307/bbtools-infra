// expect-error: RpcHandler
#include <bbt/infra/common/NetworkTypes.hpp>

void Probe()
{
    bbt::infra::RpcHandler handler;
    (void)handler;
}
