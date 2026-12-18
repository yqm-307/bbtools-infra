// expect-error: RpcEnvelope
#include <bbt/infra/common/NetworkTypes.hpp>

void Probe()
{
    bbt::infra::RpcEnvelope envelope;
    (void)envelope;
}
