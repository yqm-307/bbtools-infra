// expect-error: RpcAddress
#include <bbt/infra/common/NetworkTypes.hpp>

void Probe()
{
    bbt::infra::RpcAddress address;
    (void)address;
}
