// expect-error: IRpcInboundTransport
#include <bbt/infra/rpc/Server.hpp>

void Probe()
{
    bbt::infra::rpc::IRpcInboundTransport* inbound = nullptr;
    (void)inbound;
}
