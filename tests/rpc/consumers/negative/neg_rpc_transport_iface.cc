// expect-error: IRpcTransport
#include <bbt/infra/rpc/Client.hpp>

void Probe()
{
    bbt::infra::rpc::IRpcTransport* transport = nullptr;
    (void)transport;
}
