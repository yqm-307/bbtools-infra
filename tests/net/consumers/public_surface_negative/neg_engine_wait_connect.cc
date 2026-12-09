// expect-error: WaitConnect
#include <bbt/infra/net/Engine.hpp>
#include <memory>

void Probe(bbt::infra::net::Engine& engine)
{
    std::shared_ptr<bbt::infra::net::Connection> connection;

    /**
     * 领取步骤不再公开
     */
    (void)engine.WaitConnect(1, connection, {});
}
