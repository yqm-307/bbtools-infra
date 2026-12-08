// expect-error: WaitAccepted
#include <bbt/infra/net/Engine.hpp>
#include <memory>

void Probe(bbt::infra::net::Engine& engine)
{
    std::shared_ptr<bbt::infra::net::Connection> connection;

    /**
     * accept 等待是 CoAccept 内部步骤
     */
    (void)engine.WaitAccepted(connection, {});
}
