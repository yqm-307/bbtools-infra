/**
 * expect-error: no member named
 */
#include <bbt/infra/net/Connection.hpp>

void Probe(bbt::infra::net::Connection& connection)
{

    /**
     * 实体不再暴露非消费借用视图（ReadView/TcpView 已退役）。
     */
    (void)connection.View();
}
