/**
 * expect-error: no matching function for call to
 */
#include <bbt/infra/net/Connection.hpp>

void Probe()
{

    /* Connection 实体没有公共构造：只能经 Engine 交付或仓内 TestAccess 夹具取得。 */
    bbt::infra::net::Connection conn;
    (void)conn;
}
