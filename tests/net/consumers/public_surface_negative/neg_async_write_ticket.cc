/**
 * expect-error: no member named
 */
#include <bbt/infra/net/TcpConnectionHandle.hpp>

void Probe(bbt::infra::net::TcpConnectionHandle& connection)
{
    auto submission = connection.AsyncWrite("fire");

    /**
     * AsyncWrite 返回接纳错误（std::error_code），不交付等待票。
     */
    (void)submission.Wait({});
}
