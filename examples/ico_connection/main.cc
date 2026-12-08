#include "../LoopbackHost.hpp"

#include <iostream>
#include <bbt/infra/net/Error.hpp>

namespace net = bbt::infra::net;
using loopback::Check;
using loopback::Soon;

int bbtco_main()
{

    /* 纯协程收发：同一代 Engine 既从 handoff 接入，也允许 CoDial 出站。 */
    auto engine = net::Engine::Create(std::shared_ptr<net::RawHandler>{});
    const auto address = loopback::StartListener(engine);
    auto dialed = engine->CoDial(address, Soon());
    Check(!dialed.error && dialed.connection.Valid(), "CoDial");
    auto accepted = engine->CoAccept(Soon());
    Check(!accepted.error && accepted.connection.Valid(), "CoAccept");

    net::IConnection& client = dialed.connection;
    net::IConnection& server = accepted.connection;
    const std::string hello = "hello";
    const auto [sent, send_error] = client.CoWrite(hello, Soon());
    Check(!send_error && sent == hello.size(), "client CoWrite");
    const auto payload = loopback::CoReadBytes(server, hello.size(), Soon());
    Check(payload == hello, "server CoRead");
    const auto [written, write_error] = server.CoWrite(payload, Soon());
    Check(!write_error && written == payload.size(), "server CoWrite");
    Check(loopback::CoReadBytes(client, hello.size(), Soon()) == hello, "client CoRead echo");

    Check(!client.Close(net::ConnectionCloseOptions::WaitClosed(Soon())), "client logical close");
    const auto status = client.Status();
    Check(status.closed && status.write == net::AcceptanceState::Closed && client.IsClosed(), "client closed status");
    const auto [tail, read_error] = server.CoRead(Soon());
    Check(tail.Empty() && read_error == net::NetErrc::Eof, "server peer EOF");
    Check(
        !server.Close(net::ConnectionCloseOptions::WaitClosed(Soon())) && server.Status().closed,
        "server logical close");
    std::cout << "ico_connection dial=ok write_report=ok read_buffer=ok wait_closed=ok status=ok "
                 "server_read=ok server_write=ok server_waitclosed=ok failures=0\n";
    return 0;
}

BBTCO_MAIN_WITH_SETUP_AND_HOST_HOOK()
