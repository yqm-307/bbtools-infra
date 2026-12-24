#include "../LoopbackHost.hpp"

#include <iostream>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/NativeSocket.hpp>

namespace net = bbt::infra::net;
namespace sync_co = bbt::co::sync;
using loopback::Check;
using loopback::Soon;

int bbtco_main()
{
    auto engine = net::Engine::Create(std::make_shared<net::RawHandler>());
    const auto address = loopback::StartListener(engine);
    std::error_code error;
    auto client = net::NativeSocket::Open(net::AddressFamily::IPv4, net::SocketType::Stream, error);
    Check(!error, "client open");
    error = client.Connect(address);
    if (error == std::errc::operation_in_progress) {
        sync_co::CombinedWaitOptions wait;
        wait.fd = static_cast<decltype(wait.fd)>(client.Handle());
        wait.want_writeable = true;
        wait.deadline = Soon().deadline;
        Check(sync_co::CoWaiter::Create()->Wait(wait) == sync_co::CombinedWaitStatus::FdWriteable, "connect readiness");
        error = client.PendingError();
    }
    Check(!error, "client connect");
    const std::string hello = "hello";
    const auto sent = client.Send(hello.data(), hello.size());
    Check(!sent.error && sent.bytes == hello.size(), "client send");

    auto accepted = engine->CoAccept(Soon());
    Check(!accepted.error && accepted.connection.Valid(), "CoAccept");
    auto& conn = accepted.connection;
    const auto data = loopback::CoReadBytes(conn, hello.size(), Soon());
    Check(data == hello, "received hello");
    const auto [written, write_error] = conn.CoWrite(data, Soon());
    Check(!write_error && written == data.size(), "server echo");
    const auto deadline = Soon().deadline;
    for (;;) {
        auto [drained, drain_error] = conn.Raw()->TryRead();
        if (drain_error != net::NetErrc::Busy) {
            Check(drain_error == net::NetErrc::WouldBlock && drained.Empty(), "WouldBlock after drain");
            break;
        }
        Check(drained.Empty() && std::chrono::steady_clock::now() < deadline, "read lock busy after drain");
        bbtco_yield;
    }
    Check(!conn.Close(), "server close");

    sync_co::CombinedWaitOptions wait;
    wait.fd = static_cast<decltype(wait.fd)>(client.Handle());
    wait.want_readable = true;
    wait.deadline = Soon().deadline;
    std::string echoed;
    while (echoed.size() < hello.size()) {
        char bytes[64];
        const auto received = client.Receive(bytes, sizeof(bytes));
        if (received.error == std::errc::resource_unavailable_try_again) {
            Check(sync_co::CoWaiter::Create()->Wait(wait) == sync_co::CombinedWaitStatus::FdReadable, "read readiness");
            continue;
        }
        Check(!received.error && received.bytes > 0, "client receive");
        echoed.append(bytes, received.bytes);
    }
    Check(echoed == hello && !client.Close(), "client echo and close");
    std::cout << "co_net_service echo=ok owning_wouldblock_after_drain=ok failures=0\n";
    return 0;
}

BBTCO_MAIN_WITH_SETUP_HOST_HOOK_AND_OPTIONS(loopback_runtime_options())
