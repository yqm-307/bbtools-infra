/**
 * Included by Test_redis_net_contract.cc; shares its real TCP peer fixture.
 */
using SessionState = redis::RedisSession::State;
using SessionAccess = redis::SessionTestAccess;

void RawSessionExecute()
{
    const std::string binary("a\0b\xff", 4);
    Peer peer([&](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"ECHO", binary}));
        CHECK(Peer::Send(fd, std::string("$4\r\na\0b\xff\r\n", 10)));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"BOGUS"}));
        CHECK(Peer::Send(fd, "-ERR arbitrary command\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        CHECK(Peer::Send(fd, "+PONG\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"BROKEN"}));
        CHECK(Peer::Send(fd, "?malformed\r\n"));
        char byte;
        CHECK(::recv(fd, &byte, 1, 0) == 0);
    });
    Host host;
    auto client = host.Make(peer.address);
    host.Connect(client);
    auto acquired = host.Call([&] { return bbt_co_await client->AcquireSession(Until()); });
    CHECK(acquired);
    auto session = std::move(acquired).value();

    auto echo = host.Call([&] { return bbt_co_await session.Execute({"ECHO", binary}, Until()); });
    CHECK(echo && echo.value().GetType() == redis::RespValue::Type::Bulk);
    CHECK(echo.value().GetText() == binary);
    auto server_error = host.Call([&] { return bbt_co_await session.Execute({"BOGUS"}, Until()); });
    CHECK(server_error && server_error.value().GetType() == redis::RespValue::Type::Error);
    CHECK(server_error.value().GetText() == "ERR arbitrary command");
    auto ping = host.Call([&] { return bbt_co_await session.Execute({"PING"}, Until()); });
    CHECK(ping && ping.value().GetType() == redis::RespValue::Type::Status);
    auto malformed = host.Call([&] { return bbt_co_await session.Execute({"BROKEN"}, Until()); });
    ExpectCode(malformed, ErrorCode::ProtocolError);
    CHECK(session.GetState() == SessionState::Retired);
    CHECK(session.Close());
    peer.Join();
    host.Finish();
    std::cout << "raw_session_execute binary=1 arbitrary_reply=1 server_error_value=1 malformed_retired=1\n";
}

void SessionPipelineWire()
{

    /* 线上帧同时用于对端识别命令边界与逐项 transferred_bytes 断言。 */
    const std::string ping_frame = "*1\r\n$4\r\nPING\r\n";
    const std::string bogus_frame = "*1\r\n$5\r\nBOGUS\r\n";
    std::atomic<bool> all_commands_received{false};
    Peer peer([&](int fd) {
        std::string encoded;
        while (encoded.find(ping_frame) == std::string::npos || encoded.find(bogus_frame) == std::string::npos
               || encoded.find(ping_frame, encoded.find(ping_frame) + 1) == std::string::npos) {
            char buffer[256];
            const auto count = ::recv(fd, buffer, sizeof(buffer), 0);
            CHECK(count > 0);
            encoded.append(buffer, static_cast<std::size_t>(count));
        }
        all_commands_received.store(true);
        CHECK(Peer::Send(fd, "+PONG\r\n"));
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        CHECK(Peer::Send(fd, "-ERR middle\r\n"));
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        CHECK(Peer::Send(fd, "+PONG\r\n"));
    });
    Host host;
    auto client = host.Make(peer.address);
    host.Connect(client);
    auto acquired = host.Call([&] { return bbt_co_await client->AcquireSession(Until()); });
    CHECK(acquired);
    auto session = std::move(acquired).value();
    auto pipeline = session.BeginPipeline();
    CHECK(pipeline);
    CHECK(pipeline.value().Append({"PING"}));
    CHECK(pipeline.value().Append({"BOGUS"}));
    CHECK(pipeline.value().Append({"PING"}));
    auto result = host.Call([&] { return bbt_co_await pipeline.value().Execute(Until()); });
    CHECK(result);
    CHECK(result.value().items.size() == 3);
    CHECK(result.value().items[0].state == redis::RedisPipelineItem::State::Reply);
    CHECK(result.value().items[1].state == redis::RedisPipelineItem::State::Error);
    CHECK(result.value().items[1].error.has_value());
    CHECK(result.value().items[2].state == redis::RedisPipelineItem::State::Reply);

    /**
     * 每项按自身编码结算（docs/guides/redis-net.md）；两个 PING 相等源于命令相同，不是共享或累计计数。
     */
    CHECK(result.value().items[0].transferred_bytes == ping_frame.size());
    CHECK(result.value().items[1].transferred_bytes == bogus_frame.size());
    CHECK(result.value().items[2].transferred_bytes == ping_frame.size());
    CHECK(host.engine->CountConnections() == 1);
    CHECK(session.Close());
    CHECK(client->Close());
    peer.Join();
    host.Finish();
}

void SessionSingleLease()
{
    std::atomic<unsigned> received{0}, replies{0};
    Peer peer([&](int fd) {
        for (unsigned step = 1; step <= 3; ++step) {
            CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
            received.store(step);
            CHECK(WaitUntil([&] { return replies.load() >= step; }));
            CHECK(Peer::Send(fd, "+PONG\r\n"));
        }
        char byte;
        CHECK(::recv(fd, &byte, 1, 0) == 0);
    });
    Host host;
    auto client = host.Make(peer.address);
    ExpectCode(host.Call([&] { return bbt_co_await client->AcquireSession(Until()); }), ErrorCode::RuntimeUnavailable);
    host.Connect(client);

    auto ordinary = host.Submit([&] { return bbt_co_await client->Ping(Until()); });
    CHECK(WaitUntil([&] { return received.load() == 1; }));
    ExpectCode(host.Call([&] { return bbt_co_await client->AcquireSession(Until()); }), ErrorCode::Overloaded);
    replies.store(1);
    CHECK(Get(ordinary));

    auto acquired = host.Call([&] { return bbt_co_await client->AcquireSession(Until()); });
    CHECK(acquired);
    auto session = std::move(acquired).value();
    CHECK(acquired.value().Released());
    CHECK(session.GetState() == SessionState::Leased);
    ExpectCode(host.Call([&] { return bbt_co_await client->AcquireSession(Until()); }), ErrorCode::Overloaded);
    ExpectCode(host.Call([&] { return bbt_co_await client->Ping(Until()); }), ErrorCode::Overloaded);
    ExpectCode(host.Call([&] { return bbt_co_await client->Connect(Until()); }), ErrorCode::Overloaded);

    auto active = host.Submit([&] { return bbt_co_await SessionAccess::Ping(session, Until()); });
    CHECK(WaitUntil([&] { return received.load() == 2; }));
    CHECK(session.GetState() == SessionState::Executing);
    ExpectCode(host.Call([&] { return bbt_co_await SessionAccess::Ping(session, Until()); }), ErrorCode::Overloaded);
    auto deferred = SessionAccess::Ping(session, Until());
    ExpectCode(
        host.Call([&] { return session.Close(bbt::infra::CloseOptions::Graceful(Until(30ms).deadline)); }),
        ErrorCode::TimedOut);
    CHECK(session.GetState() == SessionState::Closing);
    CHECK(!session.Released());
    ExpectCode(host.Call([&] { return bbt_co_await client->Ping(Until()); }), ErrorCode::Overloaded);
    replies.store(2);
    CHECK(Get(active));
    CHECK(session.GetState() == SessionState::Released);

    auto next = host.Call([&] { return bbt_co_await client->AcquireSession(Until()); });
    CHECK(next);
    ExpectCode(host.Call([&] { return bbt_co_await std::move(deferred); }), ErrorCode::Closed);
    CHECK(session.Close());
    CHECK(next.value().GetState() == SessionState::Leased);
    replies.store(3);
    CHECK(host.Call([&] { return bbt_co_await SessionAccess::Ping(next.value(), Until()); }));
    CHECK(client->Close());
    CHECK(next.value().GetState() == SessionState::Retired);
    CHECK(next.value().Close());
    ExpectCode(host.Call([&] { return bbt_co_await SessionAccess::Ping(next.value(), Until()); }), ErrorCode::Closed);
    CHECK(host.engine->Phase() == net::EnginePhase::Running);
    peer.Join();
    host.Finish();
}

void SessionPoolHandoff()
{
    Peer peer([](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        CHECK(Peer::Send(fd, "+PONG\r\n"));
        char byte;
        CHECK(::recv(fd, &byte, 1, 0) == 0);
    });
    Host host;
    auto pool = PeerPool(host, peer.address, 1, 2);
    auto first = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(first);
    ExpectCode(host.Call([&] { return bbt_co_await pool->AcquireSession(Until(30ms)); }), ErrorCode::TimedOut);
    CHECK(PoolAccess::Queued(*pool) == 0);
    std::atomic<bbt::coroutine::detail::Coroutine*> cancelling{nullptr};
    auto cancelled = host.Submit([&] {
        cancelling.store(g_bbt_tls_coroutine_co);
        return bbt_co_await pool->AcquireSession(Until());
    });
    CHECK(WaitUntil([&] { return PoolAccess::Queued(*pool) == 1; }));
    cancelling.load()->RequestCancel();
    ExpectCode(Get(cancelled), ErrorCode::Cancelled);
    CHECK(PoolAccess::Queued(*pool) == 0);
    auto second = host.Submit([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(WaitUntil([&] { return PoolAccess::Queued(*pool) == 1; }));
    auto ordinary = host.Submit([&] { return bbt_co_await pool->Ping(Until()); });
    CHECK(WaitUntil([&] { return PoolAccess::Queued(*pool) == 2; }));
    ExpectCode(host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); }), ErrorCode::Overloaded);
    CHECK(first.value().Close());
    auto handed = Get(second);
    CHECK(handed);
    CHECK(first.value().Released());
    CHECK(PoolAccess::Queued(*pool) == 1);
    CHECK(first.value().Close());
    CHECK(PoolAccess::Queued(*pool) == 1);
    CHECK(handed.value().Close());
    CHECK(Get(ordinary));

    auto last = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(last);
    ExpectCode(
        host.Call([&] { return pool->Close(bbt::infra::CloseOptions::Graceful(Until(30ms).deadline)); }),
        ErrorCode::TimedOut);
    CHECK(last.value().GetState() == SessionState::Leased);
    ExpectCode(host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); }), ErrorCode::Closed);
    CHECK(last.value().Close());
    CHECK(host.Call([&] {
        auto options = bbt::infra::CloseOptions::Graceful(Until().deadline);
        options.wait_release = true;
        return pool->Close(options);
    }));
    CHECK(host.engine->Phase() == net::EnginePhase::Running);
    peer.Join();
    host.Finish();
}

void SessionRetireAndRepair()
{
    std::atomic<unsigned> active_peer{0};
    unsigned connections = 0;
    Peer peer(
        [&](int fd) {
            ++connections;
            if (connections == 2) {
                CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
                CHECK(Peer::Send(fd, "+PONG\r\n"));
            }
            CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
            active_peer.store(connections);
            char byte;
            CHECK(::recv(fd, &byte, 1, 0) == 0);
        },
        2);
    Host host;
    auto pool = PeerPool(host, peer.address);
    auto lease = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(lease);
    auto active = host.Submit([&] { return bbt_co_await SessionAccess::Ping(lease.value(), Until()); });
    CHECK(WaitUntil([&] { return active_peer.load() == 1; }));
    auto queued = host.Submit([&] { return bbt_co_await pool->Ping(Until()); });
    CHECK(WaitUntil([&] { return PoolAccess::Queued(*pool) == 1; }));
    ExpectCode(
        host.Call([&] { return lease.value().Close(bbt::infra::CloseOptions::Graceful(Until(30ms).deadline)); }),
        ErrorCode::TimedOut);
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
    CHECK(PoolAccess::Queued(*pool) == 1);
    CHECK(host.engine->CountConnections() == 1);
    CHECK(lease.value().Close());
    auto lost = Get(active);
    CHECK(!lost);
    CheckUnknown(lost.error(), "Closed");
    CHECK(lease.value().GetState() == SessionState::Retired);
    CHECK(PoolAccess::Queued(*pool) == 1);
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
    CHECK(Get(queued));

    auto replacement = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(replacement);
    ExpectCode(host.Call([&] { return bbt_co_await SessionAccess::Ping(lease.value(), Until()); }), ErrorCode::Closed);
    auto pending = host.Submit([&] { return bbt_co_await SessionAccess::Ping(replacement.value(), Until()); });
    CHECK(WaitUntil([&] { return active_peer.load() == 2; }));
    auto rejected = host.Submit([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(WaitUntil([&] { return PoolAccess::Queued(*pool) == 1; }));
    CHECK(pool->Close());
    CHECK(replacement.value().Close());
    auto interrupted = Get(pending);
    CHECK(!interrupted);
    CheckUnknown(interrupted.error(), "Closed");
    ExpectCode(Get(rejected), ErrorCode::Closed);
    CHECK(replacement.value().GetState() == SessionState::Retired);
    CHECK(host.Call([&] {
        auto options = bbt::infra::CloseOptions{};
        options.wait_release = true;
        options.deadline = Until().deadline;
        return pool->Close(options);
    }));
    CHECK(host.engine->Phase() == net::EnginePhase::Running);
    peer.Join();
    host.Finish();
}
