/* Included by Test_redis_net_contract.cc for controlled wire-level protocol tests. */
constexpr std::string_view kHello3 = "%2\r\n+server\r\n+redis\r\n$5\r\nproto\r\n:3\r\n";

RedisHandshake Resp3Handshake()
{
    RedisHandshake handshake;
    handshake.protocol = redis::RedisProtocol::Resp3;
    return handshake;
}

void Resp3Values()
{
    using Type = redis::RespValue::Type;
    const std::string binary("a\0b", 3);
    std::atomic<bool> hello_received{false}, allow_hello{false};
    Peer peer([&](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"AUTH", "user", "pass"}));
        CHECK(Peer::Send(fd, "+OK\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"HELLO", "3"}));
        hello_received.store(true);
        CHECK(WaitUntil([&] { return allow_hello.load(); }));
        CHECK(Peer::Send(fd, std::string(kHello3)));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"SELECT", "1"}));
        CHECK(Peer::Send(fd, "+OK\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"VALUES"}));
        CHECK(
            Peer::Send(
                fd,
                "|1\r\n+ttl\r\n:90\r\n%2\r\n+key\r\n~2\r\n#t\r\n,1.25\r\n+key\r\n*5\r\n"
                "|1\r\n+note\r\n#f\r\n(-12345678901234567890123\r\n=7\r\ntxt:"
                    + binary + "\r\n_\r\n$0\r\n\r\n!3\r\n" + binary + "\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        CHECK(Peer::Send(fd, "+PONG\r\n"));
    });
    Host host;
    auto handshake = Resp3Handshake();
    handshake.username = "user";
    handshake.password = "pass";
    handshake.database = 1;
    auto client = MakeHandshake(host, peer.address, handshake);
    auto connecting = host.Submit([&] { return bbt_co_await client->Connect(Until()); });
    CHECK(WaitUntil([&] { return hello_received.load(); }));
    ExpectCode(host.Call([&] { return bbt_co_await client->Connect(Until()); }), ErrorCode::Overloaded);
    ExpectCode(host.Call([&] { return bbt_co_await client->AcquireSession(Until()); }), ErrorCode::Overloaded);
    allow_hello.store(true);
    CHECK(connecting.get());
    auto acquired = host.Call([&] { return bbt_co_await client->AcquireSession(Until()); });
    CHECK(acquired);
    auto session = std::move(acquired).value();
    ExpectCode(
        host.Call([&] { return bbt_co_await session.Execute({"hElLo", "2"}, Until()); }), ErrorCode::InvalidArgument);
    auto result = host.Call([&] { return bbt_co_await session.Execute({"VALUES"}, Until()); });
    CHECK(result);
    auto ping = host.Call([&] { return bbt_co_await session.Execute({"PING"}, Until()); });
    CHECK(ping && ping.value().GetText() == "PONG");
    CHECK(session.Close());
    CHECK(client->Close());
    peer.Join();
    host.Finish();

    const auto& outer = result.value();
    CHECK(outer.GetType() == Type::Attribute);
    CHECK(outer.GetElements().size() == 3);
    CHECK(outer.GetElements()[0].GetText() == "ttl");
    CHECK(outer.GetElements()[1].GetInteger() == 90);
    const auto& map = outer.GetAttributedValue();
    CHECK(map.GetType() == Type::Map);
    const auto& pairs = map.GetElements();
    CHECK(pairs.size() == 4 && pairs[0].GetText() == "key" && pairs[2].GetText() == "key");
    CHECK(pairs[1].GetType() == Type::Set);
    const auto& set = pairs[1].GetElements();
    CHECK(set.size() == 2 && set[0].GetType() == Type::Boolean && set[0].GetBoolean());
    CHECK(set[1].GetType() == Type::Double && set[1].GetDouble() == 1.25 && set[1].GetDoubleText() == "1.25");
    CHECK(pairs[3].GetType() == Type::Array);
    const auto& array = pairs[3].GetElements();
    CHECK(array.size() == 5 && array[0].GetType() == Type::Attribute);
    CHECK(array[0].GetElements()[0].GetText() == "note" && !array[0].GetElements()[1].GetBoolean());
    CHECK(array[0].GetAttributedValue().GetType() == Type::BigNumber);
    CHECK(array[0].GetAttributedValue().GetText() == "-12345678901234567890123");
    CHECK(array[1].GetType() == Type::VerbatimString && array[1].GetVerbatimFormat() == "txt");
    CHECK(array[1].GetVerbatimText() == binary);
    CHECK(array[2].GetType() == Type::Nil && array[3].GetType() == Type::Bulk && array[3].GetText().empty());
    CHECK(array[4].GetType() == Type::BlobError && array[4].GetText() == binary);
}

void Resp3NegotiationFailure()
{
    for (const auto& [wire, expected] :
         {std::pair{"-NOPROTO unsupported\r\n", ErrorCode::RemoteError},
          std::pair{"%1\r\n+proto\r\n:2\r\n", ErrorCode::ProtocolError}}) {
        Peer peer([&](int fd) {
            CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"HELLO", "3"}));
            CHECK(Peer::Send(fd, wire));
            char extra;
            CHECK(::recv(fd, &extra, 1, 0) == 0);
        });
        Host host;
        auto handshake = Resp3Handshake();
        handshake.database = 1;
        auto client = MakeHandshake(host, peer.address, handshake);
        auto result = host.Call([&] { return bbt_co_await client->Connect(Until()); });
        ExpectCode(result, expected);
        CHECK(result.error().request_phase == RequestPhase::ReplyTerminal);
        ExpectCode(host.Call([&] { return bbt_co_await client->AcquireSession(Until()); }), ErrorCode::TransportError);
        CHECK(client->Close());
        peer.Join();
        host.Finish();
    }
}

void Resp3PushInterleaving()
{
    Peer peer([](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"HELLO", "3"}));
        CHECK(Peer::Send(fd, std::string(kHello3) + ">1\r\n+idle\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        CHECK(Peer::Send(fd, ">2\r\n+message\r\n$3\r\nabc\r\n|1\r\n+latency\r\n:1\r\n+PONG\r\n>1\r\n+tail\r\n"));
        constexpr std::string_view batch = "*1\r\n$5\r\nFIRST\r\n*1\r\n$6\r\nSECOND\r\n";
        std::string received(batch.size(), '\0');
        CHECK(::recv(fd, received.data(), received.size(), MSG_WAITALL) == static_cast<ssize_t>(batch.size()));
        CHECK(received == batch);
        CHECK(Peer::Send(fd, "|0\r\n>1\r\n+push\r\n:1\r\n>1\r\n+push\r\n:2\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"LIMIT"}));
        CHECK(Peer::Send(fd, ">65537\r\n"));
        char extra;
        CHECK(::recv(fd, &extra, 1, 0) == 0);
    });
    Host host;
    auto client = MakeHandshake(host, peer.address, Resp3Handshake());
    host.Connect(client);
    CHECK(host.Call([&] { return bbt_co_await client->Ping(Until()); }));
    auto acquired = host.Call([&] { return bbt_co_await client->AcquireSession(Until()); });
    CHECK(acquired);
    auto session = std::move(acquired).value();
    auto pipeline = session.BeginPipeline();
    CHECK(pipeline && pipeline.value().Append({"FIRST"}) && pipeline.value().Append({"SECOND"}));
    auto result = host.Call([&] { return bbt_co_await pipeline.value().Execute(Until()); });
    CHECK(result && !result.value().terminal_error);
    const auto& items = result.value().items;
    CHECK(items.size() == 2 && items[0].reply && items[1].reply);
    CHECK(items[0].reply->GetInteger() == 1 && items[1].reply->GetInteger() == 2);
    using Type = redis::RespValue::Type;
    for (const std::string_view kind : {"idle", "message", "tail", "push", "push"}) {
        auto push = host.Call([&] { return bbt_co_await session.NextPush(Until()); });
        CHECK(push);
        const auto& frame =
            push.value().GetType() == Type::Attribute ? push.value().GetAttributedValue() : push.value();
        CHECK(frame.GetType() == Type::Push && frame.GetElements().front().GetText() == kind);
    }
    auto oversized = host.Call([&] { return bbt_co_await session.Execute({"LIMIT"}, Until()); });
    ExpectCode(oversized, ErrorCode::ProtocolError);
    CHECK(oversized.error().request_phase == RequestPhase::RequestCommitted);
    CHECK(session.GetState() == SessionState::Retired);
    CHECK(client->Close());
    peer.Join();
    host.Finish();
}

void Resp3ParserLimits()
{
    using Type = redis::RespValue::Type;
    const std::string wire = ">2\r\n+msg\r\n$3\r\nabc\r\n";
    redis_detail::Resp3Reader reader;
    for (std::size_t i = 0; i < wire.size(); ++i) {
        reader.Feed(std::string_view(wire).substr(i, 1));
        auto frame = reader.Next();
        CHECK(frame);
        if (i + 1 == wire.size()) {
            CHECK(frame.value() && frame.value()->GetType() == Type::Push);
            CHECK(frame.value()->GetElements()[1].GetText() == "abc");
        } else {
            CHECK(!frame.value() && reader.HasPending());
        }
    }
    CHECK(!reader.HasPending());
    reader.Feed("*2\r\n$" + std::to_string(redis_detail::kMaxArrayBytes) + "\r\n");
    auto frame = reader.Next();
    CHECK(frame && !frame.value());
    reader.Feed(std::string(redis_detail::kMaxArrayBytes, 'x') + "\r\n:42");
    frame = reader.Next();
    CHECK(frame && !frame.value());
    reader.Feed("\r\n");
    frame = reader.Next();
    CHECK(frame && frame.value());
    const auto& bounded = frame.value()->GetElements();
    CHECK(bounded.size() == 2 && bounded[0].GetText().size() == redis_detail::kMaxArrayBytes);
    CHECK(bounded[1].GetInteger() == 42);
    for (const auto& invalid :
         {std::string("%32769\r\n"),
          std::string("$16777217\r\n"),
          std::string("*1\r\n>1\r\n+msg\r\n"),
          std::string("=4\r\ntxt?\r\n"),
          std::string("#x\r\n"),
          std::string("|1\r\n+key\r\n+val\r\n$16777211\r\n")}) {
        redis_detail::Resp3Reader malformed;
        malformed.Feed(invalid);
        ExpectCode(malformed.Next(), ErrorCode::ProtocolError);
    }
    std::string deeply_nested;
    for (std::size_t i = 0; i <= redis_detail::kMaxReplyDepth; ++i) {
        deeply_nested += "|0\r\n";
    }
    redis_detail::Resp3Reader deep;
    deep.Feed(deeply_nested);
    ExpectCode(deep.Next(), ErrorCode::ProtocolError);
}
