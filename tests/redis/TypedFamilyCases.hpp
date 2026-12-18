/**
 * Included by Test_redis_net_contract.cc to reuse its Redis and TCP fixtures.
 */
void TypedFamilyLive()
{
    using Type = redis::RespValue::Type;
    RealRedis backend;
    const std::string bytes("a\0b", 3);
    const auto list = backend.Key("list" + bytes);
    const auto set = backend.Key("set" + bytes);
    const auto sorted = backend.Key("sorted" + bytes);
    const auto bitmap = backend.Key("bitmap" + bytes);
    const auto hll = backend.Key("hll" + bytes);
    const auto merged = backend.Key("merged");
    const auto stream = backend.Key("stream" + bytes);
    const auto missing = backend.Key("missing");
    const auto hash = backend.Key("hash");
    CHECK(backend.Command({"HSET", hash, bytes, bytes})->type == REDIS_REPLY_INTEGER);
    Host host;
    auto cli = host.Make(Loopback());
    host.Connect(cli);
    auto acquired = host.Call([&] { return bbt_co_await cli->AcquireSession(Until()); });
    CHECK(acquired);
    auto& session = acquired.value();
    host.Call([&] {
        const auto options = Until();
        auto wrong_type = [](const auto& reply) {
            ExpectCode(reply, ErrorCode::RemoteError);
            CHECK(reply.error().domain_code == "WRONGTYPE");
            CHECK(reply.error().backend_category == "redis");
            CHECK(reply.error().request_phase == RequestPhase::ReplyTerminal);
        };
        CHECK((bbt_co_await session.LPush(list, {bytes, ""}, options)).value() == 2);
        CHECK((bbt_co_await session.RPush(list, {bytes}, options)).value() == 3);
        CHECK(
            (bbt_co_await session.LRange(list, 0, -1, options)).value()
            == std::vector<std::string>({"", bytes, bytes}));
        CHECK((bbt_co_await session.LPop(list, options)).value() == "");
        CHECK((bbt_co_await session.RPop(list, options)).value() == bytes);
        auto popped = bbt_co_await session.BRPop({list}, 1s, options);
        CHECK(popped.value() == redis::ListPop(list, bytes));
        CHECK(!(bbt_co_await session.BLPop({missing}, 25ms, options)).value());
        CHECK(!(bbt_co_await session.LPop(missing, options)).value());
        wrong_type(bbt_co_await session.LRange(hash, 0, -1, options));

        CHECK((bbt_co_await session.SAdd(set, {bytes, ""}, options)).value() == 2);
        CHECK((bbt_co_await session.SIsMember(set, bytes, options)).value());
        CHECK((bbt_co_await session.SRem(set, {""}, options)).value() == 1);
        CHECK((bbt_co_await session.SMembers(set, options)).value() == std::vector<std::string>{bytes});
        CHECK((bbt_co_await session.SMembers(missing, options)).value().empty());
        wrong_type(bbt_co_await session.SMembers(hash, options));

        const double score = 0.12345678901234567;
        CHECK((bbt_co_await session.ZAdd(sorted, {bytes, score}, options)).value() == 1);
        CHECK((bbt_co_await session.ZScore(sorted, bytes, options)).value() == score);
        CHECK(!(bbt_co_await session.ZScore(missing, bytes, options)).value());
        const auto scored = bbt_co_await session.ZRange(sorted, 0, -1, options);
        CHECK(scored.value().size() == 1 && scored.value()[0].member == bytes && scored.value()[0].score == score);
        CHECK((bbt_co_await session.ZRange(missing, 0, -1, options)).value().empty());
        wrong_type(bbt_co_await session.ZRange(hash, 0, -1, options));

        CHECK(!(bbt_co_await session.SetBit(bitmap, 9, true, options)).value());
        CHECK((bbt_co_await session.GetBit(bitmap, 9, options)).value());
        CHECK((bbt_co_await session.BitCount(bitmap, options)).value() == 1);
        CHECK((bbt_co_await session.BitCount(missing, options)).value() == 0);
        wrong_type(bbt_co_await session.GetBit(hash, 0, options));
        CHECK((bbt_co_await session.PfAdd(hll, {bytes, "", bytes}, options)).value() == 1);
        CHECK((bbt_co_await session.PfCount({hll}, options)).value() == 2);
        CHECK((bbt_co_await session.PfCount({missing}, options)).value() == 0);
        CHECK(bbt_co_await session.PfMerge(merged, {hll}, options));
        CHECK((bbt_co_await session.PfCount({merged}, options)).value() == 2);
        wrong_type(bbt_co_await session.PfCount({hash}, options));

        const redis::HashEntries fields{{"", bytes}, {bytes, ""}, {bytes, bytes}};
        const auto id = (bbt_co_await session.XAdd(stream, "*", fields, options)).value();
        auto ranged = bbt_co_await session.XRange(stream, "-", "+", options);
        CHECK(ranged.value().size() == 1 && ranged.value()[0].id == id && ranged.value()[0].fields == fields);
        CHECK((bbt_co_await session.XRead(stream, "0", {}, options)).value()[0].fields == fields);
        CHECK((bbt_co_await session.XRead(missing, "0", {}, options)).value().empty());
        CHECK((bbt_co_await session.XRead(stream, "$", {1, 25ms}, options)).value().empty());
        CHECK(bbt_co_await session.XGroupCreate(stream, bytes, "0", false, options));
        auto read = bbt_co_await session.XReadGroup(stream, bytes, bytes, ">", {1, {}}, options);
        CHECK(read.value().size() == 1 && read.value()[0].fields == fields);
        CHECK(bbt_co_await session.Execute({"XDEL", stream, id}, options));
        auto pending = bbt_co_await session.XReadGroup(stream, bytes, bytes, "0", {}, options);
        CHECK(pending.value().size() == 1 && pending.value()[0].id == id && !pending.value()[0].fields);
        CHECK((bbt_co_await session.XAck(stream, bytes, {id}, options)).value() == 1);
        wrong_type(bbt_co_await session.XRange(hash, "-", "+", options));

        std::uint64_t cursor = 0;
        bool found = false;
        do {
            auto page = (bbt_co_await session.Scan(cursor, {set, 8}, options)).value();
            cursor = page.cursor;
            found |= std::find(page.items.begin(), page.items.end(), set) != page.items.end();
        } while (cursor != 0);
        CHECK(found);
        const redis::HashEntries pair{{bytes, bytes}};
        CHECK((bbt_co_await session.HScan(hash, 0, {bytes, 8}, options)).value().items == pair);
        std::vector<std::string> scanned;
        do {
            auto page = (bbt_co_await session.SScan(set, cursor, {bytes, 8}, options)).value();
            cursor = page.cursor;
            scanned.insert(scanned.end(), page.items.begin(), page.items.end());
        } while (cursor != 0);
        CHECK(scanned == std::vector<std::string>{bytes});
        auto zpage = (bbt_co_await session.ZScan(sorted, 0, {bytes, 8}, options)).value();
        CHECK(zpage.items.size() == 1 && zpage.items[0].member == bytes && zpage.items[0].score == score);
        CHECK((bbt_co_await session.HScan(missing, 0, {}, options)).value().items.empty());
        wrong_type(bbt_co_await session.SScan(hash, 0, {}, options));

        const std::string script = "return {KEYS[1], ARGV[1], {false, 7, redis.error_reply('ITEM test')}}";
        auto sha = (bbt_co_await session.ScriptLoad(script, options)).value();
        const auto output = bbt_co_await session.EvalSha(sha, {set}, {bytes}, options);
        const auto& items = output.value().GetElements();
        CHECK(items[0].GetText() == set && items[1].GetText() == bytes);
        CHECK(items[2].GetElements()[0].GetType() == Type::Nil);
        CHECK(items[2].GetElements()[1].GetInteger() == 7);
        CHECK(items[2].GetElements()[2].GetType() == Type::Error);
        CHECK((bbt_co_await session.Eval("return false", {}, {}, options)).value().GetType() == Type::Nil);
        const auto no_script = bbt_co_await session.EvalSha(std::string(40, '0'), {}, {}, options);
        ExpectCode(no_script, ErrorCode::RemoteError);
        CHECK(no_script.error().domain_code == "NOSCRIPT");
        wrong_type(bbt_co_await session.Eval("return redis.call('GET', KEYS[1])", {hash}, {}, options));

        const auto suffix = std::to_string(getpid());
        const auto library = "bbt_lib_" + suffix;
        const auto function = "bbt_call_" + suffix;
        const auto source =
            "#!lua name=" + library + "\nredis.register_function('" + function
            + "', function(keys, args) if args[1] then return {keys[1],args[1]} end return redis.call('GET', keys[1]) end)";
        CHECK((bbt_co_await session.FunctionLoad(source, true, options)).value() == library);
        const auto called = bbt_co_await session.FCall(function, {set}, {bytes}, options);
        CHECK(called.value().GetElements()[0].GetText() == set && called.value().GetElements()[1].GetText() == bytes);
        CHECK((bbt_co_await session.FCall(function, {missing}, {}, options)).value().GetType() == Type::Nil);
        wrong_type(bbt_co_await session.FCall(function, {hash}, {}, options));
        CHECK((bbt_co_await session.Execute({"FUNCTION", "DELETE", library}, options)).value().GetText() == "OK");
        const auto absent = bbt_co_await session.FCall(function, {}, {}, options);
        ExpectCode(absent, ErrorCode::RemoteError);
        CHECK((bbt_co_await session.Execute({"PING"}, options)).value().GetText() == "PONG");
    });
    CHECK(session.Close());
    cli.reset();
    host.Finish();
}

void TypedFamilySettlement()
{
    for (const auto& [command, frame] : std::vector<std::pair<std::vector<std::string>, std::string>>{
             {{"ZSCAN", "k", "0"}, "*2\r\n$20\r\n18446744073709551616\r\n*0\r\n"},
             {{"ZSCAN", "k", "0"}, "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$3\r\nnan\r\n"},
             {{"XRANGE", "k", "-", "+"}, "*1\r\n*2\r\n$3\r\n1-0\r\n*1\r\n$1\r\nf\r\n"}}) {
        Peer peer([&](int fd) {
            CHECK(Peer::ReadCommand(fd) == command);
            CHECK(Peer::Send(fd, frame));
            char byte;
            CHECK(::recv(fd, &byte, 1, 0) == 0);
        });
        Host host;
        auto pool = PeerPool(host, peer.address);
        auto acquired = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
        CHECK(acquired);
        auto& session = acquired.value();
        const auto error = host.Call([&] {
            const auto invalid = bbt_co_await session.SAdd("k", {}, Until());
            ExpectCode(invalid, ErrorCode::InvalidArgument);
            const auto expired = bbt_co_await session.SMembers("k", Until(0ms));
            ExpectCode(expired, ErrorCode::TimedOut);
            CHECK(expired.error().request_phase == RequestPhase::NotStarted);
            if (command.front() == "ZSCAN") {
                return (bbt_co_await session.ZScan("k", 0, {}, Until())).error();
            }
            return (bbt_co_await session.XRange("k", "-", "+", Until())).error();
        });
        CHECK(error.code == ErrorCode::ProtocolError && error.request_phase == RequestPhase::ReplyTerminal);
        CHECK(error.transferred_bytes > 0);
        CHECK(session.GetState() == SessionState::Retired);
        ExpectCode(host.Call([&] { return bbt_co_await pool->Ping(Until(30ms)); }), ErrorCode::TimedOut);
        peer.Join();
        CHECK(pool->Close());
        host.Finish();
    }
}

void TypedFamilyBlocking()
{
    std::atomic<bool> received{false};
    Peer peer([&](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"BLPOP", "k", "0.000"}));
        received.store(true);
        char byte;
        CHECK(::recv(fd, &byte, 1, 0) == 0);
    });
    Host host;
    auto pool = PeerPool(host, peer.address);
    auto acquired = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(acquired);
    auto& session = acquired.value();
    auto pending = host.Submit([&] { return bbt_co_await session.BLPop({"k"}, 0ms, Until(500ms)); });
    CHECK(WaitUntil([&] { return received.load(); }));
    CHECK(session.GetState() == SessionState::Executing);
    ExpectCode(host.Call([&] { return bbt_co_await session.LPop("k", Until()); }), ErrorCode::Overloaded);
    ExpectCode(host.Call([&] { return bbt_co_await pool->Ping(Until(50ms)); }), ErrorCode::TimedOut);
    auto lost = Get(pending);
    CHECK(!lost);
    CheckUnknown(lost.error(), "TimedOut", sizeof("*3\r\n$5\r\nBLPOP\r\n$1\r\nk\r\n$5\r\n0.000\r\n") - 1);
    CHECK(session.GetState() == SessionState::Retired);
    peer.Join();
    CHECK(pool->Close());
    host.Finish();
}
