/**
 * Included by Test_redis_net_contract.cc for RESP3 channel subscriptions.
 */

std::shared_ptr<Pool> MakeSubscriptionPool(Host& host, net::Address address, std::size_t waiters = 0)
{
    Pool::PoolOptions options{1, waiters};
    options.handshake = Resp3Handshake();
    auto created = Pool::Create(host.source, address, options);
    CHECK(created);
    auto pool = std::move(created).value();
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
    return pool;
}

void AcceptHello3(int fd)
{
    CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"HELLO", "3"}));
    CHECK(Peer::Send(fd, std::string(kHello3)));
}

void CheckPubSubMessage(const result<redis::RespValue>& result, std::string_view channel, std::string_view payload)
{
    using Type = redis::RespValue::Type;
    CHECK(result);
    auto* value = &result.value();
    if (value->GetType() == Type::Attribute) {
        value = &value->GetAttributedValue();
    }
    CHECK(value->GetType() == Type::Push);
    const auto& parts = value->GetElements();
    CHECK(parts.size() == 3);
    CHECK(parts[0].GetText() == "message" && parts[1].GetText() == channel && parts[2].GetText() == payload);
}

void SubscriptionSettlement()
{
    std::atomic<bool> pending{false}, respond{false}, first_unsub{false}, finish_unsub{false};
    Peer peer([&](int fd) {
        AcceptHello3(fd);
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"SUBSCRIBE", "a", "b"}));
        CHECK(
            Peer::Send(
                fd,
                ">3\r\n+subscribe\r\n+a\r\n:1\r\n>3\r\n+message\r\n+a\r\n+first\r\n"
                "|0\r\n>3\r\n+subscribe\r\n+b\r\n:2\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        CHECK(Peer::Send(fd, "|0\r\n>3\r\n+message\r\n+b\r\n+pending\r\n"));
        pending.store(true);
        CHECK(WaitUntil([&] { return respond.load(); }));
        CHECK(Peer::Send(fd, "+PONG\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"UNSUBSCRIBE", "a", "b"}));
        CHECK(Peer::Send(fd, ">3\r\n+unsubscribe\r\n+a\r\n:1\r\n>3\r\n+message\r\n+b\r\n+last\r\n"));
        first_unsub.store(true);
        CHECK(WaitUntil([&] { return finish_unsub.load(); }));
        CHECK(Peer::Send(fd, ">3\r\n+unsubscribe\r\n+b\r\n:0\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        CHECK(Peer::Send(fd, "+PONG\r\n"));
    });
    Host host;
    auto pool = MakeSubscriptionPool(host, peer.address, 1);
    auto session = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(session);
    ExpectLogicError([&] { (void)bbt_co_await std::move(session.value()).Subscribe({"rejected"}, Until()); });
    CHECK(session.value().GetState() == SessionState::Leased);

    /* Pipeline retains the lease but cannot use it once Subscribe takes ownership. */
    auto pipeline = session.value().BeginPipeline();
    CHECK(pipeline);
    CHECK(pipeline.value().Append({"ECHO", "not subscribed work"}));
    auto sub = host.Call([&] { return bbt_co_await std::move(session.value()).Subscribe({"a", "b"}, Until()); });
    CHECK(sub);
    ExpectCode(host.Call([&] { return bbt_co_await session.value().NextPush(Until()); }), ErrorCode::Closed);
    ExpectCode(host.Call([&] { return bbt_co_await pipeline.value().Execute(Until()); }), ErrorCode::Overloaded);
    ExpectCode(host.Call([&] { return bbt_co_await sub.value().Execute({"sUbScRiBe", "c"}, Until()); }),
        ErrorCode::InvalidArgument);
    CheckPubSubMessage(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), "a", "first");
    auto ping = host.Submit([&] { return bbt_co_await sub.value().Execute({"PING"}, Until()); });
    CHECK(WaitUntil([&] { return pending.load(); }));
    ExpectCode(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), ErrorCode::Overloaded);
    respond.store(true);
    auto reply = Get(ping);
    CHECK(reply && reply.value().GetText() == "PONG");
    auto push = host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); });
    CHECK(push && push.value().GetType() == redis::RespValue::Type::Attribute);
    CheckPubSubMessage(push, "b", "pending");

    auto unsub = host.Submit([&] { return bbt_co_await sub.value().Unsubscribe(Until()); });
    CHECK(WaitUntil([&] { return first_unsub.load(); }));
    auto waiter = host.Submit([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(WaitUntil([&] { return PoolAccess::Queued(*pool) == 1; }));
    CHECK(waiter.wait_for(0ms) == std::future_status::timeout);
    CHECK(unsub.wait_for(0ms) == std::future_status::timeout);
    finish_unsub.store(true);
    CHECK(Get(unsub));
    auto next = Get(waiter);
    CHECK(next);
    ExpectCode(host.Call([&] { return bbt_co_await next.value().NextPush(Until(30ms)); }), ErrorCode::TimedOut);
    CheckPubSubMessage(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), "b", "last");
    ExpectCode(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), ErrorCode::Closed);
    CHECK(next.value().Close());
    CHECK(host.Call([&] { return bbt_co_await pool->Ping(Until()); }));
    CHECK(pool->Close());
    peer.Join();
    host.Finish();
}

void SubscriptionFault(std::string_view fault)
{
    std::atomic<bool> entered{false};
    Peer peer([&](int fd) {
        AcceptHello3(fd);
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"SUBSCRIBE", "a"}));
        if (fault == "ack") {
            CHECK(Peer::Send(fd, ">3\r\n+subscribe\r\n+wrong\r\n:1\r\n"));
        } else {
            CHECK(Peer::Send(fd, ">3\r\n+subscribe\r\n+a\r\n:1\r\n"));
            if (fault == "cancel") {
                CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"UNSUBSCRIBE", "a"}));
                entered.store(true);
            } else if (fault == "overflow" || fault == "overflow_after_reply") {
                CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
                std::string burst = fault == "overflow_after_reply" ? "+PONG\r\n" : "";
                for (int i = 0; i < 65; ++i) {
                    burst += ">3\r\n+message\r\n+a\r\n+overflow\r\n";
                }
                CHECK(Peer::Send(fd, burst));
            } else if (fault == "close_pending") {
                CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
                CHECK(Peer::Send(fd, ">3\r\n+message\r\n+a\r\n+queued\r\n"));
                entered.store(true);
            }
        }
        char extra;
        CHECK(::recv(fd, &extra, 1, 0) == 0);
    });
    Host host;
    auto pool = MakeSubscriptionPool(host, peer.address);
    auto session = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(session);
    auto sub = host.Call([&] { return bbt_co_await std::move(session.value()).Subscribe({"a"}, Until()); });
    if (fault == "ack") {
        ExpectCode(sub, ErrorCode::ProtocolError);
        CHECK(sub.error().request_phase == RequestPhase::RequestCommitted);
    } else {
        CHECK(sub);
        if (fault == "cancel") {
            std::promise<bbt::coroutine::detail::Coroutine*> current;
            auto owner = current.get_future();
            auto pending = host.Submit([&] {
                current.set_value(g_bbt_tls_coroutine_co);
                return bbt_co_await sub.value().Unsubscribe(Until());
            });
            auto* task = Get(owner);
            CHECK(WaitUntil([&] { return entered.load(); }));
            task->RequestCancel();
            auto lost = Get(pending);
            CHECK(!lost);
            constexpr auto bytes = sizeof("*2\r\n$11\r\nUNSUBSCRIBE\r\n$1\r\na\r\n") - 1;
            CheckUnknown(lost.error(), "Cancelled", bytes);
            ExpectCode(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), ErrorCode::Closed);
        } else if (fault == "overflow" || fault == "overflow_after_reply") {
            auto lost = host.Call([&] { return bbt_co_await sub.value().Execute({"PING"}, Until()); });
            if (fault == "overflow") {
                CHECK(!lost);
                CheckUnknown(lost.error(), "Overloaded");
            } else {
                CHECK(lost && lost.value().GetText() == "PONG");
            }
            ExpectCode(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), ErrorCode::Overloaded);
        } else if (fault == "cancel_read") {
            std::promise<bbt::coroutine::detail::Coroutine*> current;
            auto owner = current.get_future();
            auto pending = host.Submit([&] {
                current.set_value(g_bbt_tls_coroutine_co);
                return bbt_co_await sub.value().NextPush(Until());
            });
            auto* task = Get(owner);
            ExpectCode(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), ErrorCode::Overloaded);
            task->RequestCancel();
            ExpectCode(Get(pending), ErrorCode::Cancelled);
            ExpectCode(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), ErrorCode::Closed);
        } else if (fault == "close_pending") {
            auto pending = host.Submit([&] { return bbt_co_await sub.value().Execute({"PING"}, Until()); });
            CHECK(WaitUntil([&] { return entered.load(); }));
            CHECK(sub.value().Close());
            auto lost = Get(pending);
            CHECK(!lost);
            CheckUnknown(lost.error(), "Closed");
            ExpectCode(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), ErrorCode::Closed);
        } else {
            CHECK(sub.value().Close());
            ExpectCode(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), ErrorCode::Closed);
        }
    }
    ExpectCode(host.Call([&] { return bbt_co_await pool->Ping(Until()); }), ErrorCode::Overloaded);

    /**
     * The peer observed EOF before pool close, with no replay or unsolicited command bytes.
     */
    peer.Join();
    CHECK(pool->Close());
    host.Finish();
}

void SubscriptionLive()
{
    RealRedis publisher;
    const auto a = publisher.Key("channel-a");
    const auto b = publisher.Key("channel-b") + std::string("\0b", 2);
    const auto other_channel = publisher.Key("other-channel");
    const auto list = publisher.Key("blocking-list");
    const std::string binary("hello\0world", 11);
    Host host;
    auto pool = MakeSubscriptionPool(host, Loopback());
    auto session = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(session);
    auto id = host.Call([&] { return bbt_co_await session.value().Execute({"CLIENT", "ID"}, Until()); });
    CHECK(id && id.value().GetType() == redis::RespValue::Type::Integer);
    auto sub = host.Call([&] { return bbt_co_await std::move(session.value()).Subscribe({a, b}, Until()); });
    CHECK(sub);
    auto other_client = MakeHandshake(host, Loopback(), Resp3Handshake());
    host.Connect(other_client);
    auto other_session = host.Call([&] { return bbt_co_await other_client->AcquireSession(Until()); });
    CHECK(other_session);
    auto other_sub =
        host.Call([&] {
        return bbt_co_await std::move(other_session.value()).Subscribe({other_channel}, Until());
    });
    CHECK(other_sub);
    ExpectCode(host.Call([&] { return bbt_co_await pool->Ping(Until()); }), ErrorCode::Overloaded);
    auto blocking = host.Submit([&] { return bbt_co_await sub.value().Execute({"BLPOP", list, "0"}, Until()); });
    CHECK(WaitUntil([&] {
        auto clients = publisher.Command({"CLIENT", "LIST", "ID", std::to_string(id.value().GetInteger())});
        return clients->type == REDIS_REPLY_STRING
               && std::string_view(clients->str, clients->len).find("cmd=blpop ") != std::string_view::npos;
    }));
    CHECK(blocking.wait_for(0ms) == std::future_status::timeout);
    CHECK(publisher.Command({"PUBLISH", a, binary})->integer == 1);
    CHECK(publisher.Command({"PUBLISH", b, ""})->integer == 1);
    CHECK(publisher.Command({"PUBLISH", other_channel, "isolated"})->integer == 1);
    CHECK(publisher.Command({"LPUSH", list, "released"})->integer == 1);
    auto reply = Get(blocking);
    CHECK(reply && reply.value().GetType() == redis::RespValue::Type::Array);
    const auto& popped = reply.value().GetElements();
    CHECK(popped.size() == 2 && popped[0].GetText() == list && popped[1].GetText() == "released");
    CheckPubSubMessage(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), a, binary);
    CheckPubSubMessage(host.Call([&] { return bbt_co_await sub.value().NextPush(Until()); }), b, "");
    CheckPubSubMessage(host.Call([&] { return bbt_co_await other_sub.value().NextPush(Until()); }),
        other_channel, "isolated");
    ExpectCode(host.Call([&] { return bbt_co_await other_sub.value().NextPush(Until(30ms)); }), ErrorCode::TimedOut);
    ExpectCode(host.Call([&] { return bbt_co_await sub.value().NextPush(Until(30ms)); }), ErrorCode::TimedOut);
    CHECK(host.Call([&] { return bbt_co_await sub.value().Unsubscribe(Until()); }));
    CHECK(publisher.Command({"PUBLISH", a, "after"})->integer == 0);
    CHECK(publisher.Command({"PUBLISH", b, "after"})->integer == 0);
    auto next = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(next);
    auto reused = host.Call([&] { return bbt_co_await next.value().Execute({"CLIENT", "ID"}, Until()); });
    CHECK(reused && reused.value().GetInteger() == id.value().GetInteger());
    CHECK(next.value().Close());
    CHECK(pool->Close());
    CHECK(other_sub.value().Close());
    CHECK(other_client->Close());
    host.Finish();
}
