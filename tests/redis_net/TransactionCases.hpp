/**
 * Included by Test_redis_net_contract.cc to reuse its Redis and TCP fixtures.
 */
void TransactionLive(std::string_view scenario)
{
    using Type = redis::RespValue::Type;
    RealRedis backend;
    const auto key = backend.Key("transaction");
    const std::string initial("a\0b", 3);
    CHECK(backend.Command({"SET", key, initial})->type == REDIS_REPLY_STATUS);

    Host host;
    auto pool = PeerPool(host, Loopback());
    auto acquired = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(acquired);
    auto& session = acquired.value();
    auto prepared_pipeline = session.BeginPipeline();
    CHECK(prepared_pipeline && prepared_pipeline.value().Append({"PING"}));
    auto transaction = session.BeginTransaction();
    CHECK(transaction);
    auto& tx = transaction.value();
    ExpectCode(session.BeginTransaction(), ErrorCode::Overloaded);
    ExpectCode(session.BeginPipeline(), ErrorCode::Overloaded);
    ExpectCode(
        host.Call([&] { return bbt_co_await prepared_pipeline.value().Execute(Until()); }), ErrorCode::Overloaded);
    ExpectCode(host.Call([&] { return bbt_co_await session.Execute({"PING"}, Until()); }), ErrorCode::Overloaded);
    ExpectCode(host.Call([&] { return bbt_co_await tx.Exec(Until()); }), ErrorCode::InvalidArgument);

    if (scenario == "watch_abort") {
        CHECK(host.Call([&] { return bbt_co_await tx.Watch({key}, Until()); }));
        CHECK(backend.Command({"SET", key, "outside"})->type == REDIS_REPLY_STATUS);
    }
    CHECK(host.Call([&] { return bbt_co_await tx.Multi(Until()); }));
    ExpectCode(host.Call([&] { return bbt_co_await tx.Queue({"dIsCaRd"}, Until()); }), ErrorCode::InvalidArgument);
    if (scenario == "item_error") {
        CHECK(host.Call([&] { return bbt_co_await tx.Queue({"INCR", key}, Until()); }));
    }
    CHECK(host.Call([&] { return bbt_co_await tx.Queue({"GET", key}, Until()); }));
    CHECK(host.Call([&] { return bbt_co_await tx.Queue({"SET", key, "inside"}, Until()); }));
    if (scenario == "discard") {
        CHECK(host.Call([&] { return bbt_co_await tx.Discard(Until()); }));
    } else {
        const auto result = host.Call([&] { return bbt_co_await tx.Exec(Until()); });
        CHECK(result);
        if (scenario == "watch_abort") {
            CHECK(result.value().GetType() == Type::Nil);
        } else {
            CHECK(result.value().GetType() == Type::Array);
            const auto& items = result.value().GetElements();
            const bool mixed = scenario == "item_error";
            CHECK(items.size() == (mixed ? 3 : 2));
            if (mixed) {
                CHECK(items[0].GetType() == Type::Error);
                CHECK(items[0].GetText().find("not an integer") != std::string::npos);
            }
            CHECK(items[mixed ? 1 : 0].GetType() == Type::Bulk);
            CHECK(items[mixed ? 1 : 0].GetText() == initial);
            CHECK(items.back().GetType() == Type::Status && items.back().GetText() == "OK");
        }
    }
    ExpectCode(host.Call([&] { return bbt_co_await tx.Exec(Until()); }), ErrorCode::Closed);
    auto observed = backend.Command({"GET", key});
    CHECK(observed->type == REDIS_REPLY_STRING);
    const auto expected = scenario == "watch_abort" ? std::string("outside")
                          : scenario == "discard"   ? initial
                                                    : std::string("inside");
    CHECK(std::string(observed->str, observed->len) == expected);

    if (scenario == "item_error") {
        auto rejected = session.BeginTransaction();
        CHECK(rejected);
        CHECK(host.Call([&] { return bbt_co_await rejected.value().Multi(Until()); }));
        const auto queue_error = host.Call([&] { return bbt_co_await rejected.value().Queue({"SET"}, Until()); });
        ExpectCode(queue_error, ErrorCode::RemoteError);
        CHECK(queue_error.error().request_phase == RequestPhase::ReplyTerminal);
        const auto abort = host.Call([&] { return bbt_co_await rejected.value().Exec(Until()); });
        CHECK(abort && abort.value().GetType() == Type::Error);
        CHECK(abort.value().GetText().find("EXECABORT ") == 0);
    }
    CHECK(tx.Close());
    CHECK(session.Close());
    CHECK(session.GetState() == SessionState::Released);
    CHECK(host.Call([&] { return bbt_co_await pool->Ping(Until()); }));
    CHECK(pool->Close());
    host.Finish();
}

void TransactionDirtyLease()
{
    RealRedis backend;
    const auto key = backend.Key("dirty");
    Host host;
    auto pool = PeerPool(host, Loopback());
    for (const auto scenario :
         {std::string_view("watch"),
          std::string_view("multi"),
          std::string_view("raw"),
          std::string_view("pipeline")}) {
        auto acquired = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
        CHECK(acquired);
        auto& session = acquired.value();
        if (scenario == "raw") {
            const auto watching = host.Call([&] { return bbt_co_await session.Execute({"wAtCh", key}, Until()); });
            CHECK(watching && watching.value().GetText() == "OK");
            ExpectCode(session.BeginTransaction(), ErrorCode::Overloaded);
            CHECK(session.Close());
        } else if (scenario == "pipeline") {
            auto pipeline = session.BeginPipeline();
            CHECK(pipeline && pipeline.value().Append({"MULTI"}));
            const auto reply = host.Call([&] { return bbt_co_await pipeline.value().Execute(Until()); });
            CHECK(reply && reply.value().items.at(0).state == redis::RedisPipelineItem::State::Reply);
            CHECK(session.Close());
        } else {
            auto transaction = session.BeginTransaction();
            CHECK(transaction);
            if (scenario == "watch") {
                CHECK(host.Call([&] { return bbt_co_await transaction.value().Watch({key}, Until()); }));
                CHECK(session.Close());
            } else {
                CHECK(host.Call([&] { return bbt_co_await transaction.value().Multi(Until()); }));
                CHECK(
                    host.Call([&] { return bbt_co_await transaction.value().Queue({"SET", key, "never"}, Until()); }));
            }
        }
        CHECK(session.GetState() == SessionState::Retired);
        ExpectCode(host.Call([&] { return bbt_co_await pool->Ping(Until(30ms)); }), ErrorCode::TimedOut);
        CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
        CHECK(host.Call([&] { return bbt_co_await pool->Ping(Until()); }));
    }
    CHECK(backend.Command({"GET", key})->type == REDIS_REPLY_NIL);
    CHECK(pool->Close());
    host.Finish();
}

void TransactionExecLost(std::string_view scenario)
{
    constexpr auto exec_bytes = sizeof("*1\r\n$4\r\nEXEC\r\n") - 1;
    std::atomic<bool> exec_received{false};
    Peer peer([&](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"MULTI"}));
        CHECK(Peer::Send(fd, "+OK\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"INCR", "k"}));
        CHECK(Peer::Send(fd, "+QUEUED\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"EXEC"}));
        exec_received.store(true);
        if (scenario != "disconnect") {
            char byte;
            CHECK(::recv(fd, &byte, 1, 0) == 0);
        }
    });
    Host host;
    auto pool = PeerPool(host, peer.address);
    auto session = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
    CHECK(session);
    auto tx = session.value().BeginTransaction();
    CHECK(tx);
    CHECK(host.Call([&] { return bbt_co_await tx.value().Multi(Until()); }));
    CHECK(host.Call([&] { return bbt_co_await tx.value().Queue({"INCR", "k"}, Until()); }));
    auto before_write = host.Call([&] { return bbt_co_await tx.value().Exec(Until(0ms)); });
    ExpectCode(before_write, ErrorCode::TimedOut);
    CHECK(before_write.error().request_phase == RequestPhase::NotStarted);

    std::atomic<bbt::coroutine::detail::Coroutine*> task{nullptr};
    auto pending = host.Submit([&] {
        task.store(g_bbt_tls_coroutine_co);
        return bbt_co_await tx.value().Exec(Until(scenario == "timeout" ? 500ms : 2s));
    });
    CHECK(WaitUntil([&] { return exec_received.load(); }));
    if (scenario == "cancel") {
        task.load()->RequestCancel();
    } else if (scenario == "close") {
        ExpectCode(host.Call([&] { return bbt_co_await tx.value().Discard(Until()); }), ErrorCode::Overloaded);
        CHECK(tx.value().Close());
    }
    const auto value = Get(pending);
    CHECK(!value);
    CheckUnknown(
        value.error(),
        scenario == "disconnect" ? "TransportError"
        : scenario == "timeout"  ? "TimedOut"
        : scenario == "cancel"   ? "Cancelled"
                                 : "Closed",
        exec_bytes);
    CHECK(session.value().GetState() == SessionState::Retired);
    ExpectCode(host.Call([&] { return bbt_co_await tx.value().Exec(Until()); }), ErrorCode::Closed);
    ExpectCode(host.Call([&] { return bbt_co_await pool->Ping(Until(30ms)); }), ErrorCode::TimedOut);
    CHECK(pool->Close());
    peer.Join();
    host.Finish();
}
