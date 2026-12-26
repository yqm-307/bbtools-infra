/**
 * 由 Test_redis_net_contract.cc 在匿名 namespace 内包含：覆盖 #163/#168 独立审查
 * 列出的数据面缺陷，复用本 TU 的真实 Redis 与受控 Peer fixture。
 *
 * 预期来源（不是从当前实现倒推）：
 * - docs/decisions/0027-redis-session-and-raw-execution.md：Session 占用物理连接
 *   期间的 SELECT/AUTH 等连接级上下文只属于该 Session；归还池槽后，下一借用方
 *   不得继承。Pipeline 的每一项各自保留 RequestPhase/transferred_bytes，终态后
 *   不可再执行；Close 只有非等待封口，已提交批次不被中断。
 * - docs/decisions/0027-redis-session-and-raw-execution.md 与
 *   docs/decisions/0028-redis-tls-transport.md：完整命令边界才算提交，
 *   命令未开始写（零字节）时是 NotStarted，写出部分字节时是 Writing。
 * - 本次验收要求（#168 独审）：破坏一问一答的 MONITOR/CLIENT REPLY 必须在整批
 *   落网前拒绝（连同整批零写）；真实 Redis RESP3 验证类型化数据族，受控 RESP3
 *   对端验证 Attribute 投影与保留；PoolOptions 旧聚合用法仍可编译（编译探针见
 *   PoolOptionsLegacyCompile.cc）。
 * - 单槽池只持有一条物理连接：任何连接级上下文泄漏都会先落到下一次普通借用上。
 */
namespace qa_data_plane {

/**
 * RESP 命令编码；池/Pipeline 的编码是公开线协议事实，测试据此计算命令边界。
 */
std::string Encoded(const std::vector<std::string>& args)
{
    std::string encoded = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& arg : args) {
        encoded += "$" + std::to_string(arg.size()) + "\r\n" + arg + "\r\n";
    }
    return encoded;
}

/**
 * Peer::ReadCommand 每次新建 hiredis reader，一条 recv 里的后续命令会被丢弃；
 * Pipeline 一次写出多条命令，对端必须自己累积字节再判定，不能用 ReadCommand 逐条读。
 */
std::string ReadExactly(int fd, const std::vector<std::string>& expected)
{
    std::string seen;
    const auto ready = [&] {
        return std::all_of(expected.begin(), expected.end(), [&](const std::string& one) {
            return seen.find(one) != std::string::npos;
        });
    };
    while (!ready()) {
        char buffer[512];
        const auto count = ::recv(fd, buffer, sizeof(buffer), 0);
        CHECK(count > 0);
        seen.append(buffer, static_cast<std::size_t>(count));
    }
    return seen;
}

/**
 * 单槽池：raw/Pipeline/事务改变 SELECT 后归还，下一普通借用必须仍读 db0。
 * db0 与 db1 对同一 key 存不同值，泄漏时直接表现为读到 db1。
 */
void SessionSelectNoCrossBorrow()
{
    const int port = RequiredPort("BBT_REDIS_PORT");
    RealRedis backend;
    AdminRedis admin(port);
    Host host;
    auto pool = MakePoolWith(host, Loopback(port), 1, 2);
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));

    const auto key = backend.Key("ctx-select");
    ScopedDbKey db1(admin, key, 1);
    CHECK(backend.Command({"SET", key, "db0"})->type == REDIS_REPLY_STATUS);
    CHECK(admin.Command({"SELECT", "1"})->type == REDIS_REPLY_STATUS);
    CHECK(admin.Command({"SET", key, "db1"})->type == REDIS_REPLY_STATUS);
    CHECK(admin.Command({"SELECT", "0"})->type == REDIS_REPLY_STATUS);

    std::vector<std::string> problems;
    const auto read_db0 = [&](const char* stage) {
        auto observed = host.Call([&] { return bbt_co_await pool->Get(key, Until()); });

        /**
         * 槽被退役时契约要求显式 Connect 修复；修复后仍不得读到 db1。
         */
        if (!observed) {
            CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
            observed = host.Call([&] { return bbt_co_await pool->Get(key, Until()); });
        }
        const std::string seen = observed && observed.value() ? *observed.value() : std::string("<missing>");
        const bool ok = observed && observed.value() && seen == "db0";
        std::cout << "session_select stage=" << stage << (ok ? " ok" : " FAIL") << " observed=" << seen << '\n';
        if (!ok) {
            problems.emplace_back(std::string(stage) + ":" + seen);
        }
    };
    read_db0("baseline");

    const auto acquire = [&] {
        auto acquired = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
        CHECK(acquired);
        return std::move(acquired).value();
    };

    {
        auto session = acquire();
        const auto selected = host.Call([&] { return bbt_co_await session.Execute({"SELECT", "1"}, Until()); });
        CHECK(selected && selected.value().GetText() == "OK");
        CHECK(session.Close());
    }
    read_db0("raw_select");

    {
        auto session = acquire();
        auto pipeline = session.BeginPipeline();
        CHECK(pipeline);
        CHECK(pipeline.value().Append({"SELECT", "1"}));
        CHECK(pipeline.value().Append({"PING"}));
        const auto executed = host.Call([&] { return bbt_co_await pipeline.value().Execute(Until()); });
        CHECK(executed);
        CHECK(executed.value().items.size() == 2);
        CHECK(executed.value().items[0].reply && executed.value().items[0].reply->GetText() == "OK");
        CHECK(session.Close());
    }
    read_db0("pipeline_select");

    {
        auto session = acquire();
        auto transaction = session.BeginTransaction();
        CHECK(transaction);
        CHECK(host.Call([&] { return bbt_co_await transaction.value().Multi(Until()); }));
        CHECK(host.Call([&] { return bbt_co_await transaction.value().Queue({"SELECT", "1"}, Until()); }));
        const auto executed = host.Call([&] { return bbt_co_await transaction.value().Exec(Until()); });
        CHECK(executed && executed.value().GetType() == redis::RespValue::Type::Array);
        CHECK(executed.value().GetElements().size() == 1);
        CHECK(executed.value().GetElements()[0].GetText() == "OK");
        CHECK(transaction.value().Close());
        CHECK(session.Close());
    }
    read_db0("transaction_select");

    pool.reset();
    host.Finish();
    db1.Clear();
    backend.Cleanup();
    for (const auto& problem : problems) {
        std::cerr << "session_select_leak=" << problem << '\n';
    }
    CHECK(problems.empty());
    std::cout << "session_select_no_cross_borrow raw=1 pipeline=1 transaction=1\n";
}

/**
 * 单槽池：raw/事务把连接切到本用例唯一 ACL 用户后归还，下一普通借用必须仍是
 * default 身份。判据用 ACL 键域之外的 key 读 nil：仍是 ACL 用户时会 NOPERM。
 */
void SessionAuthNoCrossBorrow()
{
    const int port = RequiredPort("BBT_REDIS_PORT");
    RealRedis backend;
    AdminRedis admin(port);
    Host host;
    auto pool = MakePoolWith(host, Loopback(port), 1, 2);
    CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));

    const std::string outside = "bbt-redis-qa-outside:" + std::to_string(getpid());
    std::vector<std::string> problems;
    const auto read_default_identity = [&](const char* stage) {
        auto observed = host.Call([&] { return bbt_co_await pool->Get(outside, Until()); });
        if (!observed) {
            CHECK(host.Call([&] { return bbt_co_await pool->Connect(Until()); }));
            observed = host.Call([&] { return bbt_co_await pool->Get(outside, Until()); });
        }
        const std::string detail =
            observed ? (observed.value() ? *observed.value() : std::string("nil")) : observed.error().message;
        const bool ok = observed && !observed.value();
        std::cout << "session_auth stage=" << stage << (ok ? " ok" : " FAIL") << " detail=" << detail << '\n';
        if (!ok) {
            problems.emplace_back(std::string(stage) + ":" + detail);
        }
    };
    read_default_identity("baseline");

    const auto acquire = [&] {
        auto acquired = host.Call([&] { return bbt_co_await pool->AcquireSession(Until()); });
        CHECK(acquired);
        return std::move(acquired).value();
    };

    ScopedAclUser acl(admin, backend.Prefix(), {"+@connection", "+@transaction", "+get", "+set"});
    {
        auto session = acquire();
        const auto authed =
            host.Call([&] { return bbt_co_await session.Execute({"AUTH", acl.user(), acl.password()}, Until()); });
        CHECK(authed && authed.value().GetText() == "OK");
        CHECK(session.Close());
    }
    read_default_identity("raw_auth");

    {
        auto session = acquire();
        auto transaction = session.BeginTransaction();
        CHECK(transaction);
        CHECK(host.Call([&] { return bbt_co_await transaction.value().Multi(Until()); }));
        CHECK(host.Call(
            [&] { return bbt_co_await transaction.value().Queue({"AUTH", acl.user(), acl.password()}, Until()); }));
        const auto executed = host.Call([&] { return bbt_co_await transaction.value().Exec(Until()); });
        CHECK(executed && executed.value().GetType() == redis::RespValue::Type::Array);
        CHECK(executed.value().GetElements().size() == 1);
        CHECK(executed.value().GetElements()[0].GetText() == "OK");
        CHECK(transaction.value().Close());
        CHECK(session.Close());
    }
    read_default_identity("transaction_auth");

    {
        auto session = acquire();
        auto pipeline = session.BeginPipeline();
        CHECK(pipeline);
        CHECK(pipeline.value().Append({"AUTH", acl.user(), acl.password()}));
        CHECK(pipeline.value().Append({"PING"}));
        const auto executed = host.Call([&] { return bbt_co_await pipeline.value().Execute(Until()); });
        CHECK(executed && executed.value().items.size() == 2);
        CHECK(executed.value().items[0].reply && executed.value().items[0].reply->GetText() == "OK");
        CHECK(session.Close());
    }
    read_default_identity("pipeline_auth");

    acl.Clear();
    pool.reset();
    host.Finish();
    backend.Cleanup();
    for (const auto& problem : problems) {
        std::cerr << "session_auth_leak=" << problem << '\n';
    }
    CHECK(problems.empty());
    std::cout << "session_auth_no_cross_borrow raw=1 transaction=1 pipeline=1\n";
}

/**
 * 破坏一问一答的 MONITOR/CLIENT REPLY 出现在 Pipeline 中时必须整批拒绝且零写：
 * 拒绝在写前发生，线路先保持静默 400ms，之后同一 Session 仍按一问一答工作。
 * 批首用 ECHO 而不是 PING，使「错误批次被写出」与「合法正对照」在线路上可区分。
 */
void PipelineFramingBreakZeroWrite()
{
    std::atomic<bool> quiet{false}, quiet_seen{false};
    std::atomic<int> commands{0};
    Peer peer([&](int fd) {
        pollfd pending{fd, POLLIN, 0};
        quiet.store(::poll(&pending, 1, 400) == 0);
        quiet_seen.store(true);
        const auto batch = ReadExactly(fd, {Encoded({"ECHO", "a"}), Encoded({"ECHO", "b"})});
        CHECK(batch == Encoded({"ECHO", "a"}) + Encoded({"ECHO", "b"}));
        commands.store(2);
        CHECK(Peer::Send(fd, "$1\r\na\r\n$1\r\nb\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        commands.fetch_add(1);
        CHECK(Peer::Send(fd, "+PONG\r\n"));
        char byte;
        CHECK(::recv(fd, &byte, 1, 0) == 0);
    });
    Host host;
    auto cli = host.Make(peer.address);
    host.Connect(cli);
    auto acquired = host.Call([&] { return bbt_co_await cli->AcquireSession(Until()); });
    CHECK(acquired);
    auto session = std::move(acquired).value();

    const std::vector<std::vector<std::string>> offenders{
        {"MONITOR"}, {"CLIENT", "REPLY", "OFF"}, {"CLIENT", "REPLY", "SKIP"}};
    for (const auto& offender : offenders) {
        auto pipeline = session.BeginPipeline();
        CHECK(pipeline);
        CHECK(pipeline.value().Append({"ECHO", "framing"}));
        CHECK(pipeline.value().Append(offender));
        CHECK(pipeline.value().Append({"PING"}));
        const auto rejected = host.Call([&] { return bbt_co_await pipeline.value().Execute(Until()); });
        if (rejected) {
            std::cerr << "framing_batch_accepted head=" << offender.front() << '\n';
        }
        ExpectCode(rejected, ErrorCode::InvalidArgument);
        CHECK(session.GetState() == SessionState::Leased);
    }

    /**
     * 对端已确认静默后才允许写正对照，避免「静默窗口」与本轮合法写出竞速。
     */
    CHECK(WaitUntil([&] { return quiet_seen.load(); }, 2s));

    auto pipeline = session.BeginPipeline();
    CHECK(pipeline);
    CHECK(pipeline.value().Append({"ECHO", "a"}));
    CHECK(pipeline.value().Append({"ECHO", "b"}));
    const auto executed = host.Call([&] { return bbt_co_await pipeline.value().Execute(Until()); });
    CHECK(executed && executed.value().items.size() == 2);
    CHECK(executed.value().items[0].reply && executed.value().items[0].reply->GetText() == "a");
    CHECK(executed.value().items[1].reply && executed.value().items[1].reply->GetText() == "b");

    const auto pong = host.Call([&] { return bbt_co_await session.Execute({"PING"}, Until()); });
    CHECK(pong && pong.value().GetText() == "PONG");
    CHECK(session.Close());
    cli.reset();
    peer.Join();
    CHECK(quiet.load());
    CHECK(commands.load() == 3);
    host.Finish();
    std::cout << "pipeline_framing_break offenders=3 zero_write=1 session_usable=1\n";
}

/**
 * 截断写恰在命令边界（第三项零字节）与边界后一字节：前缀项已完整写出→Unknown
 * +RequestCommitted；跨越截断点的项在边界处还是 NotStarted，边界后一字节才是
 * Writing；整体 terminal_error 的 transferred_bytes 必须等于真实写出的字节数。
 * 每项只计入本项编码范围的字节；只有 terminal_error 记录整批累计。
 */
void PipelineTruncatedWriteItems()
{
    const std::vector<std::vector<std::string>> commands{{"PING"}, {"ECHO", "abc"}, {"ECHO", "de"}};
    std::vector<std::size_t> ends;
    std::string batch;
    for (const auto& args : commands) {
        batch += Encoded(args);
        ends.push_back(batch.size());
    }

    std::atomic<int> served{0};
    std::atomic<bool> boundary_exact{false}, beyond_exact{false};
    std::atomic<bool> boundary_closed{false}, beyond_closed{false};
    Peer peer(
        [&](int fd) {
            const auto index = served.fetch_add(1);
            const std::size_t limit = index == 0 ? ends[1] : ends[1] + 1;
            std::string observed;
            while (observed.size() < limit) {
                char buffer[4096];
                const auto count = ::recv(fd, buffer, sizeof(buffer), 0);
                if (count <= 0) {
                    break;
                }
                observed.append(buffer, static_cast<std::size_t>(count));
            }
            const bool exact = observed.size() == limit && observed == batch.substr(0, limit);
            (index == 0 ? boundary_exact : beyond_exact).store(exact);
            char tail[256];
            const auto extra = ::recv(fd, tail, sizeof(tail), 0);
            (index == 0 ? boundary_closed : beyond_closed).store(extra <= 0);
        },
        2);

    const auto run = [&](std::size_t budget, bool boundary) {
        Host host;
        auto cli = host.Make(peer.address);
        host.Connect(cli);
        auto acquired = host.Call([&] { return bbt_co_await cli->AcquireSession(Until()); });
        CHECK(acquired);
        auto session = std::move(acquired).value();
        auto pipeline = session.BeginPipeline();
        CHECK(pipeline);
        for (const auto& args : commands) {
            CHECK(pipeline.value().Append(args));
        }

        const int fd = Access::FirstConnectionFd(*host.engine);
        CHECK(fd >= 0);
        WireGate gate(fd, budget);
        const auto executed = host.Call([&] { return bbt_co_await pipeline.value().Execute(Until(120ms)); });
        CHECK(executed);
        auto& items = executed.value().items;
        CHECK(items.size() == 3);
        const auto& cut = items[2];
        const auto terminal = executed.value().terminal_error
                                  ? std::to_string(executed.value().terminal_error->transferred_bytes)
                                  : std::string("none");
        std::cout << "pipeline_truncated budget=" << budget << " phase=" << static_cast<int>(cut.phase)
                  << " cut_bytes=" << cut.transferred_bytes << " item0_bytes=" << items[0].transferred_bytes
                  << " item1_bytes=" << items[1].transferred_bytes << " terminal_bytes=" << terminal << '\n';

        CHECK(items[0].state == redis::RedisPipelineItem::State::Unknown);
        CHECK(items[0].phase == RequestPhase::RequestCommitted);
        CHECK(items[0].transferred_bytes == ends[0]);
        CHECK(items[1].state == redis::RedisPipelineItem::State::Unknown);
        CHECK(items[1].phase == RequestPhase::RequestCommitted);
        CHECK(items[1].transferred_bytes == ends[1] - ends[0]);

        CHECK(executed.value().terminal_error.has_value());
        CHECK(executed.value().terminal_error->request_phase == RequestPhase::Writing);
        CHECK(executed.value().terminal_error->transferred_bytes == budget);

        const auto expected_state =
            boundary ? redis::RedisPipelineItem::State::NotStarted : redis::RedisPipelineItem::State::Writing;
        CHECK(cut.state == expected_state);
        CHECK(cut.phase == (boundary ? RequestPhase::NotStarted : RequestPhase::Writing));

        CHECK(cut.transferred_bytes == (boundary ? 0u : 1u));

        CHECK(session.Close());
        cli.reset();
        host.Finish();
    };
    run(ends[1], true);
    run(ends[1] + 1, false);
    peer.Join();
    CHECK(boundary_exact.load());
    CHECK(beyond_exact.load());
    CHECK(boundary_closed.load());
    CHECK(beyond_closed.load());
    std::cout << "pipeline_truncated_write_items boundary=" << ends[1] << " boundary_plus_one=" << ends[1] + 1
              << " wire_prefix=1 no_extra_bytes=1\n";
}

/**
 * Pipeline 接纳与关闭：Close 只有非等待形态（无选项可校验），未执行批次被立即
 * 封口丢弃；并发 Execute 只有一个被接纳；执行中的 Append 不得进入已提交批次，
 * Close 也不得中断已接纳批次；终态后 Append/Execute 均拒绝且不产生线路字节。
 */
void PipelineCloseAdmission()
{
    std::atomic<int> received{0};
    std::atomic<bool> release{false};
    std::atomic<bool> no_extra{false};
    std::atomic<bool> probe{false}, probed{false}, early{false};
    Peer peer([&](int fd) {
        CHECK(WaitUntil([&] { return probe.load(); }));
        pollfd readable{fd, POLLIN, 0};
        early.store(::poll(&readable, 1, 0) != 0);
        probed.store(true);
        const auto batch = ReadExactly(fd, {Encoded({"PING"}), Encoded({"ECHO", "x"})});
        CHECK(batch == Encoded({"PING"}) + Encoded({"ECHO", "x"}));
        received.store(2);
        CHECK(WaitUntil([&] { return release.load(); }));
        CHECK(Peer::Send(fd, "+PONG\r\n$1\r\nx\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        CHECK(Peer::Send(fd, "+PONG\r\n"));
        char tail[256];
        const auto extra = ::recv(fd, tail, sizeof(tail), 0);
        no_extra.store(extra == 0);
    });
    Host host;
    auto cli = host.Make(peer.address);
    host.Connect(cli);
    auto acquired = host.Call([&] { return bbt_co_await cli->AcquireSession(Until()); });
    CHECK(acquired);
    auto session = std::move(acquired).value();

    /*
     * 未执行的 Pipeline：Close 立即封口并丢弃整批，可重复调用；之后
     * Append/Execute 都被拒绝，且不会产生任何线路字节。
     */
    auto open = session.BeginPipeline();
    CHECK(open);
    CHECK(open.value().Append({"ECHO", "discarded"}));
    CHECK(open.value().Close());
    CHECK(open.value().Close());
    CHECK(!open.value().Append({"PING"}));
    ExpectCode(host.Call([&] { return bbt_co_await open.value().Execute(Until()); }), ErrorCode::Closed);

    /*
     * 执行中的批次：并发 Execute 只接纳一个；Append 不进已提交批次；
     * 已提交批次的 Close 不中断在途执行，且可重复调用。
     */
    auto busy = session.BeginPipeline();
    CHECK(busy);
    CHECK(busy.value().Append({"PING"}));
    ExpectLogicError([&] { (void)bbt_co_await busy.value().Execute(Until()); });
    CHECK(busy.value().Append({"ECHO", "x"}));
    probe.store(true);
    CHECK(WaitUntil([&] { return probed.load(); }));
    CHECK(!early.load());

    auto first = host.Submit([&] { return bbt_co_await busy.value().Execute(Until()); });
    CHECK(WaitUntil([&] { return received.load() == 2; }));
    CHECK(first.wait_for(0ms) == std::future_status::timeout);
    ExpectCode(host.Call([&] { return bbt_co_await busy.value().Execute(Until()); }), ErrorCode::Closed);

    const auto appended = busy.value().Append({"PING"});
    if (appended) {
        std::cerr << "append_while_executing_accepted\n";
    }
    CHECK(!appended);
    CHECK(busy.value().Close());
    CHECK(busy.value().Close());
    release.store(true);

    const auto accepted = Get(first);
    CHECK(accepted && accepted.value().items.size() == 2);
    CHECK(accepted.value().items[0].state == redis::RedisPipelineItem::State::Reply);
    CHECK(accepted.value().items[1].state == redis::RedisPipelineItem::State::Reply);

    CHECK(!busy.value().Append({"PING"}));
    ExpectCode(host.Call([&] { return bbt_co_await busy.value().Execute(Until()); }), ErrorCode::Closed);

    /*
     * 已封口的 open 批次从不写线；对端只在结束时看到 session 的一次 PING，随后 EOF。
     */
    const auto pong = host.Call([&] { return bbt_co_await session.Execute({"PING"}, Until()); });
    CHECK(pong && pong.value().GetText() == "PONG");
    CHECK(session.Close());
    cli.reset();
    peer.Join();
    CHECK(no_extra.load());
    host.Finish();
    std::cout << "pipeline_close_admission unexecuted_discarded=1 accepted_batch_not_interrupted=1 "
                 "terminal_rejects=1 no_extra_bytes=1\n";
}

/**
 * 真实 RESP3：typed 解码 Set、Double、成对数组及单流 Map 后，
 * 同一 Session 仍能一问一答。
 */
void Resp3TypedLive()
{
    const int port = RequiredPort("BBT_REDIS_PORT");
    RealRedis backend;
    const auto set_key = backend.Key("resp3-set");
    const auto sorted = backend.Key("resp3-zset");
    const auto stream = backend.Key("resp3-stream");
    const auto missing = backend.Key("resp3-missing");
    CHECK(backend.Command({"SADD", set_key, "a", "b"})->type == REDIS_REPLY_INTEGER);
    CHECK(backend.Command({"ZADD", sorted, "1.5", "m"})->type == REDIS_REPLY_INTEGER);
    auto added = backend.Command({"XADD", stream, "*", "f", "v"});
    CHECK(added->type == REDIS_REPLY_STRING);
    const std::string id(added->str, static_cast<std::size_t>(added->len));
    CHECK(backend.Command({"XGROUP", "CREATE", stream, "group", "0"})->type == REDIS_REPLY_STATUS);

    Host host;
    auto cli = MakeHandshake(host, Loopback(port), Resp3Handshake());
    host.Connect(cli);
    auto acquired = host.Call([&] { return bbt_co_await cli->AcquireSession(Until()); });
    CHECK(acquired);
    auto session = std::move(acquired).value();
    std::vector<std::string> problems;
    host.Call([&] {
        const auto options = Until();
        const auto record = [&](bool ok, const char* what, std::string detail) {
            std::cout << "resp3_typed " << what << (ok ? " ok" : " FAIL") << " detail=" << detail << '\n';
            if (!ok) {
                problems.emplace_back(what);
            }
        };
        auto members = bbt_co_await session.SMembers(set_key, options);
        std::string seen;
        if (members) {
            auto values = members.value();
            std::sort(values.begin(), values.end());
            for (const auto& value : values) {
                seen += value;
            }
            record(values == std::vector<std::string>({"a", "b"}), "smembers", seen);
        } else {
            record(false, "smembers", members.error().message);
        }
        auto score = bbt_co_await session.ZScore(sorted, "m", options);
        record(score && score.value() && *score.value() == 1.5, "zscore", score ? "1.5" : score.error().message);
        auto absent = bbt_co_await session.ZScore(sorted, "n", options);
        record(absent && !absent.value(), "zscore_nil", absent ? "nil" : absent.error().message);
        auto range = bbt_co_await session.ZRange(sorted, 0, -1, options);
        const bool range_ok =
            range && range.value().size() == 1 && range.value()[0].member == "m" && range.value()[0].score == 1.5;
        record(range_ok, "zrange_withscores", range ? std::to_string(range.value().size()) : range.error().message);
        auto read = bbt_co_await session.XRead(stream, "0", {1, {}}, options);
        const bool read_ok = read && read.value().size() == 1 && read.value()[0].id == id && read.value()[0].fields
                             && *read.value()[0].fields == redis::HashEntries{{"f", "v"}};
        record(read_ok, "xread", read ? std::to_string(read.value().size()) : read.error().message);
        auto group_read = bbt_co_await session.XReadGroup(stream, "group", "consumer", ">", {1, {}}, options);
        const bool group_ok = group_read && group_read.value().size() == 1 && group_read.value()[0].id == id
                              && group_read.value()[0].fields
                              && *group_read.value()[0].fields == redis::HashEntries{{"f", "v"}};
        record(
            group_ok,
            "xreadgroup",
            group_read ? std::to_string(group_read.value().size()) : group_read.error().message);
        auto empty = bbt_co_await session.XRead(missing, "0", {}, options);
        record(empty && empty.value().empty(), "xread_missing", empty ? "0" : empty.error().message);
        auto ping = bbt_co_await session.Execute({"PING"}, options);
        record(ping && ping.value().GetText() == "PONG", "still_usable", ping ? ping.value().GetText() : "-");
        return true;
    });
    CHECK(session.GetState() == SessionState::Leased);
    CHECK(session.Close());
    cli.reset();
    host.Finish();
    backend.Cleanup();
    for (const auto& problem : problems) {
        std::cerr << "resp3_typed_failure=" << problem << '\n';
    }
    CHECK(problems.empty());
}

/**
 * 相同 RESP3 回复上的顶层与元素属性不参与 typed 投影，raw 则保留两层属性。
 * 在同一连接上验证普通投影可继续发命令，尾随 Push 溢出退役后仍返回完整的类型化回复。
 */
void Resp3AttributeProjection()
{
    using Type = redis::RespValue::Type;
    const std::vector<std::string> command{"SMEMBERS", "set"};
    Peer peer([&](int fd) {
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"HELLO", "3"}));
        CHECK(Peer::Send(fd, std::string(kHello3)));
        const std::string wire = "|1\r\n+ttl\r\n:90\r\n~1\r\n|1\r\n+note\r\n#t\r\n$1\r\na\r\n";
        for (int i = 0; i < 2; ++i) {
            CHECK(Peer::ReadCommand(fd) == command);
            CHECK(Peer::Send(fd, wire));
        }
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"PING"}));
        CHECK(Peer::Send(fd, "+PONG\r\n"));
        CHECK(Peer::ReadCommand(fd) == std::vector<std::string>({"HGETALL", "hash"}));
        std::string burst = "|0\r\n%1\r\n$1\r\nf\r\n|0\r\n$1\r\nv\r\n";
        for (int i = 0; i < 65; ++i) {
            burst += ">1\r\n+push\r\n";
        }
        CHECK(Peer::Send(fd, burst));
        char extra;
        CHECK(::recv(fd, &extra, 1, 0) == 0);
    });
    Host host;
    auto cli = MakeHandshake(host, peer.address, Resp3Handshake());
    host.Connect(cli);
    auto acquired = host.Call([&] { return bbt_co_await cli->AcquireSession(Until()); });
    CHECK(acquired);
    auto session = std::move(acquired).value();
    const auto typed = host.Call([&] { return bbt_co_await session.SMembers(command[1], Until()); });
    CHECK(typed && typed.value() == std::vector<std::string>{"a"});

    const auto raw = host.Call([&] { return bbt_co_await session.Execute(command, Until()); });
    CHECK(raw && raw.value().GetType() == Type::Attribute);
    const auto& outer = raw.value().GetElements();
    CHECK(outer.size() == 3 && outer[0].GetText() == "ttl" && outer[1].GetInteger() == 90);
    const auto& set = raw.value().GetAttributedValue();
    CHECK(set.GetType() == Type::Set && set.GetElements().size() == 1);
    const auto& member = set.GetElements()[0];
    CHECK(member.GetType() == Type::Attribute);
    const auto& inner = member.GetElements();
    CHECK(inner.size() == 3 && inner[0].GetText() == "note");
    CHECK(inner[1].GetType() == Type::Boolean && inner[1].GetBoolean());
    const auto& value = member.GetAttributedValue();
    CHECK(value.GetType() == Type::Bulk && value.GetText() == "a");

    const auto ping = host.Call([&] { return bbt_co_await session.Execute({"PING"}, Until()); });
    CHECK(ping && ping.value().GetText() == "PONG");
    CHECK(session.GetState() == SessionState::Leased);
    CHECK(session.Close());
    const auto hash = host.Call([&] { return bbt_co_await cli->HGetAll("hash", Until()); });
    const redis::HashEntries expected{{"f", "v"}};
    CHECK(hash && hash.value() == expected);
    ExpectCode(host.Call([&] { return bbt_co_await cli->Ping(Until()); }), ErrorCode::TransportError);
    cli.reset();
    peer.Join();
    host.Finish();
}

// clang-format off
}
// clang-format on
