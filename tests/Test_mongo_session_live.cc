/**
 * Session / 事务 / Change Stream 的真实 MongoDB 验收（新公共入口，独立于
 * Mongo CRUD live suite）：
 *
 * 环境要求：BBT_TEST_MONGO_URI 指向 replica set 部署（事务与 Change Stream
 * 在 standalone 上不可用；hello 无 setName 时整件打印 "skip:" 退出）。driver
 * 资源包若未启用 crypto 后端（session id 无法生成），session 用例按探测跳过。
 *
 * 覆盖：事务内 session 命令 + commit 确认；abort 后写入不可见；killAllSessions
 * 后 commit 的 TransientTransactionError 原样进 Error.details 与 raw payload。
 * BBT_TEST_MONGO_COMMIT_FAILPOINT=1 在启用测试命令的临时部署上另验
 * UnknownTransactionCommitResult；change
 * event 的 owning 读取、resume token 的 owning 拷贝（句柄关闭后仍可读）、
 * resume_after 续读、无事件有界返回、deadline 取消封口；Close(wait_release)
 * 的 lease 释放。
 */
#define BOOST_TEST_DYN_LINK
#define BOOST_TEST_MAIN
#include <boost/test/included/unit_test.hpp>

#include <chrono>
#include <cstdlib>
#include <unistd.h>
#include <cstring>
#include <memory>
#include <optional>
#include <string>

#include <bbt/core/thread/Lock.hpp>
#include <bbt/coroutine/detail/Define.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>
#include <bbt/coroutine/detail/Scheduler.hpp>
#include <bbt/coroutine/syntax/SyntaxMacro.hpp>

#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/Session.hpp>

using namespace bbt::infra;
using bbt::coroutine::SCHE_START_OPT_SCHE_THREAD;
using mongo::Document;
using mongo::WriteResult;

namespace {

constexpr int kBudgetMs = 30000;

const char* EnvOr(const char* k)
{
    return std::getenv(k);
}

bool LiveEnabled()
{
    const char* a = EnvOr("BBT_TEST_MONGO_URI");
    return a != nullptr && a[0] != '\0';
}

CallOptions Opt(int budget_ms = kBudgetMs)
{
    CallOptions opt;
    opt.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(budget_ms);
    return opt;
}

template <class F> bool RunInCoroutine(F&& f)
{
    bbt::core::thread::CountDownLatch done{1};
    bool succ = false;
    bbtco_noexcept(&succ) [fn = std::forward<F>(f), &done]() mutable {
        fn();
        done.Down();
    };
    if (!succ)
        return false;
    return done.WaitTimeout(kBudgetMs) == 0;
}

mongo::MongoClientOptions LiveCfg()
{
    mongo::MongoClientOptions cfg;
    cfg.uri = EnvOr("BBT_TEST_MONGO_URI");
    cfg.worker_threads = 2;
    cfg.max_queue = 32;
    cfg.server_selection_timeout = std::chrono::milliseconds(10000);
    cfg.connect_timeout = std::chrono::milliseconds(3000);
    cfg.socket_timeout = std::chrono::milliseconds(5000);
    cfg.wait_queue_timeout = std::chrono::milliseconds(3000);
    return cfg;
}

std::shared_ptr<mongo::MongoClient> NewClient()
{
    auto d = mongo::MongoClient::Create(LiveCfg());
    BOOST_REQUIRE(d);
    auto client = std::move(d).value();
    BOOST_REQUIRE(client->Start());
    return client;
}

Document JsonDoc(const char* json)
{
    auto d = Document::FromJson(json);
    BOOST_REQUIRE(d);
    return std::move(d).value();
}

bool HasFieldString(const Document& doc, const char* field, const char* expected)
{
    auto value = doc.Get<std::string>(field);
    return value && value.value() == expected;
}

/**
 * replica set 探测：admin hello 的 setName 只有副本集成员才带。
 */
bool ReplicaSetProbe(const std::shared_ptr<mongo::MongoClient>& client)
{
    std::optional<result<Document>> reply;
    BOOST_REQUIRE(RunInCoroutine([&] {
        auto db = client->GetDatabase("admin");
        BOOST_REQUIRE(db);
        reply.emplace(bbt_co_await db.value()->RunCommand(JsonDoc(R"({"hello": 1})"), Opt()));
    }));
    if (!reply || !*reply)
        return false;
    return reply->value().Has("setName");
}

/**
 * session 能力探测：mongoc 资源包未启用 crypto 时 session id 无法生成。
 */
bool SessionProbe(const std::shared_ptr<mongo::MongoClient>& client)
{
    std::optional<result<std::shared_ptr<mongo::Session>>> created;
    BOOST_REQUIRE(RunInCoroutine([&] { created.emplace(bbt_co_await client->StartSession({}, Opt())); }));
    if (!created || !*created) {
        BOOST_TEST_MESSAGE(
            "skip: driver session 不可用: " << (created && !*created ? created->error().message : std::string("?")));
        return false;
    }
    bbt::infra::CloseOptions release{};
    release.wait_release = true;
    release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    BOOST_REQUIRE(created->value()->Close(release));
    return true;
}

std::string DetailsValue(const Error& error, const std::string& key)
{
    for (const auto& item : error.details) {
        if (item.first == key)
            return item.second;
    }
    return {};
}

// clang-format off
}
// clang-format on

BOOST_AUTO_TEST_SUITE(mongo_session_live)

BOOST_AUTO_TEST_CASE(t_setup_scheduler)
{
    auto* cfg = bbt::coroutine::detail::GlobalConfig::GetInstance().get();
    cfg->m_cfg_static_thread_num = 4;
    cfg->m_cfg_stack_size = 1024 * 256;
    g_scheduler->Start(SCHE_START_OPT_SCHE_THREAD);
    BOOST_REQUIRE(g_scheduler->IsInitialized());
}

BOOST_AUTO_TEST_CASE(t_transaction_commit_abort_labels)
{
    if (!LiveEnabled()) {
        BOOST_TEST_MESSAGE("skip: 需要 BBT_TEST_MONGO_URI 且 PHASE=A");
        return;
    }
    auto client = NewClient();
    if (!ReplicaSetProbe(client)) {
        BOOST_TEST_MESSAGE("skip: 事务与 Change Stream 需要 replica set 部署");
        return;
    }
    if (!SessionProbe(client))
        return;

    const auto dbname = "bbt_session_live";
    const auto collname = "c";

    /**
     * 启动空事务也需要写连接；空事务的提交和中止状态由 driver 在本地处理。
     */
    {
        std::optional<result<std::shared_ptr<mongo::Session>>> created;
        BOOST_REQUIRE(RunInCoroutine([&] { created.emplace(bbt_co_await client->StartSession({}, Opt())); }));
        BOOST_REQUIRE(created && *created);
        auto session = created->value();

        std::optional<result<void>> started;
        BOOST_REQUIRE(RunInCoroutine([&] { started.emplace(bbt_co_await session->StartTransaction({}, Opt())); }));
        BOOST_REQUIRE(started && *started);
        std::optional<result<mongo::CommitResult>> committed;
        BOOST_REQUIRE(RunInCoroutine([&] { committed.emplace(bbt_co_await session->CommitTransaction(Opt())); }));
        BOOST_REQUIRE(committed && *committed);
        BOOST_CHECK(committed->value().acknowledged);
        BOOST_REQUIRE(RunInCoroutine([&] { committed.emplace(bbt_co_await session->CommitTransaction(Opt())); }));
        BOOST_REQUIRE(committed && *committed);
        BOOST_CHECK(committed->value().acknowledged);

        BOOST_REQUIRE(RunInCoroutine([&] { started.emplace(bbt_co_await session->StartTransaction({}, Opt())); }));
        BOOST_REQUIRE(started && *started);
        std::optional<result<void>> aborted;
        BOOST_REQUIRE(RunInCoroutine([&] { aborted.emplace(bbt_co_await session->AbortTransaction(Opt())); }));
        BOOST_REQUIRE(aborted && *aborted);
        BOOST_REQUIRE(RunInCoroutine([&] { aborted.emplace(bbt_co_await session->AbortTransaction(Opt())); }));
        BOOST_REQUIRE(aborted && !*aborted);
        BOOST_CHECK(aborted->error().code == ErrorCode::InvalidArgument);
        BOOST_REQUIRE(RunInCoroutine([&] { committed.emplace(bbt_co_await session->CommitTransaction(Opt())); }));
        BOOST_REQUIRE(committed && !*committed);
        BOOST_CHECK(committed->error().code == ErrorCode::InvalidArgument);

        bbt::infra::CloseOptions release{};
        release.wait_release = true;
        release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
        BOOST_REQUIRE(session->Close(release));
    }

    /**
     * 事务提交：事务内 insert 命中服务端（startTransaction 随首命令发出），
     * commit 确认后可从事务外读到。
     */
    {
        std::optional<result<std::shared_ptr<mongo::Session>>> created;
        BOOST_REQUIRE(RunInCoroutine([&] { created.emplace(bbt_co_await client->StartSession({}, Opt())); }));
        BOOST_REQUIRE(created && *created);
        auto session = created->value();

        std::optional<result<void>> started;
        BOOST_REQUIRE(RunInCoroutine([&] { started.emplace(bbt_co_await session->StartTransaction({}, Opt())); }));
        BOOST_REQUIRE(started && *started);

        std::optional<result<Document>> inserted;
        BOOST_REQUIRE(RunInCoroutine([&] {
            inserted.emplace(
                bbt_co_await session->RunCommand(
                    dbname, JsonDoc(R"({"insert": "c", "documents": [{"_id": "bbt:txn:commit", "v": 1}]})"), Opt()));
        }));
        BOOST_REQUIRE(inserted && *inserted);

        std::optional<result<mongo::CommitResult>> committed;
        BOOST_REQUIRE(RunInCoroutine([&] { committed.emplace(bbt_co_await session->CommitTransaction(Opt())); }));
        BOOST_REQUIRE(committed && *committed);
        BOOST_CHECK(committed->value().acknowledged);

        std::optional<result<std::optional<Document>>> outside;
        BOOST_REQUIRE(RunInCoroutine([&] {
            auto coll = client->GetDatabase(dbname);
            BOOST_REQUIRE(coll);
            outside.emplace(
                bbt_co_await coll.value()->GetCollection(collname).value()->FindOne(
                    JsonDoc(R"({"_id": "bbt:txn:commit"})"), Opt()));
        }));
        BOOST_REQUIRE(outside && *outside && outside->value().has_value());

        bbt::infra::CloseOptions release{};
        release.wait_release = true;
        release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
        BOOST_REQUIRE(session->Close(release));
    }

    /**
     * abort：事务内写入对事务外不可见。
     */
    {
        std::optional<result<std::shared_ptr<mongo::Session>>> created;
        BOOST_REQUIRE(RunInCoroutine([&] { created.emplace(bbt_co_await client->StartSession({}, Opt())); }));
        BOOST_REQUIRE(created && *created);
        auto session = created->value();

        std::optional<result<void>> started;
        BOOST_REQUIRE(RunInCoroutine([&] { started.emplace(bbt_co_await session->StartTransaction({}, Opt())); }));
        BOOST_REQUIRE(started && *started);
        std::optional<result<Document>> inserted;
        BOOST_REQUIRE(RunInCoroutine([&] {
            inserted.emplace(
                bbt_co_await session->RunCommand(
                    dbname, JsonDoc(R"({"insert": "c", "documents": [{"_id": "bbt:txn:abort", "v": 1}]})"), Opt()));
        }));
        BOOST_REQUIRE(inserted && *inserted);

        std::optional<result<void>> aborted;
        BOOST_REQUIRE(RunInCoroutine([&] { aborted.emplace(bbt_co_await session->AbortTransaction(Opt())); }));
        BOOST_REQUIRE(aborted && *aborted);

        std::optional<result<std::optional<Document>>> outside;
        BOOST_REQUIRE(RunInCoroutine([&] {
            auto coll = client->GetDatabase(dbname);
            BOOST_REQUIRE(coll);
            outside.emplace(
                bbt_co_await coll.value()->GetCollection(collname).value()->FindOne(
                    JsonDoc(R"({"_id": "bbt:txn:abort"})"), Opt()));
        }));
        BOOST_REQUIRE(outside && *outside);
        BOOST_CHECK(!outside->value().has_value());

        bbt::infra::CloseOptions release{};
        release.wait_release = true;
        release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
        BOOST_REQUIRE(session->Close(release));
    }

    /*
     * NoSuchTransaction 表明事务已丢失；MaxTimeMSExpired 触发 driver 的
     * commit 结果未知分支。测试命令仅用于显式启用的临时部署。
     */
    const char* failpoint = EnvOr("BBT_TEST_MONGO_COMMIT_FAILPOINT");
    for (const bool timeout : {false, true}) {
        if (timeout && (!failpoint || std::strcmp(failpoint, "1") != 0))
            continue;
        std::optional<result<std::shared_ptr<mongo::Session>>> created;
        BOOST_REQUIRE(RunInCoroutine([&] { created.emplace(bbt_co_await client->StartSession({}, Opt())); }));
        BOOST_REQUIRE(created && *created);
        auto session = created->value();

        std::optional<result<void>> started;
        BOOST_REQUIRE(RunInCoroutine([&] { started.emplace(bbt_co_await session->StartTransaction({}, Opt())); }));
        BOOST_REQUIRE(started && *started);
        std::optional<result<Document>> inserted;
        BOOST_REQUIRE(RunInCoroutine([&] {
            const auto* command = timeout ? R"({"insert":"c","documents":[{"_id":"bbt:txn:timeout"}]})"
                                          : R"({"insert":"c","documents":[{"_id":"bbt:txn:killed"}]})";
            inserted.emplace(bbt_co_await session->RunCommand(dbname, JsonDoc(command), Opt()));
        }));
        BOOST_REQUIRE(inserted && *inserted);

        std::optional<result<Document>> triggered;
        BOOST_REQUIRE(RunInCoroutine([&] {
            auto db = client->GetDatabase("admin");
            BOOST_REQUIRE(db);
            const auto* command = timeout ? R"({"configureFailPoint":"failCommand","mode":{"times":1},)"
                                            R"("data":{"failCommands":["commitTransaction"],"errorCode":50}})"
                                          : R"({"killAllSessions":[]})";
            triggered.emplace(bbt_co_await db.value()->RunCommand(JsonDoc(command), Opt()));
        }));
        BOOST_REQUIRE(triggered);
        BOOST_REQUIRE_MESSAGE(*triggered, (*triggered ? "" : triggered->error().message));

        std::optional<result<mongo::CommitResult>> committed;
        BOOST_REQUIRE(RunInCoroutine([&] { committed.emplace(bbt_co_await session->CommitTransaction(Opt())); }));
        BOOST_REQUIRE(committed && !*committed);
        const auto& error = committed->error();
        BOOST_CHECK(error.code == ErrorCode::RemoteError);
        const auto* label = timeout ? "UnknownTransactionCommitResult" : "TransientTransactionError";
        BOOST_CHECK_EQUAL(DetailsValue(error, "error_labels"), label);
        BOOST_CHECK(error.raw_payload != nullptr);

        auto raw = Document::FromRawError(error);
        BOOST_REQUIRE(raw);
        auto raw_code = raw.value().Get<std::int64_t>("code");
        BOOST_REQUIRE(raw_code);
        BOOST_CHECK_EQUAL(raw_code.value(), timeout ? 50 : 251);
        auto errmsg = raw.value().Get<std::string>("errmsg");
        BOOST_REQUIRE(errmsg);
        BOOST_CHECK(!errmsg.value().empty());
        auto raw_labels = raw.value().Get("errorLabels");
        BOOST_REQUIRE(raw_labels);
        BOOST_CHECK(raw_labels.value().Type() == mongo::BsonType::k_array);
        auto labels_json = raw_labels.value().ToJson();
        auto expected_labels = mongo::Bson::FromJson(std::string{"[\""} + label + "\"]");
        BOOST_REQUIRE(labels_json && expected_labels);
        auto expected_json = expected_labels.value().ToJson();
        BOOST_REQUIRE(expected_json);
        BOOST_CHECK_EQUAL(labels_json.value(), expected_json.value());

        bbt::infra::CloseOptions release{};
        release.wait_release = true;
        release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
        BOOST_REQUIRE(session->Close(release));
    }

    (void)client->Close(
        bbt::infra::CloseOptions{
            CloseMode::Immediate, true, {}, std::chrono::steady_clock::now() + std::chrono::seconds{10}});
}

BOOST_AUTO_TEST_CASE(t_change_stream_events_resume_and_cancel)
{
    if (!LiveEnabled()) {
        BOOST_TEST_MESSAGE("skip: 需要 BBT_TEST_MONGO_URI 且 PHASE=A");
        return;
    }
    auto client = NewClient();
    if (!ReplicaSetProbe(client)) {
        BOOST_TEST_MESSAGE("skip: 事务与 Change Stream 需要 replica set 部署");
        return;
    }

    auto db = client->GetDatabase("bbt_stream_live");
    BOOST_REQUIRE(db);
    auto coll = db.value()->GetCollection("c");
    BOOST_REQUIRE(coll);

    mongo::ChangeStreamOptions options;
    options.max_await_time = std::chrono::milliseconds{500};
    std::optional<result<std::shared_ptr<mongo::ChangeStream>>> created;
    BOOST_REQUIRE(RunInCoroutine([&] { created.emplace(bbt_co_await coll.value()->Watch(options, Opt())); }));
    BOOST_REQUIRE(created && *created);
    auto stream = created->value();

    /*
     * 事件读取：insert 产生 change event，resume token 是 owning 拷贝——
     * 先发布 token、关闭句柄（driver 对象销毁），token 仍可完整序列化。
     */
    const auto first_id = std::string{"bbt:cs:one:"} + std::to_string(::getpid());
    std::optional<result<WriteResult>> insert;
    BOOST_REQUIRE(RunInCoroutine([&] {
        insert.emplace(
            bbt_co_await coll.value()->InsertOne(
                JsonDoc(("{\"_id\": \"" + first_id + "\", \"v\": 1}").c_str()), Opt()));
    }));
    BOOST_REQUIRE(insert && *insert);

    std::optional<result<mongo::ChangeEvent>> change;
    BOOST_REQUIRE(RunInCoroutine([&] { change.emplace(bbt_co_await stream->Next(Opt())); }));
    BOOST_REQUIRE(change && *change);
    BOOST_REQUIRE(change->value().event.has_value());
    BOOST_CHECK(HasFieldString(*change->value().event, "operationType", "insert"));
    BOOST_REQUIRE(change->value().resume_token.has_value());
    auto token = *change->value().resume_token;
    BOOST_CHECK(token.Type() == mongo::BsonType::k_document);

    bbt::infra::CloseOptions release{};
    release.wait_release = true;
    release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    BOOST_REQUIRE(stream->Close(release));
    BOOST_CHECK(stream->IsClosed());

    auto token_json = token.ToJson();
    BOOST_REQUIRE(token_json);
    BOOST_CHECK(!token_json.value().empty());

    /*
     * resume_after 续读：新流从已发布 token 之后开始，能拿到后续事件。
     */
    auto token_back = Document::FromJson(token_json.value());
    BOOST_REQUIRE(token_back);
    mongo::ChangeStreamOptions resume_options;
    resume_options.resume_after = std::move(token_back).value();
    resume_options.max_await_time = std::chrono::milliseconds{500};
    std::optional<result<std::shared_ptr<mongo::ChangeStream>>> resumed;
    BOOST_REQUIRE(RunInCoroutine([&] { resumed.emplace(bbt_co_await coll.value()->Watch(resume_options, Opt())); }));
    BOOST_REQUIRE(resumed && *resumed);

    const auto second_id = std::string{"bbt:cs:two:"} + std::to_string(::getpid());
    std::optional<result<WriteResult>> second;
    BOOST_REQUIRE(RunInCoroutine([&] {
        second.emplace(
            bbt_co_await coll.value()->InsertOne(
                JsonDoc(("{\"_id\": \"" + second_id + "\", \"v\": 2}").c_str()), Opt()));
    }));
    BOOST_REQUIRE(second && *second);

    std::optional<result<mongo::ChangeEvent>> resumed_change;
    BOOST_REQUIRE(RunInCoroutine([&] { resumed_change.emplace(bbt_co_await resumed.value().value()->Next(Opt())); }));
    BOOST_REQUIRE(resumed_change && *resumed_change);
    BOOST_REQUIRE(resumed_change->value().event.has_value());
    BOOST_CHECK(HasFieldString(*resumed_change->value().event, "operationType", "insert"));

    bbt::infra::CloseOptions resumed_release{};
    resumed_release.wait_release = true;
    resumed_release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    BOOST_REQUIRE(resumed.value().value()->Close(resumed_release));

    /*
     * 无事件与取消：新流不回放历史，单次读取在 max_await_time 约束下有界
     * 返回空事件（change stream 不表达耗尽）；deadline 先于服务端 await
     * 到期时返回 TimedOut 并封口（worker 可能已消费未交付事件，续读被拒绝）。
     */
    std::optional<result<std::shared_ptr<mongo::ChangeStream>>> third;
    BOOST_REQUIRE(RunInCoroutine([&] { third.emplace(bbt_co_await coll.value()->Watch(options, Opt())); }));
    BOOST_REQUIRE(third && *third);
    std::optional<result<mongo::ChangeEvent>> idle;
    BOOST_REQUIRE(RunInCoroutine([&] { idle.emplace(bbt_co_await third.value().value()->Next(Opt(8000))); }));
    BOOST_REQUIRE(idle && *idle);
    BOOST_CHECK(!idle->value().event.has_value());
    std::optional<result<mongo::ChangeEvent>> timed;
    BOOST_REQUIRE(RunInCoroutine([&] { timed.emplace(bbt_co_await third.value().value()->Next(Opt(200))); }));
    BOOST_REQUIRE(timed && !*timed);
    BOOST_CHECK(timed->error().code == ErrorCode::TimedOut);
    BOOST_CHECK(third.value().value()->IsClosed());
    bbt::infra::CloseOptions third_release{};
    third_release.wait_release = true;
    third_release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    BOOST_REQUIRE(third.value().value()->Close(third_release));

    (void)client->Close(
        bbt::infra::CloseOptions{
            CloseMode::Immediate, true, {}, std::chrono::steady_clock::now() + std::chrono::seconds{10}});
}

BOOST_AUTO_TEST_SUITE_END()
