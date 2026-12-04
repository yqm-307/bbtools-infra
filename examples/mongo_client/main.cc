/**
 * Mongo 公开入口的最小真实消费示例。
 *
 * 消费面：只 include 公开头 <bbt/infra/mongo/Bson.hpp> /
 * <bbt/infra/mongo/MongoClient.hpp> / <bbt/infra/Result.hpp>，只链接公开 target
 * bbt::infra_mongo。不引用 bbt/infra/mongo/detail 内部头，不出现 mongocxx/bsoncxx 类型。
 *
 * 真实后端：读取 BBT_TEST_MONGO_URI（例如 tests/mongo-live/run.sh 注入的
 * mongodb://127.0.0.1:<port>/）。未设置时打印 "skip:" 并返回 77（ctest 记为
 * Skipped，绝不冒充已运行）。用例只写自己的唯一 _id，结束前删除并用 FindOne
 * 读回未命中确认清理；插入后任何失败都先按同一 _id 补偿清理再抛出，失败路径
 * 同样不留残留，且清理问题与原错误一并上报。
 *
 * 驱动方式：命令只能在协程上下文调用；写了 bbt_co_await 的表达式在协程外会先
 * 撞 AwaitHelper 的 std::logic_error（域检查先于函数体，漏写 await 则不被静态
 * 拦住），故全部调用都放在 Scheduler 的协程任务里，宿主线程等待其完成后再
 * Close owner。
 */
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/Result.hpp>
#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>

#include <chrono>
#include <cstdlib>
#include <cstdint>
#include <future>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <unistd.h>

using namespace bbt::infra;
using namespace std::chrono_literals;

namespace {

CallOptions Budget(int ms)
{
    CallOptions options;
    options.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds{ms};
    return options;
}

const char* Uri()
{
    const char* value = std::getenv("BBT_TEST_MONGO_URI");
    return value != nullptr && value[0] != '\0' ? value : nullptr;
}

void Require(bool condition, const std::string& message)
{
    if (!condition)
        throw std::runtime_error(message);
}

template <class T> void RequireOk(const result<T>& value, const char* stage)
{
    if (!value)
        throw std::runtime_error(std::string(stage) + ": " + value.error().message);
}

/**
 * 插入成功后的补偿清理：按本次唯一 _id 删除并读回未命中。返回空串 = 删除与
 * 读回都确认无残留；否则是清理问题描述（包括「读回仍能读到」）。删除计数为 0
 * 不算问题（重复清理或已被删都正常），但删除本身报错要带给调用方。只在协程内
 * 调用：不进析构、不在 owner 关闭之后 await，也不宽范围删集合。
 */
static std::string CleanupInsertedBody(std::shared_ptr<mongo::Collection> coll, mongo::Document filter)
{
    std::string problems;
    const auto removed = bbt_co_await coll->DeleteOne(filter, Budget(5000));
    const auto miss = bbt_co_await coll->FindOne(filter, Budget(5000));

    if (!miss)
        problems = "FindOne(after cleanup) failed: " + miss.error().message;
    else if (miss.value().has_value())
        problems = "residual document for this _id is still readable";
    if (!removed) {
        if (!problems.empty())
            problems += "; ";
        problems += "DeleteOne failed: " + removed.error().message;
    }
    return problems;
}

bbt_co_async(std::string) CleanupInserted(std::shared_ptr<mongo::Collection> coll, mongo::Document filter)
{
    return bbt_co_bind(CleanupInsertedBody, std::move(coll), std::move(filter));
}

/**
 * 一次完整 CRUD 闭环：构造 → 插入 → 读回（类型化 getter + canonical JSON）
 * → 删除 → 读回未命中。
 */
void Crud(const std::shared_ptr<mongo::Collection>& coll, const std::string& id)
{
    const std::string where = "{\"_id\":\"" + id + "\"}";

    /**
     * 构造：JSON → BSON，不再手写字节数组。
     */
    auto doc =
        mongo::Document::FromJson("{\"_id\":\"" + id + "\",\"n\":7,\"ratio\":1.5,\"ok\":true,\"tag\":\"hello\"}");
    Require(static_cast<bool>(doc), "FromJson(document) failed");
    auto filter = mongo::Document::FromJson(where);
    Require(static_cast<bool>(filter), "FromJson(filter) failed");

    /**
     * 写：新入口的等待方法经 bbt_co_await 消费。返回错误不代表未落库（如
     * writeConcern 错误时写入可能已完成），故同样纳入下方精确 _id 补偿路径。
     * 此后任何失败都必须先按精确 _id 补偿清理，再带原错误抛出——真实服务的
     * 失败路径同样不得遗留本轮测试数据。
     */
    try {
        RequireOk(bbt_co_await coll->InsertOne(doc.value(), Budget(5000)), "InsertOne");

        /**
         * 读：命中返回文档；未命中是 ok(nullopt)，与错误分支区分。
         */
        auto found = bbt_co_await coll->FindOne(filter.value(), Budget(5000));
        RequireOk(found, "FindOne");
        Require(found.value().has_value(), "FindOne: 插入的文档未命中");

        mongo::FindOptions find_options;
        find_options.limit = 1;
        auto cursor = bbt_co_await coll->Find(filter.value(), find_options, Budget(5000));
        RequireOk(cursor, "Find");
        auto batch = bbt_co_await cursor.value()->NextBatch({1}, Budget(5000));
        RequireOk(batch, "NextBatch");
        std::size_t traversed = 0;
        for (const auto& document : batch.value()) {
            Require(!document.Bytes().empty(), "NextBatch: BSON document is empty");
            ++traversed;
        }
        Require(traversed == 1 && batch.value().exhausted, "NextBatch: expected exactly one match");
        RequireOk(cursor.value()->Close(), "Cursor::Close");
        const mongo::Document& got = *found.value();

        /**
         * 读取只经公开面：类型化 getter + Extended JSON（无 bsoncxx 类型）。
         */
        const auto n = got.Get<std::int64_t>("n");
        const auto ratio = got.Get<double>("ratio");
        const auto ok = got.Get<bool>("ok");
        const auto tag = got.Get<std::string>("tag");
        const auto json = got.ToJson();
        RequireOk(n, "Get<std::int64_t>(n)");
        RequireOk(ratio, "Get<double>(ratio)");
        RequireOk(ok, "Get<bool>(ok)");
        RequireOk(tag, "Get<std::string>(tag)");
        RequireOk(json, "ToJson");
        Require(got.Has("_id"), "Has(_id)");

        /**
         * 删除并读回：清理属于本示例自己写入的唯一 _id。
         */
        auto removed = bbt_co_await coll->DeleteOne(filter.value(), Budget(5000));
        RequireOk(removed, "DeleteOne");
        auto miss = bbt_co_await coll->FindOne(filter.value(), Budget(5000));
        RequireOk(miss, "FindOne(after delete)");

        /**
         * 值断言放在清理之后：失败不会留下测试文档。
         */
        Require(n.value() == 7, "n != 7");
        Require(ratio.value() == 1.5, "ratio != 1.5");
        Require(ok.value(), "ok != true");
        Require(tag.value() == "hello", "tag != hello");
        Require(removed.value().deleted_count && *removed.value().deleted_count == 1u, "DeleteOne 删除数量 != 1");
        Require(!miss.value().has_value(), "删除后仍能读到文档");

        /**
         * canonical Extended JSON 保留 int32/double 类型标记。
         */
        Require(json.value().find("$numberInt") != std::string::npos, "canonical JSON 缺少 $numberInt");
        Require(json.value().find("$numberDouble") != std::string::npos, "canonical JSON 缺少 $numberDouble");

        std::cout << "mongo_client_example: n=" << n.value() << " ratio=" << ratio.value() << " tag=" << tag.value()
                  << " deleted=" << removed.value().deleted_count.value_or(0) << " miss_after_delete=1\n"
                  << "canonical=" << json.value() << "\n";
    } catch (const std::exception& e) {

        /**
         * 补偿清理仍在同一协程内、owner 关闭之前完成；原错误在前，清理问题随后。
         */
        const std::string cleanup = bbt_co_await CleanupInserted(coll, filter.value());
        throw std::runtime_error(
            std::string(e.what()) + " | cleanup: " + (cleanup.empty() ? "_id=" + id + " 已删除且读回未命中" : cleanup));
    }
}

/**
 * Session 事务与 Change Stream 消费段：需要 replica set 部署（standalone 的
 * mongod 拒绝事务与 $changeStream），探测到不支持时打印提示并跳过，不算失败。
 * 事务内写入经 session 绑定的 RunCommand 提交（首命令携带 startTransaction）；
 * change event 与 resume token 都是 owning 拷贝，token 可直接回填 resume_after。
 */
void SessionAndStream(
    const std::shared_ptr<mongo::MongoClient>& client,
    const std::shared_ptr<mongo::Collection>& coll,
    const std::string& id)
{
    std::optional<result<mongo::Document>> probe;
    auto admin = client->GetDatabase("admin");
    RequireOk(admin, "GetDatabase(admin)");
    probe.emplace(bbt_co_await admin.value()->RunCommand(mongo::Document::FromJson(R"({"hello": 1})").value(), Budget(5000)));
    RequireOk(*probe, "hello");
    if (!probe->value().Has("setName")) {
        std::cout << "mongo_client_example: standalone 后端，跳过 Session/Change Stream 段\n";
        return;
    }

    /*
     * 事务：session → start → insert（事务内）→ commit → close。driver 资源包
     * 未启用 crypto 后端时 session id 无法生成，这里按能力降级跳过事务段，
     * Change Stream 段（不依赖显式 session）继续执行。
     */
    auto created = bbt_co_await client->StartSession({}, Budget(5000));
    if (!created) {
        std::cout << "mongo_client_example: session 不可用（" << created.error().message << "），跳过事务段\n";
    } else {
        auto session = created.value();
        try {
            RequireOk(bbt_co_await session->StartTransaction({}, Budget(10000)), "StartTransaction");
            const auto insert_cmd = mongo::Document::FromJson(
                "{\"insert\": \"items\", \"documents\": [{\"_id\":\"" + id + ":txn\", \"n\": 1}]}");
            RequireOk(insert_cmd, "FromJson(txn insert)");
            auto inserted = bbt_co_await session->RunCommand("bbt_example", insert_cmd.value(), Budget(10000));
            RequireOk(inserted, "RunCommand(txn insert)");
            auto committed = bbt_co_await session->CommitTransaction(Budget(10000));
            RequireOk(committed, "CommitTransaction");
            Require(committed.value().acknowledged, "CommitTransaction: 未确认");
            std::cout << "mongo_client_example: transaction committed id=" << id << ":txn\n";
        } catch (const std::exception&) {
            bbt_co_await session->AbortTransaction(Budget(5000));
            bbt::infra::CloseOptions release{};
            release.wait_release = true;
            release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
            (void)session->Close(release);
            throw;
        }
        bbt::infra::CloseOptions release{};
        release.wait_release = true;
        release.deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
        RequireOk(session->Close(release), "Session::Close");
    }

    /*
     * Change Stream：watch → insert → Next 事件与 owning resume token → close。
     */
    mongo::ChangeStreamOptions stream_options;
    stream_options.max_await_time = std::chrono::milliseconds{500};
    auto stream_created = bbt_co_await coll->Watch(stream_options, Budget(5000));
    RequireOk(stream_created, "Watch");
    auto stream = stream_created.value();
    try {
        RequireOk(bbt_co_await coll->InsertOne(mongo::Document::FromJson(
            "{\"_id\":\"" + id + ":cs\", \"n\": 2}").value(), Budget(5000)), "InsertOne(cs)");
        auto change = bbt_co_await stream->Next(Budget(10000));
        RequireOk(change, "ChangeStream::Next");
        Require(change.value().event.has_value(), "ChangeStream::Next: 无事件");
        const auto type = change.value().event->Get<std::string>("operationType");
        RequireOk(type, "event operationType");
        Require(type.value() == "insert", "operationType != insert");
        Require(change.value().resume_token.has_value(), "resume token 缺失");
        const auto token_json = change.value().resume_token->ToJson();
        RequireOk(token_json, "resume token ToJson");
        std::cout << "mongo_client_example: change stream event=" << type.value()
                  << " resume_token=" << token_json.value() << "\n";
    } catch (const std::exception&) {
        (void)stream->Close();
        throw;
    }
    RequireOk(stream->Close(), "ChangeStream::Close");
}

int Run()
{
    const char* uri = Uri();
    if (uri == nullptr) {
        std::cout << "skip: 需要 BBT_TEST_MONGO_URI（真实 MongoDB）\n";
        return 77;
    }

    mongo::MongoClientOptions cfg;
    cfg.uri = uri;

    /**
     * 打开的 change stream 会固定占用一个 pool client（EffectiveUri 注入
     * maxPoolSize = worker_threads），并发读写至少需要 2 个 worker。
     */
    cfg.worker_threads = 2;
    cfg.max_queue = 16;
    cfg.server_selection_timeout = std::chrono::milliseconds{5000};
    cfg.connect_timeout = std::chrono::milliseconds{3000};
    cfg.socket_timeout = std::chrono::milliseconds{3000};
    cfg.wait_queue_timeout = std::chrono::milliseconds{3000};

    auto created = mongo::MongoClient::Create(cfg);
    RequireOk(created, "MongoClient::Create");
    auto client = std::move(created).value();
    RequireOk(client->Start(), "MongoClient::Start");
    auto database = client->GetDatabase("bbt_example");
    RequireOk(database, "MongoClient::GetDatabase");
    auto handle = database.value()->GetCollection("items");
    if (!handle) {
        (void)client->Close();
        throw std::runtime_error("Collection: " + handle.error().message);
    }
    auto coll = std::move(handle).value();
    const std::string id = "bbt:example:mongo-client:" + std::to_string(::getpid());

    /**
     * 协程内执行；结果/异常经 promise 交回宿主线程后再收口 owner。
     */
    auto completion = std::make_shared<std::promise<void>>();
    auto done = completion->get_future();
    bool registered = false;
    bbtco_noexcept(&registered) [coll, completion, id, client]() {
        try {
            Crud(coll, id);
            SessionAndStream(client, coll, id);
            completion->set_value();
        } catch (...) {
            completion->set_exception(std::current_exception());
        }
    };
    int code = 0;
    if (!registered) {
        std::cerr << "coroutine task registration failed\n";
        code = 1;
    } else if (done.wait_for(30s) != std::future_status::ready) {
        std::cerr << "mongo example timeout\n";
        code = 1;
    } else {
        try {
            done.get();
            std::cout << "mongo_client_example: CRUD ok\n";
        } catch (const std::exception& e) {
            std::cerr << "mongo_client_example: " << e.what() << "\n";
            code = 1;
        }
    }

    /**
     * 句柄门禁只封本句柄；owner Close 同步收口（返回即 ops 清空 + worker 全退）。
     */
    (void)coll->Close();
    (void)client->Close();
    return code;
}

// clang-format off
}
// clang-format on

int main()
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = 1;
    g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;

    /**
     * runtime 进程寿命：整个示例只 Start 一次。
     */
    g_scheduler->Start();
    const int code = Run();
    std::cout.flush();
    std::cerr.flush();

    /**
     * Scheduler 无停机入口，进程结束即退出
     */
    std::_Exit(code);
}
