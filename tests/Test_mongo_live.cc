/**
 * docs/decisions/0004-mongo-client-mongocxx-dependency.md 真实 MongoDB 容器验收（docker compose 起 mongo:7.0，
 * cpus<=0.75 / mem_limit<=512m / wiredTigerCacheSizeGB=0.25 / 动态项目名，
 * 编排见 tests/mongo-live/run.sh）：
 *
 * BBT_TEST_MONGO_URI=mongodb://host:port/ 必填，未设置整件跳过
 * BBT_MONGO_PHASE=A|B|C 默认 A：
 * A = 容器在线（CRUD、not-found、duplicate-key、driver 错误映射、
 * 16 并发有界 smoke、close drain）
 * B = 容器已停（命令必须失败而非悬挂/假成功）
 * C = 容器重启后（新 client 亦可用）
 *
 * 有界 smoke 上限（docs/decisions/0004-mongo-client-mongocxx-dependency.md 验收）：并发 ≤16、单请求 deadline ≤3s、
 * 总时长 ≤30s，成功/失败计数且 0 数据错误。
 * BSON 文档构造经 bsoncxx::from_json（仅测试侧依赖，不进公开面）。
 *
 * 「真实后端可观察在途命令」的超时与 owner Close 用例：
 * BBT_MONGO_CTL_EVAL='docker compose ... exec -T mongo mongosh --quiet --eval'
 * 由 tests/mongo-live/run.sh 注入容器内 mongosh 控制通道，用例经它注入
 * failCommand(blockConnection) 并以 waitForFailPoint 握手确认目标命令确实
 * 停在服务端应答上（不靠 sleep 猜测在途）；缺该通道时相关用例显式失败，
 * 不得静默 skip 变绿。
 */
#define BOOST_TEST_DYN_LINK
#define BOOST_TEST_MAIN
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iterator>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <bsoncxx/document/element.hpp>
#include <bsoncxx/document/view.hpp>
#include <bsoncxx/json.hpp>
#include <bsoncxx/types.hpp>

/**
 * dp_* 用例的 RAII 清理只落自有命名空间（每次运行独占 db/collection）：
 * 需要 drop_collection + list_collection_names 读回——client 经进程级
 * MongoPoolLease（MongoProcess.hpp 既有机制）借用，复用已建立的
 * instance/pool；mongocxx 类型仅测试侧使用，不进公开面。
 */
#include <mongocxx/v1/client.hpp>
#include <mongocxx/v1/collection.hpp>
#include <mongocxx/v1/database.hpp>
#include <mongocxx/v1/pool.hpp>

#include <bbt/core/thread/Lock.hpp>
#include <bbt/coroutine/detail/Define.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>
#include <bbt/coroutine/detail/Scheduler.hpp>
#include <bbt/coroutine/syntax/SyntaxMacro.hpp>

#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>

/**
 * 用例需要真实生产状态观测（runtime 的 worker/执行槽计数、
 * MongoCollImpl::Runtime）——读取 bbt/infra/mongo/detail/ 内部头（仅本测试目标引入内部
 * include，不新增生产接缝，也不进入被测公共面）。
 */
#include "bbt/infra/mongo/detail/MongoRuntime.hpp"
#include <bbt/infra/mongo/detail/MongoCollImpl.hpp>

using namespace bbt::infra;
using bbt::coroutine::SCHE_START_OPT_SCHE_THREAD;
using bbt::infra::mongo::WriteResult;

namespace {

constexpr int kBudgetMs = 25000;

const char* EnvOr(const char* k)
{
    return std::getenv(k);
}

bool LiveEnabled()
{
    const char* a = EnvOr("BBT_TEST_MONGO_URI");
    return a != nullptr && a[0] != '\0';
}

bool PhaseIs(char p)
{
    const char* v = EnvOr("BBT_MONGO_PHASE");
    return v == nullptr || v[0] == '\0' ? p == 'A' : v[0] == p;
}

CallOptions Opt(int ms = 3000)
{
    CallOptions opt;
    opt.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
    return opt;
}

template <class F> bool RunInCoroutine(F&& f, int budget_ms = kBudgetMs)
{
    bbt::core::thread::CountDownLatch done{1};
    bool succ = false;
    bbtco_noexcept(&succ) [fn = std::forward<F>(f), &done]() mutable {
        fn();
        done.Down();
    };
    if (!succ)
        return false;
    return done.WaitTimeout(budget_ms) == 0;
}

bool WaitUntil(const std::function<bool()>& pred, int budget_ms = kBudgetMs)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(budget_ms);
    while (!pred()) {
        if (std::chrono::steady_clock::now() > deadline)
            return false;
        std::this_thread::yield();
    }
    return true;
}

[[maybe_unused]] void SleepMs(int ms)
{
    timespec req{ms / 1000, static_cast<long>(ms % 1000) * 1000000L};
    timespec rem{};
    while (::syscall(SYS_nanosleep, &req, &rem) != 0 && errno == EINTR)
        req = rem;
}

/**
 * JSON → infra BSON 字节载体（bsoncxx 仅测试侧使用）。
 */
mongo::Document JsonDoc(const std::string& j)
{
    auto v = bsoncxx::from_json(j);
    auto vw = v.view();
    mongo::Document d;
    d.MutableBytes().assign(vw.data(), vw.data() + vw.length());
    return d;
}

/**
 * 读回文档的 string 字段（校验数据正确性，不只是存活）。
 */
std::optional<std::string> FieldString(const mongo::Document& d, const char* key)
{
    bsoncxx::document::view v{d.Bytes().data(), d.Bytes().size()};
    const auto e = v[key];
    if (!e || e.type() != bsoncxx::type::k_string)
        return std::nullopt;
    const auto sv = e.get_string().value;
    return std::string(sv.data(), sv.size());
}

/**
 * docs/decisions/0007-mongo-owner-handles.md owner 配置的 live 形态：与 LiveConfig 相同的 URI/超时上界，
 * 但不含 database/collection（目标由集合句柄携带）。
 */
mongo::MongoClientOptions LiveRuntimeConfig(std::size_t workers = 2, std::size_t queue = 32)
{
    const char* uri = EnvOr("BBT_TEST_MONGO_URI");
    BOOST_REQUIRE(uri != nullptr);
    mongo::MongoClientOptions cfg;
    cfg.uri = uri;
    cfg.worker_threads = workers;
    cfg.max_queue = queue;
    cfg.server_selection_timeout = std::chrono::milliseconds(5000);
    cfg.connect_timeout = std::chrono::milliseconds(3000);
    cfg.socket_timeout = std::chrono::milliseconds(3000);
    cfg.wait_queue_timeout = std::chrono::milliseconds(3000);
    return cfg;
}

/**
 * ：真实后端可观察阻塞的测试控制通道
 *
 * 被测命令是否「在途（已进入 driver 且在服务端受阻）」必须在真实后端可观察，
 * 不能靠 sleep 猜测。这里用 mongod 自带的 failCommand failpoint：
 * mode{times:1} + blockConnection + blockTimeMS
 * 让命中命令停在服务端连接的应答上（到点后照常执行，是延迟而非失败注入），
 * waitForFailPoint 则作为「目标命令确已进入该阻塞」的后端握手。控制通道经
 * run.sh 注入的容器内 mongosh 前缀执行（与 Redis live 的容器内 redis-cli
 * 控制同源），只作用于本编排的临时容器，不改变被测公共面。
 */
const char* ControlPrefix()
{
    return std::getenv("BBT_MONGO_CTL_EVAL");
}

/**
 * 从控制命令的 JSON 输出取整数域：复用测试侧已用的 bsoncxx JSON 解析，
 * 不新加 JSON 依赖、不自造 parser。非法 JSON / 缺字段返回 nullopt
 * （调用方 fail closed，不把解析失败当通过）。
 */
[[maybe_unused]] std::optional<int> JsonIntField(const std::string& text, const char* key)
{
    try {
        auto doc = bsoncxx::from_json(text);
        auto e = doc.view()[key];
        if (!e)
            return std::nullopt;
        switch (e.type()) {
        case bsoncxx::type::k_int32:
            return e.get_int32().value;
        case bsoncxx::type::k_int64:
            return static_cast<int>(e.get_int64().value);
        case bsoncxx::type::k_double:
            return static_cast<int>(e.get_double().value);
        default:
            return std::nullopt;
        }
    } catch (...) {
        return std::nullopt;
    }
}

/**
 * 安全 shell 单引号引用（JS 参数用；含单引号时按标准 '\'' 转义）。
 */
std::string ShellQuote(const std::string& s)
{
    std::string q = "'";
    for (char c : s) {
        if (c == '\'')
            q += "'\\''";
        else
            q += c;
    }
    q += "'";
    return q;
}

struct MongoCtl {

    /**
     * -1 = 缺控制通道/未能执行
     */
    int rc = -1;

    /**
     * stdout（JSON）
     */
    std::string out;
};

/**
 * 控制命令自身的有界上界：必须覆盖容器内 mongosh 启动 + 一次
 * waitForFailPoint(maxTimeMS=15000)，否则握手会被前端 timeout 误杀。
 * kill-after 保证超时后进程被强杀，docker/mongosh 挂起不会拖满外层
 * PHASE_TIMEOUT。stderr 丢弃以保持 stdout 为纯 JSON。
 */
constexpr int kCtlTimeoutS = 45;
constexpr int kCtlKillAfterS = 10;

/**
 * 在容器内经 mongosh 执行一段 admin JS，返回真实 rc 与 stdout（JSON）。
 * - 走 popen（/bin/sh -c）：stdout 直接捕获、pclose 给真实退出码，
 * 不落可预测临时文件、不用未引号的 shell 重定向；
 * - 前置 timeout --kill-after：控制命令真正有界；
 * - 缺控制通道时 rc 保持 -1：调用方必须显式失败，不得当作通过。
 */
MongoCtl MongoExec(const std::string& js)
{
    MongoCtl r;
    const char* prefix = ControlPrefix();
    if (prefix == nullptr)
        return r;
    const std::string cmd = "timeout --kill-after=" + std::to_string(kCtlKillAfterS) + " "
                            + std::to_string(kCtlTimeoutS) + " " + prefix + " " + ShellQuote(js) + " 2>/dev/null";
    FILE* p = ::popen(cmd.c_str(), "r");
    if (p == nullptr)
        return r;
    char buf[4096];
    std::size_t n;
    while ((n = std::fread(buf, 1, sizeof(buf), p)) > 0)
        r.out.append(buf, n);

    /**
     * 正常 close：真实退出码
     */
    const int st = ::pclose(p);
    if (st != -1 && WIFEXITED(st))
        r.rc = WEXITSTATUS(st);
    return r;
}

/**
 * 注入一次性阻塞故障：命中 command 的下一条命令在服务端阻塞 block_ms。
 * 输出 JSON（JSON.stringify）以便用 bsoncxx 解析 arm 返回的累计 count 基线。
 */
[[maybe_unused]] std::string ArmBlockingFailpoint(const char* command, int block_ms)
{
    return std::string(
               "JSON.stringify(db.adminCommand({configureFailPoint:'failCommand',"
               "mode:{times:1},data:{failCommands:['")
           + command + "'],blockConnection:true,blockTimeMS:" + std::to_string(block_ms) + "}}))";
}

/**
 * 后端进入握手：armed 的 failCommand 仅在确有匹配命令进入后才返回。
 * timesEntered 必须取「本次 arm 返回的累计 count + 1」——failpoint 计数是
 * 累计值，同一 mongod 上第二次 arm 时基线已 >=1，写死 timesEntered:1 的
 * 握手会立即假返回（把「未进入阻塞」误判成握手成功）。
 */
[[maybe_unused]] std::string WfpHandshake(int times_entered)
{
    return std::string(
               "JSON.stringify(db.adminCommand({waitForFailPoint:'failCommand',"
               "timesEntered:")
           + std::to_string(times_entered) + ",maxTimeMS:15000}))";
}

/**
 * 解除并回读累计注入计数（mode:'off' 不重置计数；用于核准 delta==1 与兜底解除）。
 */
const char* kFailpointOff = "JSON.stringify(db.adminCommand({configureFailPoint:'failCommand',mode:'off'}))";

/**
 * 阻塞注入用 owner 配置：socket_timeout 必须大于注入的阻塞上界，
 * 否则 driver 会在服务端阻塞结束前以 socket 超时返回，迟到结果就不是
 * 「服务端真实成功」而是 driver 错误，观测失去意义。
 */
[[maybe_unused]] mongo::MongoClientOptions BlockRuntimeConfig(std::size_t workers = 1)
{
    auto cfg = LiveRuntimeConfig(workers, 4);
    cfg.socket_timeout = std::chrono::milliseconds(15000);
    return cfg;
}

/**
 * 经集合句柄取回 owner 内部 runtime（读取真实生产状态观测用）。
 */
[[maybe_unused]] std::shared_ptr<mongo_detail::MongoRuntime> RuntimeOfColl(const std::shared_ptr<mongo::Collection>& h)
{
    return std::static_pointer_cast<mongo_detail::MongoCollImpl>(h)->Runtime();
}

[[maybe_unused]] long long NowNs()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

/**
 * 多文档数据面的命名空间隔离：每次运行独占命名空间 + RAII 清理
 * 每个 dp_* 与阻塞注入用例使用每次运行独占的 db/collection
 * （bbt_dp_<pid>_<seq>_<tag>.c），互不触碰共享 bbt_live 的任何文档；
 * 结束经 DpNsGuard 在成功与 BOOST_REQUIRE 异常路径上都 drop 自有
 * collection 并读回 list_collection_names 确认为空。client 经进程级
 * MongoPoolLease（MongoProcess.hpp 既有机制）借用，复用已建立的
 * instance/pool——mongocxx 类型仅测试侧使用，不进公开面。
 *
 * 清理失败必须让用例失败：清理动作收进 Finish()（noexcept、幂等），
 * 用例末尾显式 BOOST_CHECK(ns.Finish()) 断言；析构兜底调用 Finish()
 * 覆盖 BOOST_REQUIRE 异常展开路径，失败同时记入共享原子
 * g_dp_ns_cleanup_failed——日志不再能掩盖残留，析构自身不抛。
 */
std::atomic_bool g_dp_ns_cleanup_failed{false};

[[maybe_unused]] std::string DpDbName(const char* tag)
{
    static std::atomic_int seq{0};
    return "bbt_dp_" + std::to_string(::getpid()) + "_" + std::to_string(seq.fetch_add(1)) + "_" + tag;
}

class DpNsGuard {
public:
    explicit DpNsGuard(std::string dbname)
        : m_db(std::move(dbname))
    {
    }

    ~DpNsGuard() noexcept { (void)Finish(); }

    /**
     * drop 自有 collection 并读回确认为空；true=清理完成。任意失败
     * （缺 URI、pool 获取失败、drop 抛异常、读回仍列出集合）返回 false
     * 并置位 g_dp_ns_cleanup_failed。
     */
    bool Finish() noexcept
    {
        if (m_cleaned)
            return !m_failed;
        m_cleaned = true;
        const char* uri = EnvOr("BBT_TEST_MONGO_URI");
        if (uri == nullptr) {
            m_failed = true;
            g_dp_ns_cleanup_failed.store(true);
            return false;
        }

        /**
         * AcquireMongoPool 以 URI 为键复用进程级 instance/pool：同一 env
         * URI 本用例 owner 已建立过 lease，此处直接共享。
         */
        auto lease = mongo_detail::AcquireMongoPool(uri);
        if (!lease) {
            std::fprintf(stderr, "dp guard: acquire pool failed: %s\n", lease.error().message.c_str());
            m_failed = true;
            g_dp_ns_cleanup_failed.store(true);
            return false;
        }
        try {
            auto cli = lease.value()->pool.acquire();
            auto db = cli->database(m_db);
            db.collection("c").drop();
            bool gone = true;
            for (auto&& name : db.list_collection_names())
                if (name == "c")
                    gone = false;
            if (!gone) {
                std::fprintf(stderr, "dp guard: collection c still listed in %s\n", m_db.c_str());
                m_failed = true;
                g_dp_ns_cleanup_failed.store(true);
            }
        } catch (const std::exception& e) {
            std::fprintf(stderr, "dp guard: drop %s failed: %s\n", m_db.c_str(), e.what());
            m_failed = true;
            g_dp_ns_cleanup_failed.store(true);
        }
        return !m_failed;
    }

    const std::string& Name() const { return m_db; }

    DpNsGuard(const DpNsGuard&) = delete;
    DpNsGuard& operator=(const DpNsGuard&) = delete;

private:
    std::string m_db;
    bool m_cleaned = false;
    bool m_failed = false;
};

/**
 * 兜底断言：dp 用例的清理失败（含异常展开路径上析构记录的那部分）
 * 经共享原子暴露；每个 dp_* 用例末尾调用，保证清理失败无法静默变绿。
 */
[[maybe_unused]] void CheckDpCleanup()
{
    BOOST_CHECK_MESSAGE(!g_dp_ns_cleanup_failed.load(), "DpNsGuard 清理失败：自有命名空间可能残留（见 stderr 细节）");
}

/**
 * 唯一集合句柄：db 名每次运行独占，collection 固定 "c"。
 */
[[maybe_unused]] std::shared_ptr<mongo::Collection> DpColl(
    const std::shared_ptr<mongo::MongoClient>& db,
    const std::string& dbname)
{
    auto database = db->GetDatabase(dbname);
    BOOST_REQUIRE(database);
    auto h = database.value()->GetCollection("c");
    BOOST_REQUIRE(h);
    return std::move(h).value();
}

/**
 * 异步结果的堆所有权与失败路径收口
 *
 * 可能长驻的在途操作，状态一律 shared_ptr 堆所有权、协程按值捕获：即使某次
 * BOOST_REQUIRE 失败（Boost.Test 抛 execution_aborted）导致测试栈展开，协程
 * 仍只访问堆对象，不悬空。RunInCoroutine([&]{...}, budget) 超预算时同样会栈
 * 展开而协程仍活，故不用于承载这类操作。
 *
 * 在协程中执行 fn(state)：state 按值捕获；测试线程在有界窗口内等待 done。
 * 返回 false 表示未启动或超预算——调用方 fail closed（不得当作通过）。
 */
template <class State, class Fn> bool RunHeapOp(const std::shared_ptr<State>& st, Fn fn, int budget_ms = kBudgetMs)
{
    bool started = false;
    bbtco_noexcept(&started) [st, fn]() mutable {
        fn(*st);
        st->done.store(true);
    };
    if (!started)
        return false;
    return WaitUntil([&] { return st->done.load(); }, budget_ms);
}

/**
 * 析构即 join 的线程守卫：任何 BOOST_REQUIRE 失败展开时先 join 再继续，
 * 不以 detach 逃生、不因未 join 触发 std::terminate；join 会等 closer
 * 内部的真实收口（driver 物理返回）完成后才返回。
 */
class JoinGuard {
public:
    JoinGuard() = default;

    explicit JoinGuard(std::thread t)
        : m_t(std::move(t))
    {
    }

    void Join() noexcept
    {
        if (m_t.joinable())
            m_t.join();
    }

    ~JoinGuard() { Join(); }

    JoinGuard(const JoinGuard&) = delete;
    JoinGuard& operator=(const JoinGuard&) = delete;

private:
    std::thread m_t;
};

/**
 * 失败路径也必须收口 owner：析构即 Close（幂等 noexcept），保证已启动的
 * 在途 op 与 worker 归零；不抛异常、不掩盖原始失败。
 */
class OwnerCloseGuard {
public:
    explicit OwnerCloseGuard(std::shared_ptr<mongo::MongoClient> db)
        : m_db(std::move(db))
    {
    }

    ~OwnerCloseGuard()
    {
        if (m_db)
            (void)m_db->Close();
    }

    OwnerCloseGuard(const OwnerCloseGuard&) = delete;
    OwnerCloseGuard& operator=(const OwnerCloseGuard&) = delete;

private:
    std::shared_ptr<mongo::MongoClient> m_db;
};

/**
 * armed 后无论正常或异常离开作用域都显式解除 failpoint（只解除、不断言，
 * 不抛、不掩盖原失败）；后端阻塞由 blockTimeMS + times:1 双重有界。
 */
class FailpointGuard {
public:
    void Armed() noexcept { m_armed = true; }

    ~FailpointGuard()
    {
        if (m_armed)
            MongoExec(kFailpointOff);
    }

    FailpointGuard() = default;
    FailpointGuard(const FailpointGuard&) = delete;
    FailpointGuard& operator=(const FailpointGuard&) = delete;

private:
    bool m_armed = false;
};

std::atomic_bool g_prepared{false};

// clang-format off
}
// clang-format on

/**
 * live 套件无 BBT_TEST_MONGO_URI 时必须显式标记 Skipped，不能
 * 以退出码 0 冒充通过（CTest 会把 0 记为 Passed）。套件内每个 case 用
 * BOOST_TEST_MESSAGE("skip: ...")+return 提前返回；Boost.Test 默认日志
 * 级别下该消息不打印，SKIP_REGULAR_EXPRESSION 匹配不到文本。故在全局
 * fixture 构造时检测环境，无环境直接 std::exit(77)——配合 CTest
 * SKIP_RETURN_CODE=77 标为 Skipped，同时不伪造通过、也不进入任何用例。
 */
struct RequireLiveEnv {
    RequireLiveEnv()
    {
        const char* a = std::getenv("BBT_TEST_MONGO_URI");
        if (a == nullptr || a[0] == '\0') {
            std::fputs("mongo.live: BBT_TEST_MONGO_URI 未设置，标记 Skipped\n", stderr);
            std::exit(77);
        }
    }
};

BOOST_GLOBAL_FIXTURE(RequireLiveEnv);

/**
 * 进程寿命运行时：无 Stop/restart；实例持有者被 coroutine 故意泄漏，
 * 静态退出期不析构 Scheduler，测试侧不做任何 Stop 收尾。
 */
BOOST_AUTO_TEST_SUITE(mongo_live)

BOOST_AUTO_TEST_CASE(t_setup_scheduler)
{
    auto* cfg = bbt::coroutine::detail::GlobalConfig::GetInstance().get();
    cfg->m_cfg_static_thread_num = 4;
    cfg->m_cfg_stack_size = 1024 * 256;
    g_scheduler->Start(SCHE_START_OPT_SCHE_THREAD);
    BOOST_REQUIRE(g_scheduler->IsInitialized());
    g_prepared.store(true);
}

BOOST_AUTO_TEST_CASE(t_owner_multi_collection_live)
{
    if (!LiveEnabled() || !PhaseIs('A')) {
        BOOST_TEST_MESSAGE("skip: 需要 BBT_TEST_MONGO_URI 且 PHASE=A");
        return;
    }

    /**
     * docs/decisions/0007-mongo-owner-handles.md live 验收：一个 owner（2 worker）上两个集合句柄并行
     * 真实 CRUD，共享同一组执行资源。
     */
    auto d = mongo::MongoClient::Create(LiveRuntimeConfig(2, 16));
    BOOST_REQUIRE(d);
    auto db = std::move(d).value();
    BOOST_REQUIRE(db->Start());
    auto ha = db->GetDatabase("bbt_live").value()->GetCollection("c");
    auto hb = db->GetDatabase("bbt_live").value()->GetCollection("c2");
    BOOST_REQUIRE(ha && hb);
    auto ca = ha.value();
    auto cb = hb.value();

    /**
     * 两个集合各做一次真实写读回：数据不串集合（c 写 "a"、c2 写 "b"）。
     */
    const mongo::Document da = JsonDoc(R"({"_id":"bbt:t:own:a","v":"a"})");
    const mongo::Document db_ = JsonDoc(R"({"_id":"bbt:t:own:b","v":"b"})");
    const mongo::Document fa = JsonDoc(R"({"_id":"bbt:t:own:a"})");
    const mongo::Document fb = JsonDoc(R"({"_id":"bbt:t:own:b"})");

    std::atomic_int ok{0};
    std::atomic_int errs{0};
    bool s1 = false, s2 = false;
    bbtco_noexcept(&s1) [&]() {
        if (bbt_co_await ca->InsertOne(da, Opt(3000))) {
            auto g = bbt_co_await ca->FindOne(fa, Opt(3000));
            if (g && g.value().has_value()) {
                auto fv = FieldString(*g.value(), "v");
                if (fv && *fv == "a")
                    ok.fetch_add(1);
                else
                    errs.fetch_add(1);
            } else
                errs.fetch_add(1);
            auto d = bbt_co_await ca->DeleteOne(fa, Opt(3000));
            if (!d || !d.value().deleted_count || *d.value().deleted_count != 1u)
                errs.fetch_add(1);
        } else
            errs.fetch_add(1);
    };
    bbtco_noexcept(&s2) [&]() {
        if (bbt_co_await cb->InsertOne(db_, Opt(3000))) {
            auto g = bbt_co_await cb->FindOne(fb, Opt(3000));
            if (g && g.value().has_value()) {
                auto fv = FieldString(*g.value(), "v");
                if (fv && *fv == "b")
                    ok.fetch_add(1);
                else
                    errs.fetch_add(1);
            } else
                errs.fetch_add(1);
            auto d = bbt_co_await cb->DeleteOne(fb, Opt(3000));
            if (!d || !d.value().deleted_count || *d.value().deleted_count != 1u)
                errs.fetch_add(1);
        } else
            errs.fetch_add(1);
    };
    BOOST_REQUIRE(s1 && s2);
    BOOST_REQUIRE(WaitUntil([&] { return ok.load() == 2; }, 20000));
    BOOST_CHECK_EQUAL(errs.load(), 0);

    (void)ca->Close();
    (void)cb->Close();
    (void)db->Close();
    BOOST_REQUIRE(WaitUntil([&] { return db->IsClosed(); }, 15000));
    BOOST_CHECK(db->IsClosed());
}

/**
 * 公开 BSON 入口的真实后端闭环：FromJson 构造 → InsertOne → FindOne →
 * 类型化 getter + ToJson（canonical）→ DeleteOne → 读回未命中。只用公开头
 * （<bbt/infra/mongo/Bson.hpp> / <bbt/infra/mongo/MongoClient.hpp>）与公开 target，
 * 不引入 bsoncxx 类型；「只含公开头」的隔离编译证据由 mongo_client_example
 * 提供，本 TU 仍包含 bbt/infra/mongo/detail 内部头供其它用例使用。
 */
BOOST_AUTO_TEST_CASE(t_public_bson_api_live)
{
    if (!LiveEnabled() || !PhaseIs('A')) {
        BOOST_TEST_MESSAGE("skip: 需要 BBT_TEST_MONGO_URI 且 PHASE=A");
        return;
    }
    auto d = mongo::MongoClient::Create(LiveRuntimeConfig(2, 16));
    BOOST_REQUIRE(d);
    auto db = std::move(d).value();
    BOOST_REQUIRE(db->Start());
    auto h = db->GetDatabase("bbt_live").value()->GetCollection("bson_api");
    BOOST_REQUIRE(h);
    auto coll = h.value();

    struct BsonApiState {
        std::optional<result<WriteResult>> inserted;
        std::optional<result<std::optional<mongo::Document>>> found;
        std::optional<result<WriteResult>> deleted;
        std::optional<result<std::optional<mongo::Document>>> miss;
        std::string json;
        std::string tag;
        std::int64_t n = 0;
        double ratio = 0.0;
        bool ok = false;
    };

    auto state = std::make_shared<BsonApiState>();
    const bool ran = RunInCoroutine([coll, state] {
        auto doc = mongo::Document::FromJson(R"({"_id":"bbt:t:bsonapi","tag":"hello","n":7,"ratio":1.5,"ok":true})");
        if (!doc) {
            state->inserted.emplace(result<WriteResult>::err(std::move(doc).error()));
            return;
        }
        auto filter = mongo::Document::FromJson(R"({"_id":"bbt:t:bsonapi"})");
        if (!filter) {
            state->inserted.emplace(result<WriteResult>::err(std::move(filter).error()));
            return;
        }
        state->inserted.emplace(bbt_co_await coll->InsertOne(doc.value(), Opt(5000)));
        auto found = bbt_co_await coll->FindOne(filter.value(), Opt(5000));
        state->found.emplace(found);
        if (found && found.value()) {
            const auto& got = *found.value();
            if (auto n = got.Get<std::int64_t>("n"); n)
                state->n = n.value();
            if (auto ratio = got.Get<double>("ratio"); ratio)
                state->ratio = ratio.value();
            if (auto ok = got.Get<bool>("ok"); ok)
                state->ok = ok.value();
            if (auto tag = got.Get<std::string>("tag"); tag)
                state->tag = tag.value();
            if (auto json = got.ToJson(); json)
                state->json = json.value();
        }
        state->deleted.emplace(bbt_co_await coll->DeleteOne(filter.value(), Opt(5000)));

        /**
         * 删除后读回：未命中是 ok(nullopt)，与错误分支区分。
         */
        state->miss.emplace(bbt_co_await coll->FindOne(filter.value(), Opt(5000)));
    });
    BOOST_REQUIRE(ran);

    /**
     * 断言式错误信息只在失败分支取 error()（result 在 ok 分支取 error() 会抛）。
     */
    BOOST_REQUIRE(state->inserted);
    if (!static_cast<bool>(*state->inserted))
        BOOST_FAIL("InsertOne 失败: " << state->inserted->error().message);
    BOOST_REQUIRE(state->found);
    if (!static_cast<bool>(*state->found))
        BOOST_FAIL("FindOne 失败: " << state->found->error().message);
    BOOST_REQUIRE(state->found->value().has_value());
    const mongo::Document& got = *state->found->value();
    BOOST_CHECK(got.Has("tag"));
    BOOST_CHECK_EQUAL(state->n, 7);
    BOOST_CHECK(state->ratio == 1.5);
    BOOST_CHECK(state->ok);
    BOOST_CHECK_EQUAL(state->tag, "hello");
    BOOST_CHECK(state->json.find("$numberInt") != std::string::npos);
    BOOST_REQUIRE(state->deleted);
    if (!static_cast<bool>(*state->deleted))
        BOOST_FAIL("DeleteOne 失败: " << state->deleted->error().message);
    BOOST_CHECK_EQUAL(*state->deleted->value().deleted_count, 1u);
    BOOST_REQUIRE(state->miss);
    if (!static_cast<bool>(*state->miss))
        BOOST_FAIL("删除后 FindOne 失败: " << state->miss->error().message);
    BOOST_CHECK(!state->miss->value().has_value());

    (void)coll->Close();
    (void)db->Close();
    BOOST_REQUIRE(WaitUntil([&] { return db->IsClosed(); }, 15000));
    BOOST_CHECK(db->IsClosed());
}

BOOST_AUTO_TEST_CASE(t_owning_raw_replies_live)
{
    if (!PhaseIs('A'))
        return;
    DpNsGuard ns{DpDbName("raw")};
    auto client = mongo::MongoClient::Create(LiveRuntimeConfig()).value();
    BOOST_REQUIRE(client->Start());
    auto db = client->GetDatabase(ns.Name()).value();
    auto coll = db->GetCollection("c").value();

    struct Replies {
        std::string error;
        mongo::WriteResult bulk;
        mongo::ListCollectionNamesResult names;
        mongo::ListIndexesResult indexes;
        mongo::CursorBatch first, buffered, last, exhausted, empty;
    };

    auto replies = std::make_shared<Replies>();
    BOOST_REQUIRE(RunInCoroutine([db, coll, replies] {
        const auto take = [](auto result) {
            if (!result)
                throw std::runtime_error(result.error().message);
            return std::move(result).value();
        };
        try {
            using Kind = mongo::WriteModel::Kind;
            std::vector<mongo::WriteModel> models;
            for (int i = 0; i != 5; ++i)
                models.push_back({Kind::InsertOne, {}, JsonDoc("{\"_id\":" + std::to_string(i) + "}")});
            models.push_back({Kind::UpdateOne, JsonDoc(R"({"_id":0})"), JsonDoc(R"({"$set":{"tag":1}})")});
            replies->bulk = take(bbt_co_await coll->BulkWrite(models, {}, Opt()));
            replies->names = take(bbt_co_await db->ListCollectionNames(Opt()));
            replies->indexes = take(bbt_co_await coll->ListIndexes(Opt()));

            mongo::AggregateOptions aggregate;
            aggregate.pipeline = {JsonDoc(R"({"$sort":{"_id":1}})")};
            aggregate.batch_size = 3;
            auto cursor = take(bbt_co_await coll->Aggregate(aggregate, Opt()));
            replies->first = take(bbt_co_await cursor->NextBatch({1}, Opt()));
            replies->buffered = take(bbt_co_await cursor->NextBatch({1}, Opt()));
            replies->last = take(bbt_co_await cursor->NextBatch({8}, Opt()));
            replies->exhausted = take(bbt_co_await cursor->NextBatch({8}, Opt()));
            auto empty = take(bbt_co_await coll->Find(JsonDoc(R"({"_id":-1})"), {}, Opt()));
            replies->empty = take(bbt_co_await empty->NextBatch({}, Opt()));
        } catch (const std::exception& error) {
            replies->error = error.what();
        }
    }));
    coll->Close();
    BOOST_REQUIRE(client->Close());
    BOOST_REQUIRE(WaitUntil([&] { return client->IsClosed(); }));
    BOOST_REQUIRE(ns.Finish());
    BOOST_REQUIRE_MESSAGE(replies->error.empty(), replies->error);

    const auto view = [](const mongo::Document& doc) {
        BOOST_REQUIRE(!doc.Bytes().empty());
        const bsoncxx::document::view raw{doc.Bytes().data(), doc.Bytes().size()};
        BOOST_REQUIRE(raw["ok"]);
        BOOST_CHECK_EQUAL(raw["ok"].get_double().value, 1.0);
        return raw;
    };
    const auto envelope = [&](const mongo::Document& doc, const char* batch) {
        const auto raw = view(doc);
        BOOST_REQUIRE(raw["cursor"]);
        const auto cursor = raw["cursor"].get_document().value;
        BOOST_REQUIRE(cursor["id"] && cursor["ns"] && cursor[batch]);
        BOOST_CHECK(cursor["ns"].get_string().value.find(ns.Name()) == 0);
        return cursor;
    };
    BOOST_REQUIRE_EQUAL(replies->names.names.size(), 1u);
    BOOST_CHECK_EQUAL(replies->names.names.front(), "c");
    BOOST_REQUIRE_EQUAL(replies->names.raw_replies.size(), 1u);
    const auto names = envelope(replies->names.raw_replies.front(), "firstBatch")["firstBatch"].get_array().value;
    BOOST_CHECK_EQUAL(std::distance(names.begin(), names.end()), 1);
    BOOST_REQUIRE_EQUAL(replies->indexes.indexes.size(), 1u);
    BOOST_CHECK_EQUAL(replies->indexes.indexes.front().name, "_id_");
    BOOST_REQUIRE_EQUAL(replies->indexes.raw_replies.size(), 1u);
    (void)envelope(replies->indexes.raw_replies.front(), "firstBatch");

    BOOST_REQUIRE(replies->bulk.acknowledged && replies->bulk.raw_reply);
    BOOST_REQUIRE_EQUAL(replies->bulk.additional_raw_replies.size(), 1u);
    BOOST_CHECK_EQUAL(view(*replies->bulk.raw_reply)["n"].get_int32().value, 5);
    BOOST_CHECK_EQUAL(view(replies->bulk.additional_raw_replies.front())["nModified"].get_int32().value, 1);

    BOOST_REQUIRE_EQUAL(replies->first.documents.size(), 1u);
    const auto first = envelope(replies->first.raw_reply, "firstBatch");
    const auto first_batch = first["firstBatch"].get_array().value;
    BOOST_CHECK_NE(first["id"].get_int64().value, 0);
    BOOST_CHECK_EQUAL(std::distance(first_batch.begin(), first_batch.end()), 3);
    BOOST_REQUIRE_EQUAL(replies->buffered.documents.size(), 1u);
    BOOST_CHECK(replies->buffered.raw_reply.Bytes().empty());
    BOOST_REQUIRE_EQUAL(replies->last.documents.size(), 3u);
    BOOST_CHECK(replies->last.exhausted);
    const auto last = envelope(replies->last.raw_reply, "nextBatch");
    BOOST_CHECK_EQUAL(last["id"].get_int64().value, 0);
    BOOST_CHECK(replies->exhausted.raw_reply.Bytes().empty());
    BOOST_CHECK(replies->empty.exhausted && replies->empty.documents.empty());
    const auto empty = envelope(replies->empty.raw_reply, "firstBatch")["firstBatch"].get_array().value;
    BOOST_CHECK(empty.begin() == empty.end());
}

/**
 * 真实后端可观察在途命令的 deadline 超时。
 * - failCommand(blockConnection) 让目标 insert 真正停在服务端应答上，
 * waitForFailPoint 握手（timesEntered = 本次 arm 返回 count + 1）确认
 * 「命令已进入该阻塞」，不靠 sleep 猜测在途；
 * - 此时 driver 调用仍占用执行槽，CallOptions.deadline 到点只交付一次逻辑
 * 终态 TimedOut，不冒充物理收口；
 * - 服务端阻塞结束后 driver 返回真实成功：迟到结果只消费不交付，客户端
 * 逻辑终态仍是 TimedOut，而该 insert 已在后端生效（两者同时成立）；
 * - 原 owner 恢复真实 CRUD（worker 已释放，未进入关闭态）。
 * 所有异步状态堆所有权 + 协程按值捕获（栈展开不悬空）；owner/failpoint 由
 * RAII 守卫在任意失败路径收口。
 */

BOOST_AUTO_TEST_SUITE_END()
