#include "bbt/infra/mongo/detail/MongoProcess.hpp"

#include "bbt/infra/mongo/detail/MongoDetail.hpp"

#include <mongocxx/v1/apm.hpp>
#include <mongocxx/v1/events/command_succeeded.hpp>
#include <stdexcept>

namespace bbt::infra::mongo_detail {

namespace {

thread_local MongoReplyCapture* g_reply_capture = nullptr;

mongocxx::v1::pool::options ReplyMonitoringOptions()
{
    mongocxx::v1::apm apm;
    apm.on_command_succeeded([](const mongocxx::v1::events::command_succeeded& event) noexcept {
        if (!g_reply_capture)
            return;
        const auto command = event.command_name();
        MongoReplyCapture::Record({command.data(), command.size()}, event.reply());
    });
    mongocxx::v1::client::options client;
    client.apm_opts(std::move(apm));
    return mongocxx::v1::pool::options{std::move(client)};
}

/**
 * 进程级注册表：instance 强引用 + URI → pool lease 弱引用表。
 * 静态生存期问题经 lease 内 instance 强引用化解——即便注册表先析构，
 * 存活 lease 也保证 instance 晚于 pool 销毁。
 */
struct MongoProcessState {
    std::mutex mtx;
    std::shared_ptr<mongocxx::v1::instance> instance;
    std::unordered_map<std::string, std::weak_ptr<MongoPoolLease>> pools;
};

MongoProcessState& ProcessState()
{
    static MongoProcessState state;
    return state;
}

// clang-format off
}
// clang-format on

MongoReplyCapture::MongoReplyCapture(Kind kind) noexcept :
    m_kind(kind),
    m_previous(g_reply_capture)
{
    g_reply_capture = this;
}

MongoReplyCapture::~MongoReplyCapture()
{
    g_reply_capture = m_previous;
}

bool MongoReplyCapture::Matches(std::string_view command) const noexcept
{
    switch (m_kind) {
    case Kind::ListCollections:
        return command == "listCollections" || command == "getMore";
    case Kind::ListIndexes:
        return command == "listIndexes" || command == "getMore";
    case Kind::BulkWrite:
        return command == "insert" || command == "update" || command == "delete";
    case Kind::Cursor:
        return command == "find" || command == "aggregate" || command == "getMore";
    }
    return false;
}

void MongoReplyCapture::Record(std::string_view command, bsoncxx::v1::document::view reply) noexcept
{
    auto* capture = g_reply_capture;
    if (!capture || capture->m_error || !capture->Matches(command))
        return;
    try {

        /* 完整信封与文档预算分开，防止大量 getMore 信封导致内存无界增长。 */
        constexpr auto max_reply_bytes = 4 * mongo::kMongoLimitsMaxFindResultBytes;

        if (reply.length() > max_reply_bytes - capture->m_bytes)
            throw std::length_error("mongo: command replies exceed BSON budget");
        capture->m_replies.push_back(DocOf(reply));
        capture->m_bytes += reply.length();
    } catch (...) {

        /**
         * 异常不能越过 driver 的 C 回调；由 worker 在同步调用返回后处理。
         */
        capture->m_error = std::current_exception();
    }
}

std::vector<mongo::Document> MongoReplyCapture::Take()
{
    if (m_error)
        std::rethrow_exception(m_error);
    return std::move(m_replies);
}

result<std::shared_ptr<MongoPoolLease>> AcquireMongoPool(const std::string& effective_uri)
{
    auto& state = ProcessState();
    std::lock_guard<std::mutex> lk(state.mtx);

    /**
     * 顺手回收已失效槽位，distinct URI 计数只算存活 lease。
     */
    for (auto it = state.pools.begin(); it != state.pools.end();) {
        if (it->second.expired())
            it = state.pools.erase(it);
        else
            ++it;
    }
    const auto found = state.pools.find(effective_uri);
    if (found != state.pools.end()) {
        if (auto lease = found->second.lock())
            return result<std::shared_ptr<MongoPoolLease>>::ok(std::move(lease));
        state.pools.erase(found);
    }
    if (state.pools.size() >= kMongoMaxPools)
        return result<std::shared_ptr<MongoPoolLease>>::err(
            MakeError(ErrorCode::InvalidArgument, "mongo: distinct effective uri count exceeds process pool limit"));

    try {
        if (!state.instance)
            state.instance = std::make_shared<mongocxx::v1::instance>();
        mongocxx::v1::uri uri{bsoncxx::v1::stdx::string_view{effective_uri}};
        auto lease = std::make_shared<MongoPoolLease>(state.instance, std::move(uri));
        state.pools.emplace(effective_uri, lease);
        return result<std::shared_ptr<MongoPoolLease>>::ok(std::move(lease));
    } catch (const mongocxx::v1::exception& e) {
        return result<std::shared_ptr<MongoPoolLease>>::err(ClassifyDriverError(e, "mongo: init driver pool"));
    } catch (const std::exception& e) {
        return result<std::shared_ptr<MongoPoolLease>>::err(
            MakeError(ErrorCode::InternalError, std::string("mongo: init driver pool: ") + e.what()));
    }
}

// clang-format off
}
// clang-format on

namespace bbt::infra::mongo_detail {

MongoPoolLease::MongoPoolLease(std::shared_ptr<mongocxx::v1::instance> inst, mongocxx::v1::uri u) :
    instance(std::move(inst)),
    pool(u, ReplyMonitoringOptions())
{
}

mongocxx::v1::pool::entry MongoPoolLease::Acquire()
{
    return pool.acquire();
}

// clang-format off
}
// clang-format on
