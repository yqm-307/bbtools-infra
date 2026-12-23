/**
 * @file ChangeStream.hpp
 * @brief Mongo change stream 的流式句柄：批次/关闭/worker 亲和与 Cursor 同模型。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/mongo/Types.hpp>

namespace bbt::infra::mongo_detail {
class MongoRuntime;
class MongoCollImpl;
struct MongoChangeStreamState;
// clang-format off
}
// clang-format on

namespace bbt::infra::mongo {

class MongoClient;
class Database;
class Collection;

/**
 * @brief change stream 装配选项。
 *
 * resume_after/start_after 接受上一次流给出的 owning resume token（作为
 * Document 字节）；pipeline 为有序 stage 序列；batch_size 为服务端初始批次
 * 大小（0 用适配器默认）。max_await_time 是服务端 getMore 的最大等待，
 * 也是本句柄单次 Next 在 worker 上的有界上界来源。
 */
struct ChangeStreamOptions {
    std::vector<Document> pipeline{};
    std::optional<std::string> full_document{};
    std::optional<std::string> full_document_before_change{};
    Document resume_after{};
    Document start_after{};
    std::optional<std::chrono::milliseconds> max_await_time{};
    std::size_t batch_size = 0;
    Document collation{};
};

/**
 * @brief 单次 Next 的返回：change event 与 owning resume token。
 *
 * event 为空表示本轮等待内暂无事件——change stream 不耗尽，调用方可继续 Next。
 * resume_token 是 driver resume token 的整字节 owning 拷贝，可直接回填
 * ChangeStreamOptions::resume_after/start_after；driver 侧暂不可用时为空。
 */
struct ChangeEvent {
    std::optional<Document> event{};
    std::optional<Bson> resume_token{};
};

/**
 * @brief change stream 句柄：driver stream 固定在一个 worker 上读取。
 *
 * 读取可能长时间等待（受 max_await_time 与 socket 超时约束）；driver 侧不可
 * 恢复错误、取消或 deadline 之后本句柄封口——worker 可能已消费未交付的事件，
 * 续读需要用已发布的 resume token 另起新流。infra 不做事件分发、重放或
 * 业务重试。Close 幂等；析构只请求释放，不等待。
 */
class ChangeStream final {
public:
    BBT_INFRA_API ~ChangeStream();
    ChangeStream(const ChangeStream&) = delete;
    ChangeStream& operator=(const ChangeStream&) = delete;

    /**
     * @brief 读取下一个事件；等待内暂无事件时 event 为空。
     */
    BBT_INFRA_API bbt_co_async result<ChangeEvent> Next(const CallOptions& call);

    /**
     * @brief 封口并请求固定 worker 释放 driver stream，不等待资源释放；reason 保留接口一致性，不改变已接纳操作的结果。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * @brief 只读查询本句柄是否已逻辑封口。
     */
    BBT_INFRA_API bool IsClosed() const noexcept;

private:
    friend class MongoClient;
    friend class Database;
    friend class Collection;
    friend class mongo_detail::MongoCollImpl;
    ChangeStream(
        std::shared_ptr<MongoClient> client,
        std::shared_ptr<mongo_detail::MongoRuntime> runtime,
        std::shared_ptr<mongo_detail::MongoChangeStreamState> state);
    std::shared_ptr<MongoClient> m_client;
    std::shared_ptr<mongo_detail::MongoRuntime> m_runtime;
    std::shared_ptr<mongo_detail::MongoChangeStreamState> m_state;
};

// clang-format off
}
// clang-format on
