/**
 * Mongo change stream 的 detail 状态：driver change stream 与 pool entry
 * 固定在一个 worker 上（创建成功时发布 worker_affinity），stream/lease 只在
 * 该 worker 访问和释放。仅供 bbt/infra/mongo/detail/ 实现使用，不进公开面。
 */
#pragma once

#include <atomic>
#include <forward_list>
#include <memory>
#include <optional>

#include <mongocxx/v1/change_stream.hpp>
#include <mongocxx/v1/pool.hpp>

#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/detail/MongoDetail.hpp>

namespace bbt::infra::mongo_detail {

struct MongoChangeStreamState {

    /*
     * collection 为空是 database 级 watch，database 也为空是 client 级 watch。
     */
    MongoTarget target;
    mongo::ChangeStreamOptions options;

    /* 创建成功时发布；driver stream 只在该 worker 上访问和释放。 */
    std::size_t worker_affinity = 0;
    std::atomic_bool closed{false};
    std::atomic_bool released{false};
    std::optional<mongocxx::v1::pool::entry> lease;
    std::unique_ptr<mongocxx::v1::change_stream> stream;
};

/**
 * 固定到单个 worker 的 change stream 状态列表；worker loop 持有并按 closed 释放。
 */
using WorkerStreams = std::forward_list<std::shared_ptr<MongoChangeStreamState>>;

// clang-format off
}
// clang-format on
