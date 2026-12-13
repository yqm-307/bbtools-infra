#pragma once

#include <atomic>
#include <memory>
#include <optional>

#include <mongocxx/v1/cursor.hpp>
#include <mongocxx/v1/pool.hpp>

#include <bbt/infra/mongo/Aggregate.hpp>
#include <bbt/infra/mongo/detail/MongoDetail.hpp>

namespace bbt::infra::mongo_detail {
struct MongoCursorState {
    MongoTarget target;
    mongo::Document filter;
    mongo::FindOptions find_options;
    std::optional<mongo::AggregateOptions> aggregate;

    /* 创建成功时发布；driver 对象只在该 worker 上访问和释放。 */
    std::size_t worker_affinity = 0;
    std::atomic_bool closed{false};
    std::atomic_bool released{false};
    bool exhausted = false;

    /* 创建时的 find/aggregate 回复交给第一次 NextBatch（即使没有匹配文档）。 */
    std::vector<mongo::Document> initial_replies;

    std::optional<mongocxx::v1::pool::entry> lease;
    std::unique_ptr<mongocxx::v1::cursor> cursor;
    std::optional<mongocxx::v1::cursor::iterator> position;
};

// clang-format off
}
// clang-format on
