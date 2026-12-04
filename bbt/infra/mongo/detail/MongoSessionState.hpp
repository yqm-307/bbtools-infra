/**
 * Mongo session 的 detail 状态：driver session 与 pool entry 固定在一个
 * worker 上（创建成功时发布 worker_affinity），session/lease 只在该 worker
 * 访问和释放。仅供 bbt/infra/mongo/detail/ 实现使用，不安装、不进公开面。
 */
#pragma once

#include <atomic>
#include <forward_list>
#include <memory>
#include <optional>

#include <mongocxx/v1/client_session.hpp>
#include <mongocxx/v1/pool.hpp>

#include <bbt/infra/mongo/Session.hpp>

namespace bbt::infra::mongo_detail {

struct MongoSessionState {
    mongo::SessionOptions options;

    /* 创建成功时发布；driver session 只在该 worker 上访问和释放。 */
    std::size_t worker_affinity = 0;
    std::atomic_bool closed{false};
    std::atomic_bool released{false};
    std::optional<mongocxx::v1::pool::entry> lease;
    std::optional<mongocxx::v1::client_session> session;
};

/**
 * 固定到单个 worker 的 session 状态列表；worker loop 持有并按 closed 释放。
 */
using WorkerSessions = std::forward_list<std::shared_ptr<MongoSessionState>>;

// clang-format off
}
// clang-format on
