/**
 * @brief 批量写入的 worker 侧驱动适配。
 */
#pragma once

#include <bbt/infra/mongo/detail/MongoDetail.hpp>
#include <mongocxx/v1/collection-fwd.hpp>

namespace bbt::infra::mongo_detail {

struct MongoOp;
result<MongoOpOutcome> RunBulkWrite(mongocxx::v1::collection& coll, const MongoOp& op);
void AddBulkErrorDetails(Error& error, bsoncxx::v1::document::view raw, const MongoOp& op);

// clang-format off
}
// clang-format on
