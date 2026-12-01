/**
 * @brief Mongo 聚合管线的 owning 选项。
 */
#pragma once

#include <vector>
#include <bbt/infra/mongo/MongoTypes.hpp>

namespace bbt::infra::mongo {

struct AggregateOptions {
    std::vector<Document> pipeline;

    /* 服务端批次大小；0 使用适配器默认值。 */
    std::size_t batch_size = 0;
};

// clang-format off
}
// clang-format on