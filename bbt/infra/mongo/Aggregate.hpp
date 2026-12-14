/**
 * @brief Mongo 聚合管线的 owning 选项。
 */
#pragma once

#include <variant>
#include <vector>
#include <bbt/infra/mongo/MongoTypes.hpp>

namespace bbt::infra::mongo {

/**
 * @brief Mongo 聚合管线的执行选项与阶段序列。
 */
struct AggregateOptions {
    std::vector<Document> pipeline;

    /* 服务端批次大小；0 使用适配器默认值。 */
    std::size_t batch_size = 0;
    std::optional<bool> allow_disk_use{};
    std::optional<bool> bypass_document_validation{};
    std::optional<std::string> comment{};
    std::variant<std::monostate, std::string, Document> hint{};
    Document collation{};
    Document let{};

    /* 未设置时沿用客户端的 socket timeout 作为服务端 maxTimeMS 默认值。 */
    std::optional<std::chrono::milliseconds> max_time{};
};

// clang-format off
}
// clang-format on
