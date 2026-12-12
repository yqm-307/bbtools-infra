/**
 * @brief Mongo 索引定义与拥有型管理回执。
 */
#pragma once

#include <bbt/infra/mongo/MongoTypes.hpp>

namespace bbt::infra::mongo {

struct IndexOptions {
    std::optional<std::string> name;
    std::optional<bool> unique;
    std::optional<bool> sparse;
    std::optional<std::uint32_t> expire_after_seconds;
    Document partial_filter_expression;
    Document weights;
    std::optional<std::string> default_language;
    std::optional<std::string> language_override;
};

struct IndexModel {

    /* 复合索引保留键顺序；文本索引键使用字符串 `text`。 */
    Document keys;
    IndexOptions options;
};

struct CreateIndexResult {
    std::string name;
    Document raw_reply;
};

struct IndexInfo {
    std::string name;
    Document specification;
};

struct ListIndexesResult {
    std::vector<IndexInfo> indexes;

    /* 完整 listIndexes 和后续 getMore 回复，按接收顺序。 */
    std::vector<Document> raw_replies;
};

// clang-format off
}
// clang-format on
