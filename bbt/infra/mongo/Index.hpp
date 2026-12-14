/**
 * @brief Mongo 索引定义与拥有型管理回执。
 */
#pragma once

#include <bbt/infra/mongo/MongoTypes.hpp>

namespace bbt::infra::mongo {

/**
 * @brief 创建索引时的可选属性（名称、唯一性、稀疏性、TTL、部分过滤与文本语言配置）。
 */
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

/**
 * @brief 单个索引的键规格与选项定义。
 */
struct IndexModel {

    /* 复合索引保留键顺序；文本索引键使用字符串 `text`。 */
    Document keys;
    IndexOptions options;
};

/**
 * @brief CreateIndex 的返回结果：实际索引名与完整命令回执。
 */
struct CreateIndexResult {
    std::string name;
    Document raw_reply;
};

/**
 * @brief 单个已有索引的名称与规格文档。
 */
struct IndexInfo {
    std::string name;
    Document specification;
};

/**
 * @brief ListIndexes 的返回结果：索引列表与完整命令回执。
 */
struct ListIndexesResult {
    std::vector<IndexInfo> indexes;

    /* 完整 listIndexes 和后续 getMore 回复，按接收顺序。 */
    std::vector<Document> raw_replies;
};

// clang-format off
}
// clang-format on
