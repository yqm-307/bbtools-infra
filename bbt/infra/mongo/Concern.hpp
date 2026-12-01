/**
 * @file Concern.hpp
 * @brief read/write concern 与 read preference 的 owning 值类型及层级覆盖规则。
 *
 * 覆盖规则固定为「单次调用 > session/transaction > collection > database > client
 * 默认值」：每一层只覆盖自己显式给出的字段，空字段表示继承下一层。当前公共面
 * Collection/Database 句柄与单次调用选项不携带 concern 配置，这两层视为继承；
 * 层级组合经 ResolveConcernPrecedence 逐字段合成，session/transaction 内部使用。
 */
#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <bbt/infra/Result.hpp>

namespace bbt::infra::mongo {

/**
 * @brief read concern 的确认级别。
 */
enum class ReadConcernLevel {
    Local,
    Available,
    Majority,
    Linearizable,
    Snapshot,
};

/**
 * @brief read concern；作为 std::optional<ReadConcern> 出现时表示该层显式给出。
 */
struct ReadConcern {
    ReadConcernLevel level = ReadConcernLevel::Local;
};

/**
 * @brief write concern。
 *
 * nodes 与 majority 都未设置表示不显式给 w（继承）；两者互斥，同时给出为
 * InvalidArgument。nodes 为 0 表示 unacknowledged 写（服务端不确认），对应
 * WriteResult::acknowledged == false 的既有契约。
 */
struct WriteConcern {
    std::optional<std::uint32_t> nodes{};
    bool majority = false;
    std::optional<std::chrono::milliseconds> timeout{};
    std::optional<bool> journal{};
};

/**
 * @brief read preference 模式。
 */
enum class ReadPreferenceMode { Primary, PrimaryPreferred, Secondary, SecondaryPreferred, Nearest };

/**
 * @brief read preference 的 tag set 项。
 */
struct ReadPreferenceTag {
    std::string name;
    std::string value;
};

/**
 * @brief read preference：模式、tag set 与 maxStalenessSeconds。
 *
 * max_staleness 依据驱动/服务端约束要求 ≥ 90 秒（SMPC 规则），违规在接纳前
 * InvalidArgument。
 */
struct ReadPreference {
    ReadPreferenceMode mode = ReadPreferenceMode::Primary;
    std::vector<ReadPreferenceTag> tags{};
    std::optional<std::chrono::seconds> max_staleness{};
};

/**
 * @brief 一层「显式给出的 concern 字段」；全部空字段表示该层整体继承。
 */
struct ConcernOptions {
    std::optional<ReadConcern> read_concern{};
    std::optional<WriteConcern> write_concern{};
    std::optional<ReadPreference> read_preference{};
};

/**
 * @brief 校验单层 concern 配置的内部一致性。
 * @return majority 与 nodes 同给、tag 名/值为空或 max_staleness 越界返回 InvalidArgument。
 */
inline result<void> ValidateConcernOptions(const ConcernOptions& options)
{
    if (options.write_concern) {
        const auto& wc = *options.write_concern;
        if (wc.majority && wc.nodes)
            return result<void>::err(MakeError(
                ErrorCode::InvalidArgument, "mongo write concern: nodes and majority are mutually exclusive"));
    }
    if (options.read_preference) {
        const auto& rp = *options.read_preference;
        for (const auto& tag : rp.tags) {
            if (tag.name.empty() || tag.value.empty())
                return result<void>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo read preference: tag name and value must be set"));
        }
        if (rp.max_staleness && *rp.max_staleness < std::chrono::seconds{90})
            return result<void>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo read preference: max_staleness must be >= 90s"));
    }
    return result<void>::ok();
}

/**
 * @brief 逐字段合成两层覆盖：内层显式给出的字段胜出，其余取外层。
 *
 * 「单次调用 > session/transaction > collection > database > client 默认值」
 * 由本函数从内到外逐层调用实现；两层都显式给出同一字段时取内层，两层都空
 * 时保持为空（继续继承）。
 */
inline ConcernOptions ResolveConcernPrecedence(const ConcernOptions& inner, const ConcernOptions& outer)
{
    ConcernOptions out = outer;
    if (inner.read_concern)
        out.read_concern = inner.read_concern;
    if (inner.write_concern)
        out.write_concern = inner.write_concern;
    if (inner.read_preference)
        out.read_preference = inner.read_preference;
    return out;
}

// clang-format off
}
// clang-format on
