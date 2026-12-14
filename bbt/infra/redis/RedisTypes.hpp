/**
 * @file RedisTypes.hpp
 * @brief Redis 命令选项、返回值与装配值；不依赖具体客户端或网络实现。
 */
#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include <bbt/infra/net/Address.hpp>

namespace bbt::infra::redis {

/**
 * @brief 自持有的 RESP 回复；文本按字节保存，聚合值按服务端顺序持有子值。
 * Error 是完整的服务端回复而非传输错误。访问负载前须检查 GetType()。
 */
class RespValue {
public:
    /**
     * @brief RESP2/RESP3 回复值的载荷类型标签。
     */
    enum class Type {
        Nil,
        Status,
        Error,
        Integer,
        Bulk,
        Array,
        Map,
        Set,
        Double,
        Boolean,
        BigNumber,
        VerbatimString,
        Attribute,
        Push,
        BlobError
    };

    /**
     * @brief 聚合回复内部持有的子元素序列类型。
     */
    using Elements = std::vector<RespValue>;

    RespValue() = default;

    /**
     * @brief 构造简单状态字符串（Status）回复。
     */
    static RespValue Status(std::string text) { return MakeText<StatusTag>(std::move(text)); }

    /**
     * @brief 构造服务端错误（Error）回复。
     */
    static RespValue Error(std::string text) { return MakeText<ErrorTag>(std::move(text)); }

    /**
     * @brief 构造 64 位有符号整数（Integer）回复。
     */
    static RespValue Integer(std::int64_t value) { return RespValue{IntegerValue{value}}; }

    /**
     * @brief 构造二进制安全的 Bulk 字符串回复。
     */
    static RespValue Bulk(std::string text) { return MakeText<BulkTag>(std::move(text)); }

    /**
     * @brief 构造按序持有子元素的数组（Array）回复。
     */
    static RespValue Array(Elements elements) { return MakeAggregate<ArrayTag>(std::move(elements)); }

    /**
     * @brief 构造键值扁平排列的映射（Map）回复。
     */
    static RespValue Map(Elements elements) { return MakeAggregate<MapTag>(std::move(elements)); }

    /**
     * @brief 构造集合（Set）回复。
     */
    static RespValue Set(Elements elements) { return MakeAggregate<SetTag>(std::move(elements)); }

    /**
     * @brief 构造 RESP3 服务端推送（Push）回复。
     */
    static RespValue Push(Elements elements) { return MakeAggregate<PushTag>(std::move(elements)); }

    /**
     * @brief 构造 RESP3 属性包装回复，元数据后紧跟实际载荷值。
     */
    static RespValue Attribute(Elements metadata, RespValue value)
    {
        metadata.push_back(std::move(value));
        return MakeAggregate<AttributeTag>(std::move(metadata));
    }

    /**
     * @brief 构造 RESP3 双精度浮点（Double）回复，同时保留解析数值与原始文本。
     */
    static RespValue Double(double value, std::string text) { return RespValue{DecimalValue{value, std::move(text)}}; }

    /**
     * @brief 构造 RESP3 布尔（Boolean）回复。
     */
    static RespValue Boolean(bool value) { return RespValue{BooleanValue{value}}; }

    /**
     * @brief 构造 RESP3 大整数文本（BigNumber）回复。
     */
    static RespValue BigNumber(std::string text) { return MakeText<BigNumberTag>(std::move(text)); }

    /**
     * @brief 构造 RESP3 二进制错误（BlobError）回复。
     */
    static RespValue BlobError(std::string text) { return MakeText<BlobErrorTag>(std::move(text)); }

    /**
     * @brief 构造带格式标签的 RESP3 原样字符串（VerbatimString）回复。
     */
    static RespValue VerbatimString(std::string format, std::string text)
    {
        return RespValue{VerbatimValue{std::move(format), std::move(text)}};
    }

    /**
     * @brief 返回当前回复值的 RESP 类型标签。
     */
    Type GetType() const noexcept
    {
        return std::visit([](const auto& value) { return std::decay_t<decltype(value)>::type; }, m_payload);
    }

    /**
     * @brief 读取文本类回复（Status/Error/Bulk/BigNumber/BlobError）的只读引用；类型不匹配抛出 std::bad_variant_access。
     */
    const std::string& GetText() const&
    {
        return std::visit(
            [](const auto& value) -> const std::string& {
                using Value = std::decay_t<decltype(value)>;
                if constexpr (std::is_base_of_v<TextValueBase, Value>) {
                    return value.value;
                } else {
                    throw std::bad_variant_access();
                }
            },
            m_payload);
    }

    /**
     * @brief 移出文本类回复的底层字符串；类型不匹配抛出 std::bad_variant_access。
     */
    std::string GetText() &&
    {
        return std::visit(
            [](auto&& value) -> std::string {
                using Value = std::decay_t<decltype(value)>;
                if constexpr (std::is_base_of_v<TextValueBase, Value>) {
                    return std::move(value.value);
                } else {
                    throw std::bad_variant_access();
                }
            },
            std::move(m_payload));
    }

    /**
     * @brief 读取 Integer 回复的 64 位整数；类型不匹配抛出 std::bad_variant_access。
     */
    std::int64_t GetInteger() const { return std::get<IntegerValue>(m_payload).value; }

    /**
     * @brief 读取 Double 回复的双精度数值；类型不匹配抛出 std::bad_variant_access。
     */
    double GetDouble() const { return std::get<DecimalValue>(m_payload).value; }

    /**
     * @brief 读取 Double 回复保留的原始文本表示；类型不匹配抛出 std::bad_variant_access。
     */
    const std::string& GetDoubleText() const& { return std::get<DecimalValue>(m_payload).text; }

    /**
     * @brief 读取 Boolean 回复的布尔值；类型不匹配抛出 std::bad_variant_access。
     */
    bool GetBoolean() const { return std::get<BooleanValue>(m_payload).value; }

    /**
     * @brief 读取 VerbatimString 回复的格式标签；类型不匹配抛出 std::bad_variant_access。
     */
    const std::string& GetVerbatimFormat() const& { return std::get<VerbatimValue>(m_payload).format; }

    /**
     * @brief 读取 VerbatimString 回复的正文文本；类型不匹配抛出 std::bad_variant_access。
     */
    const std::string& GetVerbatimText() const& { return std::get<VerbatimValue>(m_payload).text; }

    /**
     * @brief 读取聚合类回复（Array/Map/Set/Attribute/Push）的子元素只读引用；类型不匹配抛出 std::bad_variant_access。
     */
    const Elements& GetElements() const&
    {
        return std::visit(
            [](const auto& value) -> const Elements& {
                using Value = std::decay_t<decltype(value)>;
                if constexpr (std::is_base_of_v<AggregateValueBase, Value>) {
                    return value.values;
                } else {
                    throw std::bad_variant_access();
                }
            },
            m_payload);
    }

    /**
     * @brief 移出聚合类回复的子元素序列；类型不匹配抛出 std::bad_variant_access。
     */
    Elements GetElements() &&
    {
        return std::visit(
            [](auto&& value) -> Elements {
                using Value = std::decay_t<decltype(value)>;
                if constexpr (std::is_base_of_v<AggregateValueBase, Value>) {
                    return std::move(value.values);
                } else {
                    throw std::bad_variant_access();
                }
            },
            std::move(m_payload));
    }

    /**
     * @brief 读取 Attribute 回复附带的实际载荷值；类型不匹配抛出 std::bad_variant_access。
     */
    const RespValue& GetAttributedValue() const&
    {
        return std::get<AggregateValue<AttributeTag>>(m_payload).values.back();
    }

private:
    struct NilValue {
        static constexpr Type type = Type::Nil;
    };

    struct IntegerValue {
        static constexpr Type type = Type::Integer;
        std::int64_t value;
    };

    struct DecimalValue {
        static constexpr Type type = Type::Double;
        double value;
        std::string text;
    };

    struct BooleanValue {
        static constexpr Type type = Type::Boolean;
        bool value;
    };

    struct VerbatimValue {
        static constexpr Type type = Type::VerbatimString;
        std::string format;
        std::string text;
    };

    struct TextValueBase {};

    struct StatusTag {
        static constexpr Type type = Type::Status;
    };

    struct ErrorTag {
        static constexpr Type type = Type::Error;
    };

    struct BulkTag {
        static constexpr Type type = Type::Bulk;
    };

    struct BigNumberTag {
        static constexpr Type type = Type::BigNumber;
    };

    struct BlobErrorTag {
        static constexpr Type type = Type::BlobError;
    };

    template <class Tag> struct TextValue : TextValueBase {
        static constexpr Type type = Tag::type;
        std::string value;

        explicit TextValue(std::string text) :
            value(std::move(text))
        {
        }
    };

    struct AggregateValueBase {};

    struct ArrayTag {
        static constexpr Type type = Type::Array;
    };

    struct MapTag {
        static constexpr Type type = Type::Map;
    };

    struct SetTag {
        static constexpr Type type = Type::Set;
    };

    struct AttributeTag {
        static constexpr Type type = Type::Attribute;
    };

    struct PushTag {
        static constexpr Type type = Type::Push;
    };

    template <class Tag> struct AggregateValue : AggregateValueBase {
        static constexpr Type type = Tag::type;
        Elements values;

        explicit AggregateValue(Elements elements) :
            values(std::move(elements))
        {
        }
    };

    using Payload = std::variant<
        NilValue,
        TextValue<StatusTag>,
        TextValue<ErrorTag>,
        IntegerValue,
        TextValue<BulkTag>,
        AggregateValue<ArrayTag>,
        AggregateValue<MapTag>,
        AggregateValue<SetTag>,
        DecimalValue,
        BooleanValue,
        TextValue<BigNumberTag>,
        TextValue<BlobErrorTag>,
        AggregateValue<AttributeTag>,
        AggregateValue<PushTag>,
        VerbatimValue>;

    template <class Tag> static RespValue MakeText(std::string text)
    {
        return RespValue{TextValue<Tag>{std::move(text)}};
    }

    template <class Tag> static RespValue MakeAggregate(Elements elements)
    {
        return RespValue{AggregateValue<Tag>{std::move(elements)}};
    }

    explicit RespValue(Payload payload) :
        m_payload(std::move(payload))
    {
    }

private:
    Payload m_payload;
};

/**
 * @brief 客户端与服务端握手协商使用的 RESP 协议版本。
 */
enum class RedisProtocol { Resp2, Resp3 };

/**
 * @brief Verified TLS configuration; paths refer to PEM files, never inline credentials.
 */
struct RedisTlsOptions {

    /* Empty uses the configured endpoint's numeric IP. */
    std::string peer_name;

    /* Empty uses OpenSSL's default trust paths. */
    std::string ca_file;

    /* Optional client chain; configure together with the key. */
    std::string certificate_file;

    /* Unencrypted PEM; no password prompt. */
    std::string private_key_file;
};

/**
 * @brief 每次物理 Connect 按 AUTH、HELLO（仅 RESP3）、SELECT 的顺序握手。
 *
 * 默认构造为不握手，行为与未配置时完全一致。密码只在编码命令内短暂存在，
 * 不写入任何错误消息、日志或 details。
 */
struct RedisHandshake {

    /**
     * @brief 可选；为空时 AUTH 走单参数 legacy 形式。
     */
    std::string username;

    /**
     * @brief 可选；为空表示不发送 AUTH。
     */
    std::string password;

    /**
     * @brief <0 表示不 SELECT；合法值 0..kMaxDatabase。
     */
    std::int64_t database = -1;
    RedisProtocol protocol = RedisProtocol::Resp2;

    /* Wraps the supplied TCP source with net TLS; omit when injecting an already configured TLS source. */
    std::optional<RedisTlsOptions> tls{};
};

/**
 * @brief Sentinel control-plane discovery configuration.
 *
 * Sentinel clients are separate from data clients and are never returned by
 * data acquisition APIs. Addresses are attempted in declaration order.
 */
struct RedisSentinelOptions {
    std::vector<net::Address> addresses;
    std::string master_name;
    RedisHandshake handshake{};
};

/**
 * @brief Redis SELECT 的库序号实际上限（int64 正数，与服务端 dbid_t 一致）。
 */
inline constexpr std::int64_t kMaxDatabase = 1000000;

/**
 * @brief SET 选项：可选过期与条件写。
 *
 * 以毫秒表达 EX 语义（线上以 PX 发送），expire 设值时须 >0 且不超 kMaxSetExpire；
 * condition 为 NX/XX 时服务端条件不满足返回 nil，公开面表达为 ok(false) 而非错误。
 */
struct SetOptions {

    /**
     * @brief 过期时长；未设置表示不设置过期。
     */
    std::optional<std::chrono::milliseconds> expire;

    /**
     * @brief 条件写模式：None 无条件写，NX 仅键不存在时写，XX 仅键存在时写。
     */
    enum class Condition { None, NX, XX } condition = Condition::None;
};

/**
 * @brief SET 过期时长上限（365 天）；超过上限在接纳前返回 InvalidArgument。
 */
inline constexpr std::chrono::milliseconds kMaxSetExpire{std::chrono::hours{24} * 365};

/**
 * @brief PTTL 三态：区分「key 不存在 / 存在但无过期 / 剩余毫秒」，不把服务端
 * -1/-2 魔数泄漏到公共 API。
 */
struct TtlResult {

    /**
     * @brief 三态之一：key 不存在、存在但无过期、剩余毫秒。
     */
    enum class State { KeyMissing, NoExpiry, Expires } state;

    /**
     * @brief 仅 State==Expires 有意义。
     */
    std::chrono::milliseconds remaining{0};
};

/**
 * @brief HGETALL 的 field/value 对序列：保持服务端顺序与二进制安全。
 */
using HashEntries = std::vector<std::pair<std::string, std::string>>;

/**
 * Key and value returned by a blocking list pop.
 */
using ListPop = std::pair<std::string, std::string>;

/**
 * @brief 有序集合中的成员及其双精度分值。
 */
struct ScoredMember {
    std::string member;
    double score;
};

/**
 * A deleted entry can still be referenced by a consumer group's pending list.
 */
struct StreamEntry {
    std::string id;
    std::optional<HashEntries> fields;
};

/**
 * @brief Stream 读取命令（XREAD / XREADGROUP）的可选数量上限与阻塞等待配置。
 */
struct StreamReadOptions {
    std::optional<std::int64_t> count;

    /* Absent is nonblocking. Zero blocks until data arrives or the CallOptions deadline expires. */
    std::optional<std::chrono::milliseconds> block;
};

/**
 * @brief SCAN 族命令的可选模式匹配（MATCH）与单页数量提示（COUNT）。
 */
struct ScanOptions {
    std::optional<std::string> match;
    std::optional<std::int64_t> count;
};

/**
 * @brief SCAN 族命令单次迭代返回的下一页游标与结果项序列。
 */
template <class Item> struct ScanPage {
    std::uint64_t cursor;
    std::vector<Item> items;
};

// clang-format off
}
// clang-format on
