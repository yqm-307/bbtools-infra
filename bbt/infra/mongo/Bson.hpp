/**
 * @file Bson.hpp
 * @brief Mongo 公共拥有型 BSON 文档和值，不暴露驱动视图。
 *
 * 数值保真（实测 libbson 2.5.4，见 tests/Test_mongo_unit.cc 的 mongo_bson 套件）：
 *   - 构造侧的裸整数字面量 `7` 只会得到 int32（JSON 字面量没有更细的类型信息）；
 *     需要 int64 必须写 {"$numberLong":"7"}；需要 double 写 7.0 或
 *     {"$numberDouble":"7.0"}；超 int64 的整数 → InvalidArgument（不静默转 double）。
 *   - ToJson 默认 canonical（类型保真）：int32→{"$numberInt"}、int64→
 *     {"$numberLong"}、double→{"$numberDouble"}。relaxed 便于人读，但会把
 *     int64 输出成裸数字、回环后按 int32 解析（类型信息丢失），故不作为默认。
 *
 * 读取边界：只支持**顶层**字段，不支持嵌套路径与数组下标、索引、无 _id 特殊化。
 * GetInt64 是唯一放宽的 getter（int32/int64 统一读成 int64）；GetDouble/GetBool/GetString
 * 只接受同名 BSON 类型，避免隐式截断。
 */
#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <bbt/infra/Result.hpp>

namespace bbt::infra::mongo_detail {
struct BsonAccess;
}

namespace bbt::infra::mongo {

/**
 * @brief ToJson 的 Extended JSON 形态。
 */
enum class MongoJsonMode {

    /**
     * 默认：保留 BSON 类型（$numberInt/$numberLong/$numberDouble）。
     */
    k_canonical = 0,

    /**
     * 人读：int64 塌成裸数字，类型信息丢失。
     */
    k_relaxed,
};

/**
 * @brief 单个 BSON 值的类型，枚举值对应 BSON 线格式标记。
 */
enum class BsonType : std::uint8_t {
    k_double = 0x01,
    k_string = 0x02,
    k_document = 0x03,
    k_array = 0x04,
    k_binary = 0x05,
    k_undefined = 0x06,
    k_object_id = 0x07,
    k_bool = 0x08,
    k_date = 0x09,
    k_null = 0x0a,
    k_regex = 0x0b,
    k_db_pointer = 0x0c,
    k_code = 0x0d,
    k_symbol = 0x0e,
    k_code_with_scope = 0x0f,
    k_int32 = 0x10,
    k_timestamp = 0x11,
    k_int64 = 0x12,
    k_decimal128 = 0x13,
    k_max_key = 0x7f,
    k_min_key = 0xff,
};

class Bson;

/**
 * @brief 一份完整 BSON 文档的 owning 字节载体（首部 int32 长度 + 元素序列 + 结尾
 * 0x00），二进制安全。
 *
 * 聚合初始化 `Document{{...}}` 仍可直接写字节；合法性（结构良构）在提交/读取时校验，
 * 非法输入返回 InvalidArgument。
 */
struct Document {

    /**
     * @brief 完整 BSON 字节，唯一真源。
     */
    std::vector<std::uint8_t> bytes;

    /**
     * @brief JSON（含 Extended JSON）→ 完整 BSON。
     *
     * 空串/仅空白/顶层非对象/畸形/多份对象或尾部多余内容/超 int64 的整数 → InvalidArgument，
     * 不提交给 Mongo 后端。只有解析器实际报错时才带后端元数据。
     * @param json 待解析的 JSON 文本。
     * @return 成功返回文档字节；解析失败返回 InvalidArgument。
     */
    static result<Document> FromJson(std::string_view json);

    /**
     * @brief 复制错误中的 BSON 文档；不共享可写字节。
     *
     * @param error 携带原始回复的错误。
     * @return 无载荷为 NotFound，格式不符为 TypeMismatch，字节不合法为 InvalidArgument。
     */
    static result<Document> FromRawError(const Error& error);

    /**
     * @brief 将文档复制为不可变的 BSON 诊断载荷。
     *
     * @return 独立的载荷快照；字节不合法为 InvalidArgument。
     */
    result<std::shared_ptr<const RawErrorPayload>> ToRawErrorPayload() const;

    /**
     * @brief 完整 BSON → Extended JSON。
     * @param mode 输出形态，默认 canonical（保留类型）。
     * @return 成功返回 JSON 文本；字节非法（空/不良构）返回 InvalidArgument，序列化失败返回 InternalError。
     */
    result<std::string> ToJson(MongoJsonMode mode = MongoJsonMode::k_canonical) const;

    /**
     * @brief 顶层字段是否存在。
     * @return bytes 非法时返回 false：不存在的文档没有字段。
     */
    bool Has(std::string_view field) const;

    /**
     * @brief 复制顶层字段的任意 BSON 值；返回值不借用原文档。
     *
     * @param field 字面字段名，不解释为路径。
     * @return 缺失为 NotFound，文档字节不合法为 InvalidArgument。
     */
    result<Bson> Get(std::string_view field) const;

    /**
     * @brief 顶层字段读取：字段缺失 → NotFound；类型不符 → TypeMismatch；
     * bytes 非法 → InvalidArgument。GetInt64 接受 int32/int64，其余 getter
     * 只接受同名类型。
     */
    result<std::string> GetString(std::string_view field) const;

    /**
     * @brief 读取顶层 int32/int64 字段，统一以 int64 返回。
     */
    result<std::int64_t> GetInt64(std::string_view field) const;

    /**
     * @brief 读取顶层 double 字段，只接受 BSON double。
     */
    result<double> GetDouble(std::string_view field) const;

    /**
     * @brief 读取顶层 bool 字段，只接受 BSON bool。
     */
    result<bool> GetBool(std::string_view field) const;
};

/**
 * @brief 拥有任意单个 BSON 值，包括数组、文档及 BSON 专用标量。
 */
class Bson final {
public:
    /**
     * @brief 解析单个 Extended JSON 值，不要求顶层为对象。
     *
     * @param json 一个完整值，可带前后空白。
     * @return 拥有型值；格式或值不合法时返回 InvalidArgument。
     */
    static result<Bson> FromJson(std::string_view json);

    /**
     * @brief 序列化单个值，不添加外围文档；默认保留 BSON 类型。
     *
     * @param mode Extended JSON 输出形态。
     * @return Extended JSON 值或序列化错误。
     */
    result<std::string> ToJson(MongoJsonMode mode = MongoJsonMode::k_canonical) const;

    /**
     * @brief 返回原始 BSON 类型，不折叠数组、文档或数值类型。
     */
    BsonType Type() const noexcept { return m_type; }

    /**
     * @brief 复制文档值为独立文档；不把数组当作文档。
     *
     * @return 独立拥有的文档，类型不符为 TypeMismatch。
     */
    result<Document> AsDocument() const;

private:
    friend struct mongo_detail::BsonAccess;

    Bson(Document envelope, BsonType type)
        : m_envelope(std::move(envelope))
        , m_type(type)
    {
    }

    /* 单字段文档保存原始 BSON，无需为每个类型定义一套存储。 */
    Document m_envelope;
    BsonType m_type;
};

/**
 * @brief 迁移期间保留旧入口的拥有型文档别名。
 */
using MongoDocument = Document;

/**
 * @brief UpdateOne 的写回执（acknowledged write concern 下由驱动给出）。
 */
struct MongoUpdateResult {

    /**
     * @brief 命中 filter 的文档数。
     */
    std::int64_t matched = 0;

    /**
     * @brief 实际被改动的文档数。
     */
    std::int64_t modified = 0;

    /**
     * @brief 由 upsert 新建的文档数。
     */
    std::int64_t upserted = 0;
};

// clang-format off
}
// clang-format on
