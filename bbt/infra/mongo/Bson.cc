#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/mongo/detail/MongoDetail.hpp>

#include <cctype>
#include <iterator>
#include <utility>

#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/document/element.hpp>
#include <bsoncxx/document/view.hpp>
#include <bsoncxx/exception/exception.hpp>
#include <bsoncxx/json.hpp>
#include <bsoncxx/types.hpp>
#include <bsoncxx/types/bson_value/view.hpp>
#include <bsoncxx/v1/element/view.hpp>

namespace {

constexpr char kValueKey[] = "v";
constexpr std::string_view kRawBsonFormat = "bson";

// clang-format off
}
// clang-format on

namespace bbt::infra::mongo_detail {

struct BsonAccess {
    static mongo::Bson Own(mongo::Document envelope, bsoncxx::type type)
    {
        return mongo::Bson(std::move(envelope), static_cast<mongo::BsonType>(type));
    }
};

mongo::Bson BsonOf(const bsoncxx::v1::types::view& value)
{
    const bsoncxx::types::bson_value::view native{value};
    const auto envelope = bsoncxx::builder::basic::make_document(bsoncxx::builder::basic::kvp(kValueKey, native));
    return BsonAccess::Own(DocOf(static_cast<bsoncxx::v1::document::view>(envelope.view())), native.type());
}

// clang-format off
}
// clang-format on

namespace bbt::infra::mongo {

namespace {

Error InvalidArg(std::string message)
{
    return MakeError(ErrorCode::InvalidArgument, std::move(message));
}

/**
 * 首个非空白字符是否 '{'：libbson 的 JSON 前端会把顶层数组解析成以数字为键
 * 的文档（实测 `[1,2]` → {"0":1,"1":2}）。BSON 文档语义上没有这种形态，
 * 这里显式拒绝，不把「数组字面量」静默变成文档。返回首个非空白位置，
 * 全空白时返回 npos。
 */
std::size_t FirstNonSpace(std::string_view json)
{
    std::size_t i = 0;
    while (i < json.size() && std::isspace(static_cast<unsigned char>(json[i])) != 0)
        ++i;
    return i == json.size() ? std::string_view::npos : i;
}

/**
 * 首个顶层对象的结束位置（对象右花括号的后一位）：只做结构范围定位——跳过
 * 双引号字符串及其反斜杠转义、按层数配平花括号，不判断词法与类型。未闭合
 * 返回 npos。
 */
std::size_t ObjectEnd(std::string_view json, std::size_t begin)
{
    int depth = 0;
    bool in_string = false;
    bool escaped = false;
    for (std::size_t i = begin; i < json.size(); ++i) {
        const char c = json[i];
        if (in_string) {
            if (escaped)
                escaped = false;
            else if (c == '\\')
                escaped = true;
            else if (c == '"')
                in_string = false;
            continue;
        }
        if (c == '"') {
            in_string = true;
        } else if (c == '{') {
            ++depth;
        } else if (c == '}') {
            if (--depth == 0)
                return i + 1;
        }
    }
    return std::string_view::npos;
}

Error FieldNotFound(std::string_view field)
{
    return MakeError(ErrorCode::NotFound, "mongo: field not found: " + std::string(field));
}

Error FieldTypeMismatch(std::string_view field, const char* expected)
{
    return MakeError(ErrorCode::TypeMismatch, "mongo: field '" + std::string(field) + "' is not " + expected);
}

/**
 * 顶层字段定位：Bytes() 非法 → InvalidArgument；缺失 → NotFound。
 */
result<bsoncxx::v_noabi::document::element> FindField(const Document& doc, std::string_view field)
{
    auto view = mongo_detail::ViewOf(doc, "document");
    if (!view)
        return result<bsoncxx::v_noabi::document::element>::err(std::move(view).error());
    const auto element = bsoncxx::document::view{view.value()}[field];
    if (!element)
        return result<bsoncxx::v_noabi::document::element>::err(FieldNotFound(field));
    return result<bsoncxx::v_noabi::document::element>::ok(element);
}

// clang-format off
}
// clang-format on

result<Document> Document::FromJson(std::string_view json)
{
    const std::size_t first = FirstNonSpace(json);
    if (first == std::string_view::npos)
        return result<Document>::err(InvalidArg("mongo FromJson: empty JSON string"));
    if (json[first] != '{')
        return result<Document>::err(InvalidArg("mongo FromJson: top-level JSON value must be an object"));

    try {
        const auto parsed = bsoncxx::from_json(json);

        /**
         * 单文档校验：libbson 的 JSON 前端只消费第一份文档、静默忽略其后的
         * 内容（实测 `{"v":1}{"w":2}` 只剩前者），故解析成功后再核对整段输入
         * 确实只有一份顶层对象、其后仅允许空白。字符串内的括号与转义由
         * ObjectEnd 跳过，不参与配平。
         */
        const std::size_t end = ObjectEnd(json, first);
        if (end == std::string_view::npos || FirstNonSpace(json.substr(end)) != std::string_view::npos) {

            /**
             * 本组件的输入完整性检查（不是库报错），故不带 backend_* 元数据。
             */
            return result<Document>::err(InvalidArg("mongo FromJson: input must be exactly one JSON object"));
        }
        return result<Document>::ok(mongo_detail::DocOf(static_cast<bsoncxx::v1::document::view>(parsed.view())));
    } catch (const bsoncxx::v_noabi::exception& e) {

        /**
         * 解析期失败全部是调用方输入问题（空/畸形/数字越界），
         * 沿用既有 BSON 域口径：InvalidArgument + backend_category="bsoncxx"。
         */
        Error err = InvalidArg(std::string("mongo FromJson: ") + e.what());
        err.backend_category = "bsoncxx";
        err.backend_code = e.code().value();
        return result<Document>::err(std::move(err));
    }
}

result<std::string> Document::ToJson(MongoJsonMode mode) const
{
    auto view = mongo_detail::ViewOf(*this, "document");
    if (!view)
        return result<std::string>::err(std::move(view).error());
    try {
        return result<std::string>::ok(
            bsoncxx::to_json(
                bsoncxx::document::view{view.value()},
                mode == MongoJsonMode::k_relaxed ? bsoncxx::ExtendedJsonMode::k_relaxed
                                                 : bsoncxx::ExtendedJsonMode::k_canonical));
    } catch (const bsoncxx::v_noabi::exception& e) {
        Error err = MakeError(ErrorCode::InternalError, std::string("mongo ToJson: ") + e.what());
        err.backend_category = "bsoncxx";
        err.backend_code = e.code().value();
        return result<std::string>::err(std::move(err));
    }
}

result<Document> Document::FromRawError(const Error& error)
{
    if (!error.raw_payload)
        return result<Document>::err(MakeError(ErrorCode::NotFound, "mongo: error has no raw payload"));
    if (error.raw_payload->Format() != kRawBsonFormat)
        return result<Document>::err(MakeError(ErrorCode::TypeMismatch, "mongo: error payload is not BSON"));
    Document out{error.raw_payload->Bytes()};
    auto view = mongo_detail::ViewOf(out, "error payload");
    if (!view)
        return result<Document>::err(std::move(view).error());
    return result<Document>::ok(std::move(out));
}

result<std::shared_ptr<const RawErrorPayload>> Document::ToRawErrorPayload() const
{
    auto view = mongo_detail::ViewOf(*this, "error payload");
    if (!view)
        return result<std::shared_ptr<const RawErrorPayload>>::err(std::move(view).error());
    return result<std::shared_ptr<const RawErrorPayload>>::ok(
        std::make_shared<const RawErrorPayload>(kRawBsonFormat, Bytes()));
}

result<Bson> Document::Get(std::string_view field) const
{
    auto element = FindField(*this, field);
    if (!element)
        return result<Bson>::err(std::move(element).error());
    const auto native = static_cast<bsoncxx::v1::element::view>(element.value());
    return result<Bson>::ok(mongo_detail::BsonOf(native.type_view()));
}

result<Bson> Bson::FromJson(std::string_view json)
{

    /* 解析器要求顶层容器；包一层字段，保留 BSON 标量类型。 */
    std::string wrapped = "{\"v\":";
    wrapped.append(json);
    wrapped += '}';
    auto envelope = Document::FromJson(wrapped);
    if (!envelope)
        return result<Bson>::err(std::move(envelope).error());

    auto checked = mongo_detail::ViewOf(envelope.value(), "value envelope");
    if (!checked)
        return result<Bson>::err(std::move(checked).error());
    const bsoncxx::document::view view{checked.value()};
    auto first = view.begin();
    if (first == view.end() || first->key() != kValueKey || std::next(first) != view.end())
        return result<Bson>::err(InvalidArg("mongo: expected exactly one BSON value"));
    const auto type = first->type();
    return result<Bson>::ok(mongo_detail::BsonAccess::Own(std::move(envelope).value(), type));
}

result<std::string> Bson::ToJson(MongoJsonMode mode) const
{
    auto wrapped = m_envelope.ToJson(mode);
    if (!wrapped)
        return wrapped;

    /* 值之前只有固定字段名；最后一个右花括号由外层文档生成。 */
    const auto& text = wrapped.value();
    const auto begin = text.find_first_not_of(" \t\r\n", text.find(':') + 1);
    const auto end = text.find_last_not_of(" \t\r\n", text.rfind('}') - 1);
    return result<std::string>::ok(text.substr(begin, end - begin + 1));
}

result<Document> Bson::AsDocument() const
{
    if (Type() != BsonType::k_document)
        return result<Document>::err(MakeError(ErrorCode::TypeMismatch, "mongo: BSON value is not a document"));
    auto element = FindField(m_envelope, kValueKey);
    if (!element)
        return result<Document>::err(std::move(element).error());
    return result<Document>::ok(
        mongo_detail::DocOf(static_cast<bsoncxx::v1::document::view>(element.value().get_document().value)));
}

bool Document::Has(std::string_view field) const
{
    auto view = mongo_detail::ViewOf(*this, "document");
    if (!view)
        return false;
    return static_cast<bool>(bsoncxx::document::view{view.value()}[field]);
}

template <> result<std::string> Document::Get<std::string>(std::string_view field) const
{
    auto element = FindField(*this, field);
    if (!element)
        return result<std::string>::err(std::move(element).error());
    if (element.value().type() != bsoncxx::type::k_string)
        return result<std::string>::err(FieldTypeMismatch(field, "a string"));
    const auto value = element.value().get_string().value;
    return result<std::string>::ok(std::string(value.data(), value.size()));
}

template <> result<std::int64_t> Document::Get<std::int64_t>(std::string_view field) const
{
    auto element = FindField(*this, field);
    if (!element)
        return result<std::int64_t>::err(std::move(element).error());

    /**
     * int32/int64 统一读出；其它类型（double/bool/string…）不隐式转换。
     */
    switch (element.value().type()) {
    case bsoncxx::type::k_int32:
        return result<std::int64_t>::ok(element.value().get_int32().value);
    case bsoncxx::type::k_int64:
        return result<std::int64_t>::ok(element.value().get_int64().value);
    default:
        return result<std::int64_t>::err(FieldTypeMismatch(field, "an int32/int64"));
    }
}

template <> result<double> Document::Get<double>(std::string_view field) const
{
    auto element = FindField(*this, field);
    if (!element)
        return result<double>::err(std::move(element).error());
    if (element.value().type() != bsoncxx::type::k_double)
        return result<double>::err(FieldTypeMismatch(field, "a double"));
    return result<double>::ok(element.value().get_double().value);
}

template <> result<bool> Document::Get<bool>(std::string_view field) const
{
    auto element = FindField(*this, field);
    if (!element)
        return result<bool>::err(std::move(element).error());
    if (element.value().type() != bsoncxx::type::k_bool)
        return result<bool>::err(FieldTypeMismatch(field, "a bool"));
    return result<bool>::ok(element.value().get_bool().value);
}

// clang-format off
}
// clang-format on
