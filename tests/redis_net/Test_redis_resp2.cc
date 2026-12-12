#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <bbt/infra/redis/detail/RedisDetail.hpp>
#include <bbt/infra/redis/RedisValueCodec.hpp>

namespace {
using bbt::infra::ErrorCode;
using bbt::infra::redis::RespValue;
using namespace bbt::infra::redis_detail;
using Type = RespValue::Type;

void Check(bool condition, const char* message)
{
    if (!condition) {
        throw std::runtime_error(message);
    }
}

bbt::infra::result<RespValue> DecodeFrame(std::string_view wire)
{
    const std::unique_ptr<redisReader, decltype(&redisReaderFree)> reader(redisReaderCreate(), &redisReaderFree);
    Check(bool(reader), "reader allocation");
    Check(redisReaderFeed(reader.get(), wire.data(), wire.size()) == REDIS_OK, "reader feed");
    void* raw = nullptr;
    const auto parsed = redisReaderGetReply(reader.get(), &raw);
    const std::unique_ptr<redisReply, decltype(&freeReplyObject)> reply(
        static_cast<redisReply*>(raw), &freeReplyObject);
    Check(parsed == REDIS_OK && raw != nullptr && reader->pos == reader->len, "complete reply frame");
    return DecodeReply(reply.get());
}

void CheckTypesAndOwnership()
{
    auto wire = std::string("*6\r\n+OK\r\n-ERR complete text\r\n:-9223372036854775808\r\n$3\r\na");
    wire += '\0';
    wire += "b\r\n$-1\r\n*2\r\n$0\r\n\r\n*0\r\n";
    const auto decoded = DecodeFrame(wire);
    wire.assign(wire.size(), 'x');
    Check(decoded && decoded.value().GetType() == Type::Array, "owning array");
    const auto& values = decoded.value().GetElements();
    Check(values.size() == 6, "array size");
    Check(values[0].GetType() == Type::Status && values[0].GetText() == "OK", "status");
    Check(values[1].GetType() == Type::Error && values[1].GetText() == "ERR complete text", "nested error value");
    Check(
        values[2].GetType() == Type::Integer && values[2].GetInteger() == std::numeric_limits<std::int64_t>::min(),
        "signed integer");
    Check(values[3].GetType() == Type::Bulk && values[3].GetText() == std::string_view("a\0b", 3), "binary bulk");
    Check(values[4].GetType() == Type::Nil, "nil");
    Check(values[5].GetType() == Type::Array, "nested array");
    const auto& nested = values[5].GetElements();
    Check(nested.size() == 2, "nested array size");
    Check(nested[0].GetType() == Type::Bulk && nested[0].GetText().empty(), "empty bulk is not nil");
    Check(nested[1].GetType() == Type::Array && nested[1].GetElements().empty(), "empty array is not nil");
    const auto error = DecodeFrame("-WRONGTYPE exact message\r\n");
    Check(
        error && error.value().GetType() == Type::Error && error.value().GetText() == "WRONGTYPE exact message",
        "top-level error stays a value");

    /**
     * A20: GetAttributedValue 仅允许 Attribute 类型，空/非空 Array 必须抛 bad_variant_access。
     */
    auto expect_bad_attr = [](const RespValue& v, const char* label) {
        bool threw = false;
        try {
            (void)v.GetAttributedValue();
        } catch (const std::bad_variant_access&) {
            threw = true;
        }
        Check(threw, label);
    };
    expect_bad_attr(RespValue::Array({}), "empty array GetAttributedValue throws");
    expect_bad_attr(RespValue::Array({RespValue::Integer(7)}), "non-empty array GetAttributedValue throws");
    const auto attr = RespValue::Attribute({}, RespValue::Integer(42));
    Check(attr.GetAttributedValue().GetInteger() == 42, "attribute GetAttributedValue returns wrapped value");
}

void CheckValueCodec()
{
    using bbt::infra::ValueCodec;
    using bbt::infra::redis::RespValue;

    const auto integer = ValueCodec<std::int64_t, RespValue>::Encode(-42);
    Check(
        integer && integer.value().GetType() == Type::Integer && integer.value().GetInteger() == -42, "integer encode");
    const auto decoded_integer = ValueCodec<std::int64_t, RespValue>::Decode(integer.value());
    Check(decoded_integer && decoded_integer.value() == -42, "integer decode");

    const auto unsigned_integer = ValueCodec<std::uint64_t, RespValue>::Encode(42);
    Check(unsigned_integer && unsigned_integer.value().GetInteger() == 42, "unsigned encode");
    const auto boolean = ValueCodec<bool, RespValue>::Encode(true);
    Check(boolean && boolean.value().GetType() == Type::Boolean, "bool encode");
    Check(ValueCodec<bool, RespValue>::Decode(boolean.value()).value(), "bool decode");

    const auto decimal = ValueCodec<double, RespValue>::Encode(1.5);
    Check(decimal && decimal.value().GetType() == Type::Double && decimal.value().GetDouble() == 1.5, "double encode");
    Check(ValueCodec<double, RespValue>::Decode(decimal.value()).value() == 1.5, "double decode");

    const auto text = ValueCodec<std::string, RespValue>::Encode(std::string("a\0b", 3));
    Check(
        text && text.value().GetType() == Type::Bulk && text.value().GetText() == std::string("a\0b", 3),
        "bulk encode");
    Check(ValueCodec<std::string, RespValue>::Decode(text.value()).value() == std::string("a\0b", 3), "bulk decode");

    const auto missing = ValueCodec<std::optional<std::int64_t>, RespValue>::Encode(std::nullopt);
    Check(missing && missing.value().GetType() == Type::Nil, "optional nil encode");
    Check(
        !ValueCodec<std::optional<std::int64_t>, RespValue>::Decode(missing.value()).value().has_value(),
        "optional nil decode");

    const auto values = ValueCodec<std::vector<std::uint64_t>, RespValue>::Encode({1, 2, 3});
    Check(
        values && values.value().GetType() == Type::Array && values.value().GetElements().size() == 3, "vector encode");
    const auto decoded_values = ValueCodec<std::vector<std::uint64_t>, RespValue>::Decode(values.value());
    Check(decoded_values && decoded_values.value() == std::vector<std::uint64_t>({1, 2, 3}), "vector decode");
}

void CheckMalformedAndBudgets()
{
    const auto expect_protocol = [](const auto& decoded, const char* message) {
        Check(!decoded && decoded.error().code == ErrorCode::ProtocolError, message);
    };
    redisReply malformed{};
    malformed.type = REDIS_REPLY_STRING;
    malformed.len = 1;
    expect_protocol(DecodeReply(&malformed), "missing reply text");
    malformed.type = REDIS_REPLY_ARRAY;
    malformed.elements = 1;
    expect_protocol(DecodeReply(&malformed), "missing array storage");
    redisReply* child = nullptr;
    malformed.element = &child;
    expect_protocol(DecodeReply(&malformed), "missing child");

    std::string depth;
    for (std::size_t i = 0; i < kMaxReplyDepth; ++i) {
        depth += "*1\r\n";
    }
    Check(bool(DecodeFrame(depth + ":1\r\n")), "depth at limit");
    expect_protocol(DecodeFrame(depth + "*1\r\n:1\r\n"), "depth over limit");

    const auto half = kMaxArrayElements / 2;
    auto branch = "*" + std::to_string(half) + "\r\n";
    for (std::size_t i = 0; i < half; ++i) {
        branch += "$-1\r\n";
    }
    expect_protocol(DecodeFrame("*2\r\n" + branch + branch), "node limit spans branches");

    const std::string text(kMaxArrayBytes, 'x');
    const auto bulk = "$" + std::to_string(text.size()) + "\r\n" + text + "\r\n";
    Check(bool(DecodeFrame(bulk)), "byte limit accepts boundary");
    expect_protocol(DecodeFrame("*2\r\n" + bulk + "-x\r\n"), "byte limit includes nested error text");
}

// clang-format off
}
// clang-format on

int main()
{
    CheckTypesAndOwnership();
    CheckValueCodec();
    CheckMalformedAndBudgets();
}
