#pragma once

namespace bbt::infra {

namespace redis_value_codec_detail {

template <class T> result<redis::RespValue> EncodeValue(const T& value)
{
    using Value = std::decay_t<T>;
    if constexpr (is_optional<Value>::value) {
        if (!value.has_value())
            return result<redis::RespValue>::ok(redis::RespValue{});
        return EncodeValue(*value);
    } else if constexpr (is_vector<Value>::value) {
        redis::RespValue::Elements elements;
        elements.reserve(value.size());
        for (const auto& item : value) {
            auto encoded = EncodeValue(item);
            if (!encoded)
                return result<redis::RespValue>::err(std::move(encoded.error()));
            elements.push_back(std::move(encoded.value()));
        }
        return result<redis::RespValue>::ok(redis::RespValue::Array(std::move(elements)));
    } else if constexpr (std::is_same_v<Value, bool>) {
        return result<redis::RespValue>::ok(redis::RespValue::Boolean(value));
    } else if constexpr (std::is_integral_v<Value>) {
        if constexpr (std::is_unsigned_v<Value>) {
            if (value > static_cast<Value>(std::numeric_limits<std::int64_t>::max()))
                return InvalidValue<redis::RespValue>("redis value codec: unsigned integer exceeds RespValue range");
        }
        return result<redis::RespValue>::ok(redis::RespValue::Integer(static_cast<std::int64_t>(value)));
    } else if constexpr (std::is_same_v<Value, double>) {
        return result<redis::RespValue>::ok(redis::RespValue::Double(value, std::to_string(value)));
    } else {
        return result<redis::RespValue>::ok(redis::RespValue::Bulk(value));
    }
}

template <class T> result<T> DecodeValue(const redis::RespValue& source)
{
    using Value = std::decay_t<T>;
    using Type = redis::RespValue::Type;
    if constexpr (is_optional<Value>::value) {
        if (source.GetType() == Type::Nil)
            return result<T>::ok(std::nullopt);
        auto decoded = DecodeValue<typename is_optional<Value>::value_type>(source);
        if (!decoded)
            return result<T>::err(std::move(decoded.error()));
        return result<T>::ok(std::optional<typename is_optional<Value>::value_type>(std::move(decoded.value())));
    } else if constexpr (is_vector<Value>::value) {
        if (source.GetType() != Type::Array)
            return TypeMismatch<T>();
        Value values;
        const auto& elements = source.GetElements();
        values.reserve(elements.size());
        for (const auto& element : elements) {
            auto decoded = DecodeValue<typename is_vector<Value>::value_type>(element);
            if (!decoded)
                return result<T>::err(std::move(decoded.error()));
            values.push_back(std::move(decoded.value()));
        }
        return result<T>::ok(std::move(values));
    } else if constexpr (std::is_same_v<Value, bool>) {
        if (source.GetType() != Type::Boolean)
            return TypeMismatch<T>();
        return result<T>::ok(source.GetBoolean());
    } else if constexpr (std::is_integral_v<Value> && std::is_signed_v<Value>) {
        if (source.GetType() != Type::Integer)
            return TypeMismatch<T>();
        const auto integer = source.GetInteger();
        if (integer < static_cast<std::int64_t>(std::numeric_limits<Value>::min())
            || integer > static_cast<std::int64_t>(std::numeric_limits<Value>::max()))
            return InvalidValue<T>("redis value codec: signed integer is out of range");
        return result<T>::ok(static_cast<Value>(integer));
    } else if constexpr (std::is_integral_v<Value> && std::is_unsigned_v<Value>) {
        if (source.GetType() != Type::Integer)
            return TypeMismatch<T>();
        const auto integer = source.GetInteger();
        if (integer < 0 || static_cast<std::uint64_t>(integer) > std::numeric_limits<Value>::max())
            return InvalidValue<T>("redis value codec: unsigned integer is out of range");
        return result<T>::ok(static_cast<Value>(integer));
    } else if constexpr (std::is_same_v<Value, double>) {
        if (source.GetType() != Type::Double)
            return TypeMismatch<T>();
        return result<T>::ok(source.GetDouble());
    } else {
        if (source.GetType() != Type::Bulk)
            return TypeMismatch<T>();
        return result<T>::ok(source.GetText());
    }
}

// clang-format off
}
// clang-format on

template <class T> inline result<redis::RespValue> ValueCodec<T, redis::RespValue>::Encode(const T& value)
{
    return redis_value_codec_detail::EncodeValue(value);
}

template <class T> inline result<T> ValueCodec<T, redis::RespValue>::Decode(const redis::RespValue& source)
{
    return redis_value_codec_detail::DecodeValue<T>(source);
}

// clang-format off
}
// clang-format on
