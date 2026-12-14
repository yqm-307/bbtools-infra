/**
 * @file RedisValueCodec.hpp
 * @brief ValueCodec integration for Redis RespValue values.
 *
 * The adapter preserves RespValue's existing factories and accessors. Redis
 * scalar values use their native RESP types, strings use Bulk, nullopt uses
 * Nil, and vectors use Array.
 */
#pragma once

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

#include <bbt/infra/Result.hpp>
#include <bbt/infra/ValueCodec.hpp>
#include <bbt/infra/redis/RedisTypes.hpp>

namespace bbt::infra::redis_value_codec_detail {

template <class T> struct is_optional : std::false_type {};

template <class T> struct is_optional<std::optional<T>> : std::true_type {
    using value_type = T;
};

template <class T> struct is_vector : std::false_type {};

template <class T, class Allocator> struct is_vector<std::vector<T, Allocator>> : std::true_type {
    using value_type = T;
    using allocator_type = Allocator;
};

template <class T>
struct is_supported : std::bool_constant<
                          std::is_same_v<T, bool>
                          || (std::is_integral_v<T> && !std::is_same_v<T, bool> && sizeof(T) <= sizeof(std::uint64_t))
                          || std::is_same_v<T, double> || std::is_same_v<T, std::string>> {};

template <class T> struct is_supported<std::optional<T>> : is_supported<T> {};

template <class T, class Allocator> struct is_supported<std::vector<T, Allocator>> : is_supported<T> {};

template <class T> inline constexpr bool is_supported_v = is_supported<std::decay_t<T>>::value;

template <class T> result<T> TypeMismatch()
{
    return result<T>::err(MakeError(ErrorCode::TypeMismatch, "redis value codec: RespValue type mismatch"));
}

template <class T> result<T> InvalidValue(const char* message)
{
    return result<T>::err(MakeError(ErrorCode::InvalidArgument, message));
}

// clang-format off
}
// clang-format on

namespace bbt::infra {

/**
 * @brief Encode and decode supported C++ values as Redis RespValue values.
 *
 * Supported values are signed and unsigned integers representable by Redis's
 * integer payload, bool, double, std::string as Bulk, std::optional<T>, and
 * std::vector<T>. Other application types provide an explicit specialization
 * of ValueCodec<T, redis::RespValue>.
 */
template <class T> struct ValueCodec<T, redis::RespValue> {
    static_assert(
        redis_value_codec_detail::is_supported_v<T>,
        "bbt::infra::ValueCodec<T, redis::RespValue>: unsupported T; provide an explicit specialization");

    /**
     * @brief 将受支持的 C++ 值编码为对应形态的 RespValue。
     *
     * @param value 待编码的源值；无符号整数超出 int64 上限时返回 InvalidArgument。
     * @return 成功返回编码后的 RespValue；失败返回对应错误。
     */
    static result<redis::RespValue> Encode(const T& value);

    /**
     * @brief 将 RespValue 解码为目标类型 T。
     *
     * @param source 待解码的 RESP 回复值；类型不匹配返回 TypeMismatch，整数越界返回 InvalidArgument。
     * @return 成功返回解码后的目标值；失败返回对应错误。
     */
    static result<T> Decode(const redis::RespValue& source);
};

// clang-format off
}
// clang-format on

/**
 * @typedef bbt::infra::redis::RedisValueCodec
 * @brief 面向 RespValue 的 ValueCodec 便捷别名。
 */
namespace bbt::infra::redis {

template <class T> using RedisValueCodec = bbt::infra::ValueCodec<T, RespValue>;

}

#include <bbt/infra/redis/__TRedisValueCodec.hpp>
