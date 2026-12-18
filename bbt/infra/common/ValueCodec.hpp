/**
 * @file ValueCodec.hpp
 * @brief Source-aware value conversion extension point.
 *
 * A source-specific value codec is supplied by an explicit specialization of
 * ValueCodec<T, Source>. Infra owns the extension point without depending on
 * any protocol or RPC codec.
 */
#pragma once

namespace bbt::infra {

namespace value_codec_detail {

template <class...> inline constexpr bool dependent_false_v = false;

}

/**
 * @brief Convert a value T to and from a source representation.
 *
 * The primary template deliberately has no implementation. A source adapter
 * provides an explicit or partial specialization with Encode and Decode
 * functions matching its own result and source types.
 */
template <class T, class Source> struct ValueCodec {
    static_assert(
        value_codec_detail::dependent_false_v<T, Source>,
        "bbt::infra::ValueCodec<T, Source> requires an explicit specialization");
};

// clang-format off
}
// clang-format on
