/**
 * infra redis 内部工具：redisReply 解码为拥有型 RespValue，hiredis 错误码到契约 Error 的分类。
 * 仅供 Redis 模块私有实现使用，不安装、不进公开面；允许出现 hiredis 类型。
 */
#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <hiredis/hiredis.h>

#include <bbt/infra/Result.hpp>
#include <bbt/infra/redis/RedisTypes.hpp>

namespace bbt::infra::redis_detail {

/* 节点预算不计根节点，保留单层数组可容纳 64K 项的边界。 */
inline constexpr std::size_t kMaxArrayElements = 65536;
inline constexpr std::size_t kMaxArrayBytes = 16 * 1024 * 1024;

/* 根节点深度为 0。 */
inline constexpr std::size_t kMaxReplyDepth = 32;

/**
 * 整体拷贝一条 RESP2 回复，含服务端 Error。空根为 TransportError；
 * 畸形、不支持或超限的值为 ProtocolError，由调用方退役连接。
 */
result<redis::RespValue> DecodeReply(const redisReply* reply);

/**
 * 仅供 typed 投影，在解析器已校验深度和预算后移除元数据。
 */
inline void StripReplyAttributes(redis::RespValue& value)
{
    using Type = redis::RespValue::Type;
    while (value.GetType() == Type::Attribute) {
        auto fields = std::move(value).GetElements();
        value = std::move(fields.back());
    }
    const auto type = value.GetType();
    if (type != Type::Array && type != Type::Map && type != Type::Set) {
        return;
    }
    auto elements = std::move(value).GetElements();
    for (auto& element : elements) {
        StripReplyAttributes(element);
    }
    switch (type) {
    case Type::Array:
        value = redis::RespValue::Array(std::move(elements));
        break;
    case Type::Map:
        value = redis::RespValue::Map(std::move(elements));
        break;
    default:
        value = redis::RespValue::Set(std::move(elements));
        break;
    }
}

/**
 * Incremental RESP3 framing. Attributes decorate one logical value at any depth.
 */
class Resp3Reader {
public:
    void Feed(std::string_view bytes);
    result<std::optional<redis::RespValue>> Next();

    bool HasPending() const { return m_pos != m_bytes.size() || !m_stack.empty() || m_bulk_length.has_value(); }

private:
    struct Aggregate {
        char prefix;
        std::size_t remaining;
        redis::RespValue::Elements children;
    };

    std::optional<redis::RespValue> Append(redis::RespValue value);

    std::string m_bytes;
    std::size_t m_pos = 0;
    std::size_t m_scan = 0;
    std::size_t m_nodes = 0;
    std::size_t m_payload_bytes = 0;
    char m_bulk_prefix = 0;
    std::optional<std::size_t> m_bulk_length;
    std::vector<Aggregate> m_stack;
};

/**
 * hiredis ac->err（REDIS_ERR_*）到契约 Error：
 *   - IO/EOF → TransportError；PROTOCOL → ProtocolError；
 *   - TIMEOUT → TimedOut；OOM → InternalError；
 *   - OTHER（含 getaddrinfo 解析失败）→ Unavailable；未知 → InternalError。
 * backend_category 固定 "hiredis"，backend_code 为原始 err。
 */
Error ClassifyHiredisError(int err, const char* errstr, std::string fallback_message);

// clang-format off
}
// clang-format on