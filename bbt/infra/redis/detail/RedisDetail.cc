#include "RedisDetail.hpp"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <limits>
#include <utility>

namespace bbt::infra::redis_detail {

void StripReplyAttributes(redis::RespValue& value)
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

namespace {
using redis::RespValue;

struct ReplyBudget {
    std::size_t nodes = kMaxArrayElements;
    std::size_t bytes = kMaxArrayBytes;
};

result<RespValue> DecodeNode(const redisReply& reply, ReplyBudget& budget, std::size_t depth)
{
    if (depth > kMaxReplyDepth) {
        return result<RespValue>::err(MakeError(ErrorCode::ProtocolError, "redis: reply exceeds max depth"));
    }

    switch (reply.type) {
    case REDIS_REPLY_STATUS:
    case REDIS_REPLY_ERROR:
    case REDIS_REPLY_STRING: {
        if (reply.str == nullptr) {
            return result<RespValue>::err(MakeError(ErrorCode::ProtocolError, "redis: missing reply text"));
        }
        if (reply.len > budget.bytes) {
            return result<RespValue>::err(MakeError(ErrorCode::ProtocolError, "redis: reply exceeds max bytes"));
        }
        budget.bytes -= reply.len;
        std::string text(reply.str, reply.len);
        if (reply.type == REDIS_REPLY_STATUS) {
            return result<RespValue>::ok(RespValue::Status(std::move(text)));
        }
        if (reply.type == REDIS_REPLY_ERROR) {
            return result<RespValue>::ok(RespValue::Error(std::move(text)));
        }
        return result<RespValue>::ok(RespValue::Bulk(std::move(text)));
    }
    case REDIS_REPLY_NIL:
        return result<RespValue>::ok(RespValue{});
    case REDIS_REPLY_INTEGER:
        return result<RespValue>::ok(RespValue::Integer(reply.integer));
    case REDIS_REPLY_ARRAY: {
        if (reply.elements != 0 && reply.element == nullptr) {
            return result<RespValue>::err(MakeError(ErrorCode::ProtocolError, "redis: missing array elements"));
        }
        if (reply.elements > budget.nodes) {
            return result<RespValue>::err(MakeError(ErrorCode::ProtocolError, "redis: reply exceeds max nodes"));
        }
        budget.nodes -= reply.elements;
        RespValue::Elements elements;
        elements.reserve(reply.elements);
        for (std::size_t i = 0; i < reply.elements; ++i) {
            if (reply.element[i] == nullptr) {
                return result<RespValue>::err(MakeError(ErrorCode::ProtocolError, "redis: null array element"));
            }
            auto decoded = DecodeNode(*reply.element[i], budget, depth + 1);
            if (!decoded) {
                return decoded;
            }
            elements.push_back(std::move(decoded.value()));
        }
        return result<RespValue>::ok(RespValue::Array(std::move(elements)));
    }
    default:
        return result<RespValue>::err(MakeError(ErrorCode::ProtocolError, "redis: unsupported reply type"));
    }
}

// clang-format off
}
// clang-format on

result<redis::RespValue> DecodeReply(const redisReply* reply)
{
    if (reply == nullptr) {
        return result<RespValue>::err(MakeError(ErrorCode::TransportError, "redis: connection lost before reply"));
    }
    ReplyBudget budget;
    return DecodeNode(*reply, budget, 0);
}

void Resp3Reader::Feed(std::string_view bytes)
{
    m_bytes.erase(0, m_pos);
    m_scan = m_scan >= m_pos ? m_scan - m_pos : 0;
    m_pos = 0;
    m_bytes.append(bytes);
}

std::optional<RespValue> Resp3Reader::Append(RespValue value)
{
    while (!m_stack.empty()) {
        auto& parent = m_stack.back();
        parent.children.push_back(std::move(value));
        if (--parent.remaining != 0) {
            return std::nullopt;
        }
        switch (parent.prefix) {
        case '*':
            value = RespValue::Array(std::move(parent.children));
            break;
        case '%':
            value = RespValue::Map(std::move(parent.children));
            break;
        case '~':
            value = RespValue::Set(std::move(parent.children));
            break;
        case '>':
            value = RespValue::Push(std::move(parent.children));
            break;
        default: {
            auto decorated = std::move(parent.children.back());
            parent.children.pop_back();
            value = RespValue::Attribute(std::move(parent.children), std::move(decorated));
            break;
        }
        }
        m_stack.pop_back();
    }
    m_nodes = 0;
    m_payload_bytes = 0;
    return value;
}

result<std::optional<RespValue>> Resp3Reader::Next()
{
    using Frame = result<std::optional<RespValue>>;
    const auto invalid = [](const char* message) {
        return Frame::err(MakeError(ErrorCode::ProtocolError, message));
    };
    const auto take_payload = [this](std::size_t count) {
        if (count > kMaxArrayBytes - m_payload_bytes) {
            return false;
        }
        m_payload_bytes += count;
        return true;
    };
    while (m_pos < m_bytes.size() || m_bulk_length) {
        RespValue value;
        if (m_bulk_length) {
            const auto length = *m_bulk_length;
            if (m_bytes.size() - m_pos < length + 2) {
                return Frame::ok(std::nullopt);
            }
            const std::string_view payload(m_bytes.data() + m_pos, length);
            m_pos += length;
            if (m_bytes.compare(m_pos, 2, "\r\n") != 0) {
                return invalid("redis: missing RESP3 blob terminator");
            }
            m_pos += 2;
            m_bulk_length.reset();
            if (m_bulk_prefix == '=') {
                if (payload.size() < 4 || payload[3] != ':') {
                    return invalid("redis: invalid RESP3 verbatim string");
                }
                value = RespValue::VerbatimString(std::string(payload.substr(0, 3)), std::string(payload.substr(4)));
            } else if (m_bulk_prefix == '!') {
                value = RespValue::BlobError(std::string(payload));
            } else {
                value = RespValue::Bulk(std::string(payload));
            }
        } else {
            const auto prefix = m_bytes[m_pos];
            constexpr std::string_view text_types = "+-(,";
            constexpr std::string_view fixed_types = ":#_$!=*%~|>";
            const bool has_payload = text_types.find(prefix) != std::string_view::npos;
            if (!has_payload && fixed_types.find(prefix) == std::string_view::npos) {
                return invalid("redis: unsupported RESP3 type");
            }
            const auto line_limit = has_payload ? kMaxArrayBytes - m_payload_bytes : 20u;
            const auto newline = m_bytes.find('\n', std::max(m_pos + 1, m_scan));
            if (newline == std::string::npos) {
                m_scan = m_bytes.size();
                if (m_bytes.size() - m_pos > line_limit + 2) {
                    return invalid("redis: RESP3 line exceeds max bytes");
                }
                return Frame::ok(std::nullopt);
            }
            if (newline < m_pos + 2 || m_bytes[newline - 1] != '\r') {
                return invalid("redis: missing RESP3 line terminator");
            }
            const std::string_view line(m_bytes.data() + m_pos + 1, newline - m_pos - 2);
            if (line.size() > line_limit) {
                return invalid("redis: RESP3 line exceeds max bytes");
            }
            if (line.find('\r') != std::string_view::npos) {
                return invalid("redis: invalid RESP3 line");
            }
            m_pos = newline + 1;
            if (m_stack.size() > kMaxReplyDepth || ++m_nodes > kMaxArrayElements + 1) {
                return invalid("redis: RESP3 reply exceeds max depth or nodes");
            }
            switch (prefix) {
            case '+':
            case '-':
            case '(':
            case ',': {
                if (!take_payload(line.size())) {
                    return invalid("redis: RESP3 reply exceeds max bytes");
                }
                if (prefix == '+') {
                    value = RespValue::Status(std::string(line));
                } else if (prefix == '-') {
                    value = RespValue::Error(std::string(line));
                } else if (prefix == '(') {
                    auto digits = line;
                    if (!digits.empty() && (digits.front() == '-' || digits.front() == '+')) {
                        digits.remove_prefix(1);
                    }
                    if (digits.empty() || digits.find_first_not_of("0123456789") != std::string_view::npos) {
                        return invalid("redis: invalid RESP3 big number");
                    }
                    value = RespValue::BigNumber(std::string(line));
                } else {
                    double number;
                    if (line == "inf" || line == "-inf") {
                        number = line.front() == '-' ? -std::numeric_limits<double>::infinity()
                                                     : std::numeric_limits<double>::infinity();
                    } else if (line == "nan") {
                        number = std::numeric_limits<double>::quiet_NaN();
                    } else {
                        const auto end = line.data() + line.size();
                        const auto parsed = std::from_chars(line.data(), end, number);
                        if (parsed.ec != std::errc{} || parsed.ptr != end || !std::isfinite(number)) {
                            return invalid("redis: invalid RESP3 double");
                        }
                    }
                    value = RespValue::Double(number, std::string(line));
                }
                break;
            }
            case ':': {
                std::int64_t number;
                const auto end = line.data() + line.size();
                const auto parsed = std::from_chars(line.data(), end, number);
                if (parsed.ec != std::errc{} || parsed.ptr != end) {
                    return invalid("redis: invalid RESP3 integer");
                }
                value = RespValue::Integer(number);
                break;
            }
            case '#':
                if (line != "t" && line != "f") {
                    return invalid("redis: invalid RESP3 boolean");
                }
                value = RespValue::Boolean(line == "t");
                break;
            case '_':
                if (!line.empty()) {
                    return invalid("redis: invalid RESP3 null");
                }
                break;
            case '$':
            case '!':
            case '=':
            case '*':
            case '%':
            case '~':
            case '|':
            case '>': {
                std::size_t count;
                const auto end = line.data() + line.size();
                const auto parsed = std::from_chars(line.data(), end, count);
                if (parsed.ec != std::errc{} || parsed.ptr != end) {
                    return invalid("redis: invalid RESP3 length");
                }
                if (prefix == '$' || prefix == '!' || prefix == '=') {
                    if (!take_payload(count)) {
                        return invalid("redis: RESP3 reply exceeds max bytes");
                    }
                    m_bulk_length = count;
                    m_bulk_prefix = prefix;
                    continue;
                }
                const auto available = kMaxArrayElements + 1 - m_nodes;
                const auto multiplier = prefix == '%' || prefix == '|' ? 2u : 1u;
                if (count > available / multiplier || count * multiplier + (prefix == '|') > available) {
                    return invalid("redis: RESP3 reply exceeds max nodes");
                }
                if (prefix == '>' && (count == 0 || !std::all_of(m_stack.begin(), m_stack.end(), [](const auto& node) {
                                          return node.prefix == '|' && node.remaining == 1;
                                      }))) {
                    return invalid("redis: invalid RESP3 push position or length");
                }
                const auto children = count * multiplier + (prefix == '|');
                if (children != 0) {
                    if (m_stack.size() == kMaxReplyDepth) {
                        return invalid("redis: RESP3 reply exceeds max depth");
                    }
                    m_stack.push_back({prefix, children, {}});
                    continue;
                }
                value = prefix == '*' ? RespValue::Array({}) : prefix == '%' ? RespValue::Map({}) : RespValue::Set({});
                break;
            }
            default:
                return invalid("redis: unsupported RESP3 type");
            }
        }
        if (auto frame = Append(std::move(value))) {
            return Frame::ok(std::move(frame));
        }
    }
    return Frame::ok(std::nullopt);
}

Error ClassifyHiredisError(int err, const char* errstr, std::string fallback_message)
{
    Error e;
    e.message = errstr != nullptr && errstr[0] != '\0' ? fallback_message + ": " + errstr : std::move(fallback_message);
    e.backend_category = "hiredis";
    e.backend_code = err;
    switch (err) {
    case REDIS_ERR_IO:
    case REDIS_ERR_EOF:
        e.code = ErrorCode::TransportError;
        e.domain_code = "transport";
        break;
    case REDIS_ERR_PROTOCOL:
        e.code = ErrorCode::ProtocolError;
        e.domain_code = "protocol";
        break;
    case REDIS_ERR_TIMEOUT:
        e.code = ErrorCode::TimedOut;
        e.domain_code = "timeout";
        break;
    case REDIS_ERR_OOM:
        e.code = ErrorCode::InternalError;
        e.domain_code = "oom";
        break;
    case REDIS_ERR_OTHER:

        /**
         * getaddrinfo/参数类失败落在 OTHER：按对端不可达归类。
         */
        e.code = ErrorCode::Unavailable;
        e.domain_code = "resolve_or_other";
        break;
    default:
        e.code = ErrorCode::InternalError;
        e.domain_code = "internal";
        break;
    }
    return e;
}

// clang-format off
}
// clang-format on
