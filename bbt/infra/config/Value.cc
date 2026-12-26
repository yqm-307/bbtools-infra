#include <bbt/infra/config/Value.hpp>

#include <cctype>

namespace bbt::infra::config {

namespace {

constexpr std::uint64_t kFnv1a64Offset = 14695981039346656037ULL;
constexpr std::uint64_t kFnv1a64Prime = 1099511628211ULL;

void Fnv1a64Update(std::uint64_t& hash, std::string_view data) noexcept
{
    for (const unsigned char c : data)
        hash = (hash ^ static_cast<std::uint64_t>(c)) * kFnv1a64Prime;
}

void Fnv1a64UpdateU64Le(std::uint64_t& hash, std::uint64_t value) noexcept
{
    for (int i = 0; i < 8; ++i) {
        const auto byte = static_cast<std::uint8_t>((value >> (8 * i)) & 0xFFu);
        hash = (hash ^ static_cast<std::uint64_t>(byte)) * kFnv1a64Prime;
    }
}

std::string FormatHex64(std::uint64_t hash)
{
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out(16, '0');
    for (int i = 0; i < 16; ++i)
        out[static_cast<std::size_t>(i)] = kHex[(hash >> (4 * (15 - i))) & 0xF];
    return out;
}

// clang-format off
}
// clang-format on

Value Value::FromMap(Map entries) noexcept
{
    Value value;
    value.m_entries = std::move(entries);
    return value;
}

bool Value::Has(std::string_view key) const noexcept
{
    return Find(key) != nullptr;
}

bool Value::EqualsIgnoreCase(std::string_view a, std::string_view b) noexcept
{
    if (a.size() != b.size())
        return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(a[i])) != std::tolower(static_cast<unsigned char>(b[i])))
            return false;
    }
    return true;
}

const std::string* Value::Find(std::string_view key) const noexcept
{
    const auto it = m_entries.find(std::string(key));
    return it == m_entries.end() ? nullptr : &it->second;
}

result<std::string> Value::GetString(std::string_view key) const
{
    const std::string* found = Find(key);
    if (found == nullptr)
        return result<std::string>::err(
            MakeError(ErrorCode::NotFound, std::string("config value key not found: ") + std::string(key)));
    return result<std::string>::ok(*found);
}

result<std::int64_t> Value::GetInt64(std::string_view key) const
{
    auto raw = GetString(key);
    if (!raw)
        return result<std::int64_t>::err(std::move(raw).error());
    const std::string& text = raw.value();
    std::int64_t out = 0;
    const char* begin = text.data();
    const char* end = begin + text.size();
    const auto [ptr, ec] = std::from_chars(begin, end, out);
    if (ec != std::errc() || ptr != end)
        return result<std::int64_t>::err(MakeError(ErrorCode::TypeMismatch, "config value not an int64: " + text));
    return result<std::int64_t>::ok(out);
}

result<bool> Value::GetBool(std::string_view key) const
{
    auto raw = GetString(key);
    if (!raw)
        return result<bool>::err(std::move(raw).error());
    const std::string& text = raw.value();
    static constexpr std::string_view kTrue[] = {"true", "1", "yes", "on"};
    static constexpr std::string_view kFalse[] = {"false", "0", "no", "off"};
    for (const auto t : kTrue)
        if (EqualsIgnoreCase(text, t))
            return result<bool>::ok(true);
    for (const auto f : kFalse)
        if (EqualsIgnoreCase(text, f))
            return result<bool>::ok(false);
    return result<bool>::err(MakeError(ErrorCode::TypeMismatch, "config value not a bool: " + text));
}

result<double> Value::GetDouble(std::string_view key) const
{
    auto raw = GetString(key);
    if (!raw)
        return result<double>::err(std::move(raw).error());
    const std::string& text = raw.value();
    if (text.empty() || std::isspace(static_cast<unsigned char>(text.front())))
        return result<double>::err(MakeError(ErrorCode::TypeMismatch, "config value not a double: " + text));
    errno = 0;
    char* end = nullptr;
    const double out = std::strtod(text.c_str(), &end);
    if (end != text.c_str() + text.size() || errno == ERANGE)
        return result<double>::err(MakeError(ErrorCode::TypeMismatch, "config value not a double: " + text));
    return result<double>::ok(out);
}

std::string Value::Fingerprint() const noexcept
{
    std::uint64_t hash = kFnv1a64Offset;
    Fnv1a64UpdateU64Le(hash, static_cast<std::uint64_t>(m_entries.size()));
    for (const auto& entry : m_entries) {
        Fnv1a64UpdateU64Le(hash, static_cast<std::uint64_t>(entry.first.size()));
        Fnv1a64Update(hash, entry.first);
        Fnv1a64UpdateU64Le(hash, static_cast<std::uint64_t>(entry.second.size()));
        Fnv1a64Update(hash, entry.second);
    }
    return FormatHex64(hash);
}

// clang-format off
}
// clang-format on
