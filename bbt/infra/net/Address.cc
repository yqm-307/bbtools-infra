#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/detail/SocketSystem.hpp>

#include <algorithm>
#include <charconv>
#include <boost/asio/ip/address.hpp>

namespace bbt::infra::net {

Address Address::Ip(const std::string& host, int port, std::error_code& error)
{
    error = std::make_error_code(std::errc::invalid_argument);
    if (host.empty() || host.find('\0') != std::string::npos || port < 0 || port > 65535)
        return {};

    const auto percent = host.find('%');
    auto body = host.substr(0, percent);
    std::uint32_t scope = 0;
    if (percent != std::string::npos) {

        /* Boost 接受接口名和带尾缀的数字，地址值只接受完整数字 scope。 */
        const auto* begin = host.data() + percent + 1;
        const auto* end = host.data() + host.size();
        const auto parsed = std::from_chars(begin, end, scope);
        if (body.find(':') == std::string::npos || parsed.ec != std::errc{} || parsed.ptr != end)
            return {};
    }
    boost::system::error_code parsed_error;
    const auto parsed = boost::asio::ip::make_address(body, parsed_error);
    if (parsed_error)
        return {};

    Address out;
    out.m_port = static_cast<std::uint16_t>(port);
    if (parsed.is_v4()) {
        const auto bytes = parsed.to_v4().to_bytes();
        std::copy(bytes.begin(), bytes.end(), out.m_bytes.begin());
        out.m_family = AddressFamily::IPv4;
    } else {
        const auto bytes = parsed.to_v6().to_bytes();
        std::copy(bytes.begin(), bytes.end(), out.m_bytes.begin());
        out.m_scope = scope;
        out.m_family = AddressFamily::IPv6;
    }
    error.clear();
    return out;
}

Address Address::Unix(const std::string& path, std::error_code& error, bool abstract)
{
    if (!detail::UnixSocketsSupported()) {
        error = std::make_error_code(std::errc::operation_not_supported);
        return {};
    }
    Address out;
    if (path.empty() || path.find('\0') != std::string::npos || path.size() >= out.m_bytes.size()) {
        error = std::make_error_code(std::errc::invalid_argument);
        return {};
    }
    std::copy(path.begin(), path.end(), out.m_bytes.begin());
    out.m_size = path.size();
    out.m_family = AddressFamily::Unix;
    out.m_abstract = abstract;
    error.clear();
    return out;
}

AddressFamily Address::Family() const noexcept
{
    return m_family;
}

std::uint16_t Address::Port() const noexcept
{
    return m_port;
}

std::string Address::ToString() const
{
    namespace ip = boost::asio::ip;
    switch (m_family) {
    case AddressFamily::IPv4: {
        ip::address_v4::bytes_type bytes{};
        std::copy_n(m_bytes.begin(), bytes.size(), bytes.begin());
        return ip::address_v4(bytes).to_string() + ':' + std::to_string(m_port);
    }
    case AddressFamily::IPv6: {
        ip::address_v6::bytes_type bytes{};
        std::copy_n(m_bytes.begin(), bytes.size(), bytes.begin());
        const auto scope = m_scope ? '%' + std::to_string(m_scope) : std::string{};
        return '[' + ip::address_v6(bytes).to_string() + scope + "]:" + std::to_string(m_port);
    }
    case AddressFamily::Unix:
        return (m_abstract ? "@" : "") + std::string(reinterpret_cast<const char*>(m_bytes.data()), m_size);
    default:
        return {};
    }
}

bool Address::IsLoopback() const noexcept
{
    switch (m_family) {
    case AddressFamily::IPv4:
        return m_bytes[0] == 127;
    case AddressFamily::IPv6:
        return std::all_of(m_bytes.begin(), m_bytes.begin() + 15, [](unsigned char b) { return b == 0; })
               && m_bytes[15] == 1;
    case AddressFamily::Unix:
        return true;
    default:
        return false;
    }
}

// clang-format off
}
// clang-format on
