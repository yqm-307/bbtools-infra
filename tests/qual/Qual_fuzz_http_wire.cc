#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Router.hpp>

#include <boost/asio/buffer.hpp>
#include <boost/beast/http.hpp>

#include <algorithm>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace {

std::vector<std::uint8_t> Bytes(std::string_view s)
{
    return {
        reinterpret_cast<const std::uint8_t*>(s.data()), reinterpret_cast<const std::uint8_t*>(s.data() + s.size())};
}

// clang-format off
}
// clang-format on

extern "C" std::vector<std::vector<std::uint8_t>> QualFuzzerSeeds()
{
    return {
        Bytes("GET /v1/users/42?a=1 HTTP/1.1\r\nHost: 127.0.0.1:8080\r\n\r\n"),
        Bytes("POST /items HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ntest\r\n0\r\n\r\n"),
        Bytes("POST /smuggle HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"),
        Bytes("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello"),
        Bytes("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"),
        Bytes("/../etc/passwd%00?k=v"),
    };
}

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size)
{
    if (size == 0) {
        return 0;
    }

    const std::size_t stride = 1u + (data[0] % 23u);

    /**
     * 1) Incremental Beast request_parser matching Server limits (64 KiB header, 1 MiB body)
     */
    {
        boost::beast::http::request_parser<boost::beast::http::string_body> parser;
        parser.header_limit(64 * 1024);
        parser.body_limit(1024 * 1024);
        parser.eager(false);
        std::size_t off = 0;
        while (off < size) {
            const std::size_t chunk = std::min(stride, size - off);
            boost::system::error_code ec;
            const std::size_t consumed = parser.put(boost::asio::buffer(data + off, chunk), ec);
            if (ec && ec != boost::beast::http::error::need_more) {
                break;
            }
            if (parser.is_header_done()) {
                parser.eager(true);
            }
            if (parser.is_done() || consumed == 0) {
                break;
            }
            off += consumed;
        }
    }

    /**
     * 2) Incremental Beast response_parser matching Http11Connection limits
     */
    {
        boost::beast::http::response_parser<boost::beast::http::string_body> parser;
        parser.header_limit(64 * 1024);
        parser.body_limit(1024 * 1024);
        parser.eager(true);
        std::size_t off = 0;
        while (off < size) {
            const std::size_t chunk = std::min(stride, size - off);
            boost::system::error_code ec;
            const std::size_t consumed = parser.put(boost::asio::buffer(data + off, chunk), ec);
            if (ec && ec != boost::beast::http::error::need_more) {
                break;
            }
            if (parser.is_done() || consumed == 0) {
                break;
            }
            off += consumed;
        }
    }

    /**
     * 3) Router target validation & matching
     */
    static auto router_handler = []() {
        bbt::infra::http::Router r;
        r.AddRoute(
            "GET", "/v1/users/{id}", [](bbt::infra::http::Request&) { return bbt::infra::http::Text(200, "ok"); });
        r.AddRoute("POST", "/items/{kind}/sub", [](bbt::infra::http::Request&) {
            return bbt::infra::http::Text(201, "created");
        });
        return r.Build().value();
    }();
    bbt::infra::http::IncomingRequest req;
    req.method = (data[0] & 1u) ? "GET" : "POST";
    req.target.assign(reinterpret_cast<const char*>(data), std::min<std::size_t>(size, 1024));
    bbt::infra::IncomingCallContext call_ctx{};
    (void)router_handler(call_ctx, std::move(req));
    return 0;
}
