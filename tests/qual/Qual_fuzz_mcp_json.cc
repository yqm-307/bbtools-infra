#include <bbt/infra/config/FileSource.hpp>
#include <bbt/infra/config/Value.hpp>
#include <bbt/infra/mcp/JsonValue.hpp>
#include <bbt/infra/mcp/detail/Protocol.hpp>

#ifdef BBT_QUAL_HAS_MONGO
#include <bbt/infra/mongo/Bson.hpp>
#endif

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
        Bytes(R"({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}})"),
        Bytes(R"({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}})"),
        Bytes(R"({"a":1,"a":2})"),
        Bytes(R"({"$numberLong":"9223372036854775807"})"),
        Bytes(R"([[[[[[[[[[1]]]]]]]]]])"),
        Bytes("version = 3\na = 1\nb = true\nc = 3.14\n"),
    };
}

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size)
{
    const std::string_view sv(reinterpret_cast<const char*>(data), size);

    /**
     * 1) MCP strict JSON DOM + JSON-RPC 2.0 request frame parser
     */
    (void)bbt::infra::mcp::JsonValue::Parse(sv, 64 * 1024, 32);
    bbt::infra::mcp::ProtocolLimits limits{};
    limits.max_message_bytes = 64 * 1024;
    limits.max_depth = 32;
    std::optional<bbt::infra::mcp::RequestId> detected_id;
    bool notif = false;
    (void)bbt::infra::mcp::ParseRequestFrame(sv, limits, &detected_id, &notif);

    /* 2) Config Value scalar parsers & fingerprint */
    std::map<std::string, std::string> kv;
    kv["k"] = std::string(sv.substr(0, 128));
    auto val = bbt::infra::config::Value::FromMap(std::move(kv));
    (void)val.GetInt64("k");
    (void)val.GetDouble("k");
    (void)val.GetBool("k");
    (void)val.Fingerprint();

#ifdef BBT_QUAL_HAS_MONGO

    /**
     * 3) Mongo BSON / Extended JSON parser
     */
    (void)bbt::infra::mongo::Document::FromJson(sv);
    (void)bbt::infra::mongo::Bson::FromJson(sv);
#endif
    return 0;
}
