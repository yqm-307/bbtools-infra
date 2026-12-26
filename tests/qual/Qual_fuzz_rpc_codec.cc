#include <bbt/infra/common/Codec.hpp>
#include <bbt/infra/common/PositionalCodec.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/rpc/SessionCodec.hpp>
#include <bbt/infra/rpc/detail/FrameProtocol.hpp>

#include <algorithm>
#include <cstdint>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

extern "C" std::vector<std::vector<std::uint8_t>> QualFuzzerSeeds()
{
    std::vector<std::vector<std::uint8_t>> seeds;
    seeds.push_back({0x00, 0x00, 0x00, 0x00});
    seeds.push_back({0x00, 0x00, 0x00, 0x04, 0x08, 0x01, 0x10, 0x02});
    seeds.push_back({0xff, 0xff, 0xff, 0xff, 0x08, 0x01});
    bbt::infra::rpc::SessionFrame hello;
    hello.kind = bbt::infra::rpc::FrameKind::Hello;
    hello.peer_identity = "qual-peer";
    hello.session_epoch = 1;
    hello.connection_nonce = 42;
    if (auto encoded = bbt::infra::rpc::EncodeFramedSessionFrame(hello)) {
        seeds.push_back(std::move(encoded.value()));
    }
    const auto tup = std::make_tuple(std::int64_t{7}, std::string{"ok"}, true, 1.5);
    if (auto pos = bbt::infra::rpc::EncodeTuple(tup, std::make_index_sequence<4>{})) {
        seeds.push_back(std::move(pos.value()));
    }
    return seeds;
}

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size)
{
    if (size == 0) {
        return 0;
    }

    /**
     * 1) Direct protobuf SessionFrame decode
     */
    (void)bbt::infra::rpc::DecodeSessionFrame(data, size);

    /* 2) Incremental SessionFrameDecoder with varied split stride and max_frame_bytes */
    const std::size_t limit = (data[0] & 1u) ? 1024u : 65536u;
    const std::size_t stride = 1u + (data[0] % 19u);
    bbt::infra::rpc::SessionFrameDecoder decoder(limit);
    std::size_t offset = 1;
    while (offset < size) {
        const std::size_t n = std::min(stride, size - offset);
        auto feed_res = decoder.Feed(data + offset, n);
        offset += n;
        if (!feed_res) {
            break;
        }
        for (int drained = 0; drained < 8; ++drained) {
            auto next = decoder.Next();
            if (!next || !next.value().has_value()) {
                break;
            }
        }
    }

    /**
     * 3) Common codecs & UTF-8 validator
     */
    const std::vector<std::uint8_t> bytes(data, data + size);
    (void)bbt::infra::Codec<std::string>::Decode(bytes);
    (void)bbt::infra::rpc::DecodeTuple<std::int64_t, std::string, bool, double>(bytes, std::make_index_sequence<4>{});
    (void)bbt::infra::rpc::DecodeAt<std::string>(bytes, 1);
    return 0;
}
