#include <bbt/infra/redis/detail/Detail.hpp>
#include <hiredis/hiredis.h>

#include <algorithm>
#include <cstdint>
#include <memory>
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
        Bytes("+PONG\r\n"),
        Bytes("-ERR bad\r\n"),
        Bytes(":42\r\n"),
        Bytes("$5\r\nhello\r\n"),
        Bytes("$-1\r\n"),
        Bytes("*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n"),
        Bytes("|1\r\n+k\r\n+v\r\n%1\r\n+a\r\n~2\r\n#t\r\n,3.14\r\n"),
        Bytes(">2\r\n+message\r\n$4\r\nbody\r\n"),
        Bytes("=9\r\ntxt:hello\r\n"),
        Bytes("(123456789012345678901234567890\r\n"),
        Bytes("_\r\n"),
    };
}

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size)
{
    if (size == 0) {
        return 0;
    }

    const std::size_t stride = 1u + (data[0] % 17u);

    /**
     * 1) Custom incremental RESP3 parser with arbitrary chunk splits
     */
    {
        bbt::infra::redis_detail::Resp3Reader reader;
        std::size_t off = 0;
        while (off < size) {
            const std::size_t n = std::min(stride, size - off);
            reader.Feed(std::string_view(reinterpret_cast<const char*>(data + off), n));
            off += n;
            for (int drained = 0; drained < 8; ++drained) {
                auto next = reader.Next();
                if (!next) {
                    off = size;
                    break;
                }
                if (!next.value().has_value()) {
                    break;
                }
                auto val = std::move(*next.value());
                bbt::infra::redis_detail::StripReplyAttributes(val);
            }
        }
    }

    /**
     * 2) Hiredis RESP2 reader + DecodeReply (capped maxbuf/maxelements in harness to avoid OOM)
     */
    {
        using ReaderPtr = std::unique_ptr<redisReader, decltype(&redisReaderFree)>;
        ReaderPtr reader(redisReaderCreate(), &redisReaderFree);
        if (reader) {
            reader->maxbuf = 128 * 1024;
            reader->maxelements = 4096;
            if (redisReaderFeed(reader.get(), reinterpret_cast<const char*>(data), size) == REDIS_OK) {
                void* raw = nullptr;
                for (int drained = 0; drained < 4; ++drained) {
                    if (redisReaderGetReply(reader.get(), &raw) != REDIS_OK || raw == nullptr) {
                        break;
                    }
                    std::unique_ptr<redisReply, decltype(&freeReplyObject)> guard(
                        static_cast<redisReply*>(raw), &freeReplyObject);
                    (void)bbt::infra::redis_detail::DecodeReply(guard.get());
                }
            }
        }
    }
    return 0;
}
