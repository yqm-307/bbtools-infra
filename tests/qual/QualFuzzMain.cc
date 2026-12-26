#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace {

constexpr std::size_t kEdgeMapSize = 65536;
constexpr std::size_t kMaxInputBytes = 8192;
constexpr std::size_t kMaxCorpusEntries = 4096;

std::uint8_t g_edge_bitmap[kEdgeMapSize]{};
std::uintptr_t g_prev_pc = 0;
std::size_t g_unique_edges = 0;
bool g_cov_enabled = false;

std::vector<std::uint8_t> Mutate(const std::vector<std::vector<std::uint8_t>>& corpus, std::mt19937_64& rng)
{
    auto buf = corpus[rng() % corpus.size()];
    const std::size_t mutations = 1 + (rng() % 4);
    for (std::size_t m = 0; m < mutations; ++m) {
        const std::size_t op = rng() % 8;
        if (op == 0 && !buf.empty()) {
            buf[rng() % buf.size()] ^= static_cast<std::uint8_t>(1u << (rng() % 8));
        } else if (op == 1 && !buf.empty()) {
            buf[rng() % buf.size()] = static_cast<std::uint8_t>(rng() & 0xffu);
        } else if (op == 2 && buf.size() < kMaxInputBytes) {
            const auto pos = static_cast<std::ptrdiff_t>(rng() % (buf.size() + 1));
            buf.insert(buf.begin() + pos, static_cast<std::uint8_t>(rng() & 0xffu));
        } else if (op == 3 && !buf.empty()) {
            const auto pos = static_cast<std::ptrdiff_t>(rng() % buf.size());
            const std::size_t len = std::min<std::size_t>(1 + (rng() % 16), buf.size() - static_cast<std::size_t>(pos));
            buf.erase(buf.begin() + pos, buf.begin() + pos + static_cast<std::ptrdiff_t>(len));
        } else if (op == 4 && buf.size() < kMaxInputBytes) {
            const auto& other = corpus[rng() % corpus.size()];
            if (!other.empty()) {
                const std::size_t take = std::min(other.size(), kMaxInputBytes - buf.size());
                const auto pos = static_cast<std::ptrdiff_t>(rng() % (buf.size() + 1));
                buf.insert(buf.begin() + pos, other.begin(), other.begin() + static_cast<std::ptrdiff_t>(take));
            }
        } else if (op == 5 && !buf.empty() && buf.size() < kMaxInputBytes) {
            const std::size_t start = rng() % buf.size();
            const std::size_t len = std::min<std::size_t>(1 + (rng() % 32), buf.size() - start);
            const std::size_t room = kMaxInputBytes - buf.size();
            const std::size_t count = std::min(len, room);
            std::vector<std::uint8_t> chunk(
                buf.begin() + static_cast<std::ptrdiff_t>(start),
                buf.begin() + static_cast<std::ptrdiff_t>(start + count));
            const auto dst = static_cast<std::ptrdiff_t>(rng() % (buf.size() + 1));
            buf.insert(buf.begin() + dst, chunk.begin(), chunk.end());
        } else if (op == 6 && buf.size() >= 4) {
            static constexpr std::uint32_t kInteresting[] = {
                0u, 1u, 0x7fu, 0x80u, 0xffu, 0x7fffu, 0x8000u, 0xffffu, 0x7fffffffu, 0x80000000u, 0xffffffffu};
            const std::uint32_t v = kInteresting[rng() % (sizeof(kInteresting) / sizeof(kInteresting[0]))];
            const std::size_t pos = rng() % (buf.size() - 3);
            buf[pos] = static_cast<std::uint8_t>((v >> 24) & 0xffu);
            buf[pos + 1] = static_cast<std::uint8_t>((v >> 16) & 0xffu);
            buf[pos + 2] = static_cast<std::uint8_t>((v >> 8) & 0xffu);
            buf[pos + 3] = static_cast<std::uint8_t>(v & 0xffu);
        } else if (buf.size() + 2 <= kMaxInputBytes) {
            static constexpr const char* kTokens[] = {
                "\r\n",
                "\r\n\r\n",
                "Content-Length: ",
                "Transfer-Encoding: chunked",
                "GET / HTTP/1.1\r\n",
                "\"jsonrpc\":\"2.0\"",
                "|1\r\n",
                ">1\r\n",
                "*2\r\n",
                "$4\r\n"};
            const std::string_view tok = kTokens[rng() % (sizeof(kTokens) / sizeof(kTokens[0]))];
            if (buf.size() + tok.size() <= kMaxInputBytes) {
                const auto pos = static_cast<std::ptrdiff_t>(rng() % (buf.size() + 1));
                buf.insert(
                    buf.begin() + pos,
                    reinterpret_cast<const std::uint8_t*>(tok.data()),
                    reinterpret_cast<const std::uint8_t*>(tok.data() + tok.size()));
            }
        }
    }
    return buf;
}

// clang-format off
}
// clang-format on

extern "C" void __sanitizer_cov_trace_pc(void)
{
    if (!g_cov_enabled) {
        return;
    }
    const auto pc = reinterpret_cast<std::uintptr_t>(__builtin_return_address(0));
    const auto edge = static_cast<std::uint16_t>(((pc >> 2) ^ (g_prev_pc >> 1)) & (kEdgeMapSize - 1));
    g_prev_pc = pc;
    if (g_edge_bitmap[edge] == 0) {
        g_edge_bitmap[edge] = 1;
        ++g_unique_edges;
    }
}

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size);
extern "C" std::vector<std::vector<std::uint8_t>> QualFuzzerSeeds();

int main(int argc, char** argv)
{
    std::uint64_t seed = 20261226;
    double seconds = 5.0;
    std::size_t max_iters = 0;
    bool negative_probe = false;
    std::string corpus_dir;

    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--seed" && i + 1 < argc) {
            seed = std::strtoull(argv[++i], nullptr, 10);
        } else if (arg == "--seconds" && i + 1 < argc) {
            seconds = std::strtod(argv[++i], nullptr);
        } else if (arg == "--max-iters" && i + 1 < argc) {
            max_iters = std::strtoull(argv[++i], nullptr, 10);
        } else if (arg == "--corpus-dir" && i + 1 < argc) {
            corpus_dir = argv[++i];
        } else if (arg == "--negative-probe") {
            negative_probe = true;
        } else {
            std::cerr << "usage: " << argv[0]
                      << " [--seed N] [--seconds S] [--max-iters N] [--corpus-dir DIR] [--negative-probe]\n";
            return 2;
        }
    }

    if (negative_probe) {

        /* Calibration negative control: intentional heap-buffer-overflow under ASan. */
        volatile auto* arr = new std::uint8_t[4]{1, 2, 3, 4};
        const volatile auto oob = arr[16];
        delete[] arr;
        return static_cast<int>(oob);
    }

    auto corpus = QualFuzzerSeeds();
    if (!corpus_dir.empty() && std::filesystem::is_directory(corpus_dir)) {
        for (const auto& entry : std::filesystem::directory_iterator(corpus_dir)) {
            if (!entry.is_regular_file()) {
                continue;
            }
            std::ifstream in(entry.path(), std::ios::binary);
            std::vector<std::uint8_t> bytes((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
            if (bytes.size() <= kMaxInputBytes) {
                corpus.push_back(std::move(bytes));
            }
        }
    }
    if (corpus.empty()) {
        corpus.push_back({'A'});
    }

    const auto start = std::chrono::steady_clock::now();
    const auto deadline = start + std::chrono::milliseconds(static_cast<std::int64_t>(seconds * 1000.0));

    std::size_t iters = 0;

    /**
     * Replay initial seeds first.
     */
    for (const auto& entry : corpus) {
        g_prev_pc = 0;
        g_cov_enabled = true;
        (void)LLVMFuzzerTestOneInput(entry.data(), entry.size());
        g_cov_enabled = false;
        ++iters;
    }

    const std::size_t seed_edges = g_unique_edges;
    std::mt19937_64 rng(seed);
    while (true) {
        if (max_iters > 0 && iters >= max_iters) {
            break;
        }
        if ((iters & 63u) == 0 && std::chrono::steady_clock::now() >= deadline) {
            break;
        }
        auto candidate = Mutate(corpus, rng);
        const std::size_t before = g_unique_edges;
        g_prev_pc = 0;
        g_cov_enabled = true;
        (void)LLVMFuzzerTestOneInput(candidate.data(), candidate.size());
        g_cov_enabled = false;
        if (g_unique_edges > before && corpus.size() < kMaxCorpusEntries) {
            corpus.push_back(std::move(candidate));
        }
        ++iters;
    }

    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
    const double exec_per_sec = elapsed_ms > 0 ? (static_cast<double>(iters) * 1000.0 / elapsed_ms) : 0.0;
    std::printf(
        "FUZZ_SUMMARY {\"seed\":%llu,\"iters\":%zu,\"elapsed_ms\":%lld,\"exec_per_sec\":%.1f,"
        "\"seed_edges\":%zu,\"unique_edges\":%zu,\"corpus_size\":%zu}\n",
        static_cast<unsigned long long>(seed),
        iters,
        static_cast<long long>(elapsed_ms),
        exec_per_sec,
        seed_edges,
        g_unique_edges,
        corpus.size());
    return 0;
}
