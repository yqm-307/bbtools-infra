#include <cstdlib>
#include <cstring>
#include <iostream>

namespace {

[[gnu::noinline]] void LeakBlock()
{
    volatile char* buf = new char[1024];
    buf[0] = 0x5a;
    buf = nullptr;
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    if (argc != 2) {
        std::cerr << "usage: Qual_lsan_probe <clean|leak>\n";
        return 2;
    }
    if (std::strcmp(argv[1], "clean") == 0) {
        auto* buf = new char[256];
        buf[0] = 1;
        delete[] buf;
        return 0;
    }
    if (std::strcmp(argv[1], "leak") == 0) {
        LeakBlock();
        return 0;
    }
    std::cerr << "unknown mode: " << argv[1] << "\n";
    return 2;
}
