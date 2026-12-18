/**
 * 公开版本头与弃用宏契约验证：
 * - 校验三段版本宏组合与字符串、数值编码上限及 BBT_INFRA_VERSION_AT_LEAST 逻辑；
 * - 校验 BBT_INFRA_DEPRECATED 宏在 C++17 下可作用于函数与类型声明。
 */
#include <cstdio>
#include <string>

#include <bbt/infra/common/Version.hpp>

namespace {

int g_failures = 0;

void Check(bool cond, const char* expr, const char* file, int line)
{
    if (!cond) {
        ++g_failures;
        std::fprintf(stderr, "FAIL %s:%d: %s\n", file, line, expr);
    }
}

#define CHECK(cond) Check(static_cast<bool>(cond), #cond, __FILE__, __LINE__)

BBT_INFRA_DEPRECATED("0.2.0", "NewApi()") int LegacyHelper()
{
    return 42;
}

struct BBT_INFRA_DEPRECATED("0.2.0", "NewType") LegacyType {
    int value{7};
};

// clang-format off
}
// clang-format on

int main()
{
    static_assert(BBT_INFRA_VERSION_MAJOR >= 0, "MAJOR must be non-negative");
    static_assert(BBT_INFRA_VERSION_MINOR >= 0 && BBT_INFRA_VERSION_MINOR < 100, "MINOR must be in 0..99");
    static_assert(BBT_INFRA_VERSION_PATCH >= 0 && BBT_INFRA_VERSION_PATCH < 100, "PATCH must be in 0..99");
    static_assert(
        BBT_INFRA_VERSION_NUMBER
            == BBT_INFRA_VERSION_MAJOR * 10000 + BBT_INFRA_VERSION_MINOR * 100 + BBT_INFRA_VERSION_PATCH,
        "VERSION_NUMBER formula mismatch");
    static_assert(
        BBT_INFRA_VERSION_AT_LEAST(BBT_INFRA_VERSION_MAJOR, BBT_INFRA_VERSION_MINOR, BBT_INFRA_VERSION_PATCH),
        "current version must satisfy AT_LEAST(self)");
    static_assert(
        !BBT_INFRA_VERSION_AT_LEAST(BBT_INFRA_VERSION_MAJOR, BBT_INFRA_VERSION_MINOR, BBT_INFRA_VERSION_PATCH + 1),
        "current version must not satisfy AT_LEAST(patch + 1)");
    static_assert(
        !BBT_INFRA_VERSION_AT_LEAST(BBT_INFRA_VERSION_MAJOR + 1, 0, 0),
        "current version must not satisfy AT_LEAST(major + 1)");

    const std::string expected = std::to_string(BBT_INFRA_VERSION_MAJOR) + "." + std::to_string(BBT_INFRA_VERSION_MINOR)
                                 + "." + std::to_string(BBT_INFRA_VERSION_PATCH);
    CHECK(expected == BBT_INFRA_VERSION_STRING);

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#endif
    CHECK(LegacyHelper() == 42);
    LegacyType legacy{};
    CHECK(legacy.value == 7);
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

    if (g_failures != 0) {
        std::fprintf(stderr, "Test_version failed with %d error(s)\n", g_failures);
        return 1;
    }
    return 0;
}
