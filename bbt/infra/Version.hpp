/**
 * @file Version.hpp
 * @brief bbtools-infra 编译期版本真源与公开弃用宏。
 *
 * 源码内固定维护主/次/修订三段版本号（MAJOR.MINOR.PATCH），并与根 CMakeLists.txt 及
 * CHANGELOG.md 保持同源；预发布候选（如 v0.1.0-rc.1）与正式版（v0.1.0）渠道身份由不可移动
 * Git tag 承载，从而保证 Stable 可从已验证 RC 的同一 commit SHA 晋级。
 * Stable 模块的弃用声明统一使用 BBT_INFRA_DEPRECATED(since, replacement)。
 */
#pragma once

/**
 * @brief 主版本号（SemVer MAJOR）。
 */
#define BBT_INFRA_VERSION_MAJOR 0

/**
 * @brief 次版本号（SemVer MINOR，范围 0..99）。
 */
#define BBT_INFRA_VERSION_MINOR 1

/**
 * @brief 修订版本号（SemVer PATCH，范围 0..99）。
 */
#define BBT_INFRA_VERSION_PATCH 0

/**
 * @brief 三段版本字符串（不含前导 v 与预发布后缀，如 "0.1.0"）。
 */
#define BBT_INFRA_VERSION_STRING "0.1.0"

/**
 * @brief 数值编码版本号（MAJOR * 10000 + MINOR * 100 + PATCH）。
 *
 * 仅用于 MINOR < 100 且 PATCH < 100 的三段版本比较（由 CI 校验强制约束上限）；
 * 不区分同一 X.Y.Z 下的预发布候选与正式版。推荐优先使用 BBT_INFRA_VERSION_AT_LEAST。
 */
#define BBT_INFRA_VERSION_NUMBER                                                                                       \
    ((BBT_INFRA_VERSION_MAJOR) * 10000 + (BBT_INFRA_VERSION_MINOR) * 100 + (BBT_INFRA_VERSION_PATCH))

/**
 * @brief 逐字段判断当前版本是否不低于给定三段版本号（无数值位宽碰撞）。
 *
 * @param major 目标主版本号。
 * @param minor 目标次版本号。
 * @param patch 目标修订版本号。
 */
#define BBT_INFRA_VERSION_AT_LEAST(major, minor, patch)                                                                \
    ((BBT_INFRA_VERSION_MAJOR) > (major)                                                                               \
     || ((BBT_INFRA_VERSION_MAJOR) == (major)                                                                          \
         && ((BBT_INFRA_VERSION_MINOR) > (minor)                                                                       \
             || ((BBT_INFRA_VERSION_MINOR) == (minor) && (BBT_INFRA_VERSION_PATCH) >= (patch)))))

/**
 * @brief 标记公开接口已弃用并在编译期输出迁移提示。
 *
 * 仅用于受控弃用过渡窗口内的 Stable 公开符号（详见 docs/stability.md）。
 *
 * @param since 开始弃用的版本号字符串字面量（如 "0.2.0"）。
 * @param replacement 推荐替代接口或迁移说明字符串字面量。
 */
#define BBT_INFRA_DEPRECATED(since, replacement)                                                                       \
    [[deprecated("bbt::infra deprecated since " since "; use " replacement)]]
