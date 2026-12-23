/**
 * @file Export.hpp
 * @brief 共享产物的公开符号标注；普通模块目标不设置共享定义。
 * @hideincludedbygraph
 */
#pragma once

/**
 * @brief 只标注共享目标承诺公开的类或函数。
 */
#if defined(BBT_INFRA_BUILDING_SHARED) && defined(BBT_INFRA_USING_SHARED)
#error "A target cannot build and import the infra shared API at the same time"
#elif defined(_WIN32) && defined(BBT_INFRA_BUILDING_SHARED)
#define BBT_INFRA_API __declspec(dllexport)
#elif defined(_WIN32) && defined(BBT_INFRA_USING_SHARED)
#define BBT_INFRA_API __declspec(dllimport)
#elif defined(__linux__) && (defined(BBT_INFRA_BUILDING_SHARED) || defined(BBT_INFRA_USING_SHARED))
#define BBT_INFRA_API __attribute__((visibility("default")))
#else
#define BBT_INFRA_API
#endif

/**
 * ELF 需保留逐成员导出的多态类型的 RTTI；MSVC 在类上标记 dllexport 会一并导出私有成员。
 */
#if defined(__linux__) && (defined(BBT_INFRA_BUILDING_SHARED) || defined(BBT_INFRA_USING_SHARED))
#define BBT_INFRA_TYPE_API BBT_INFRA_API
#define BBT_INFRA_LOCAL __attribute__((visibility("hidden")))
#else
#define BBT_INFRA_TYPE_API
#define BBT_INFRA_LOCAL
#endif