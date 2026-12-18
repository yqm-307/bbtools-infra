/**
 * @file infra.hpp
 * @brief bbtools-infra 顶层统一入口头文件（公共底座）。
 *
 * 引入本头即可获取 infra 公共底座契约；各业务/协议模块因存在独立开关与可选依赖，
 * 请按所链接的 CMake target 搭配对应模块入口头使用，例如：
 *   - `#include <bbt/infra/net/net.hpp>`
 *   - `#include <bbt/infra/http/http.hpp>`
 *   - `#include <bbt/infra/redis/redis.hpp>`
 *   - `#include <bbt/infra/rpc/rpc.hpp>`
 *   - `#include <bbt/infra/mongo/mongo.hpp>`
 *   - `#include <bbt/infra/config/config.hpp>`
 */
#pragma once

#include <bbt/infra/common/common.hpp>
