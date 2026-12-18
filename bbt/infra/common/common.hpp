/**
 * @file common.hpp
 * @brief bbtools-infra 公共底座统一入口头文件。
 *
 * 聚合版本宏、统一结果/错误类型（Result）、协程等待辅助、通用网络装配值类型、
 * 编解码定制点（Codec / ValueCodec / PositionalCodec）与对象生命周期统计。
 */
#pragma once

#include <bbt/infra/common/Version.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/common/CoWait.hpp>
#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Codec.hpp>
#include <bbt/infra/common/ValueCodec.hpp>
#include <bbt/infra/common/PositionalCodec.hpp>
#include <bbt/infra/common/ObjectLifecycleStats.hpp>
