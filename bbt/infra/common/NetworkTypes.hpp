/**
 * @file NetworkTypes.hpp
 * @brief 调用选项、网络装配值类型与入站调用上下文。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>

#include <bbt/infra/common/CoWait.hpp>
#include <bbt/infra/common/Result.hpp>

namespace bbt::infra {

/**
 * @brief 调用选项，只携带单调时钟的绝对期限。
 *
 * 业务取消不由 infra 令牌表达：等待中的取消来自协程级 RequestCancel（WaitStatus::Cancelled），
 * 业务级取消由上层经带载荷的 Notify（CoEventValue）表达，再把 Completed 解释为业务终态。
 */
struct CallOptions {

    /**
     * 绝对截止时刻（单调时钟）。
     */
    bbt::co::Deadline deadline;
};

/**
 * @brief 最大连接数上限。
 */
inline constexpr std::size_t kNetworkLimitsMaxConnections = 1000000;

/**
 * @brief 最大在途请求数上限。
 */
inline constexpr std::size_t kNetworkLimitsMaxInflight = 1000000;

/**
 * @brief 报文头上限（字节）的上限。
 */
inline constexpr std::size_t kNetworkLimitsMaxHeaderBytes = 16 * 1024 * 1024;

/**
 * @brief 报文体上限（字节）的上限。
 */
inline constexpr std::size_t kNetworkLimitsMaxBodyBytes = 1024 * 1024 * 1024;

/**
 * @brief 入站请求超时上限（24 小时）。
 */
inline constexpr std::chrono::milliseconds kNetworkLimitsMaxIncomingTimeout{std::chrono::hours{24}};

/**
 * @brief 网络层装配上限，由 ValidateNetworkLimits 校验。
 *
 * 各项须显式给出、大于零且不超过对应上限；incoming_timeout 另须不超过 24 小时。
 */
struct NetworkLimits {

    /**
     * 最大连接数，范围 (0, kNetworkLimitsMaxConnections]。
     */
    std::size_t max_connections;

    /**
     * 最大在途请求数，范围 (0, kNetworkLimitsMaxInflight]。
     */
    std::size_t max_inflight;

    /**
     * 报文头上限（字节），范围 (0, kNetworkLimitsMaxHeaderBytes]。
     */
    std::size_t max_header_bytes;

    /**
     * 报文体上限（字节），范围 (0, kNetworkLimitsMaxBodyBytes]。
     */
    std::size_t max_body_bytes;

    /**
     * 入站请求超时，范围 (0, kNetworkLimitsMaxIncomingTimeout]。
     */
    std::chrono::milliseconds incoming_timeout;
};

/**
 * @brief 监听地址：主机名或地址与端口。
 */
struct ListenAddress {

    /**
     * 监听主机。
     */
    std::string host;

    /**
     * 监听端口。
     */
    std::uint16_t port;
};

/**
 * @brief 入站调用的上下文：绝对截止时刻与对端主体。
 */
struct IncomingCallContext {

    /**
     * 入站调用的绝对截止时刻。
     */
    bbt::co::Deadline deadline;

    /**
     * 对端主体，由可信传输提供；trusted-network 模式下恒为空。
     */
    std::string peer_principal;
};

/**
 * @brief 校验 NetworkLimits 装配值：各项须大于零且不超过对应上限。
 * @param limits 待校验的装配值。
 * @return 通过返回 ok；违规返回 InvalidArgument。
 */
BBT_INFRA_API result<void> ValidateNetworkLimits(const NetworkLimits& limits);

// clang-format off
}
// clang-format on
