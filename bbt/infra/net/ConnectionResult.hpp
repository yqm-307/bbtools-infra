#pragma once

/**
 * @file ConnectionResult.hpp
 * @brief 协议无关的连接交付结果。
 */
#include <memory>
#include <system_error>

#include <bbt/infra/net/ICoConnection.hpp>
#include <bbt/infra/net/ReclaimReceipt.hpp>

namespace bbt::infra::net {

/**
 * @brief 一次出站建连或入站接纳的结算；失败不会交付连接。
 */
struct ConnectionResult {
    std::error_code error;

    /* 成功时由调用方接管连接的关闭责任；失败时为空。 */
    std::shared_ptr<ICoConnection> connection;

    /* 物理回收凭据，不是关闭或等待句柄。成功时与连接的 IsReleased() 同源。
     * 提交前被拒绝或 TCP Accept 失败时无效。TCP Connect 一旦提交被接纳，即使后续
     * 超时、取消或失败，仍返回有效凭据，由原 owner 收口未交付连接。 */
    ReclaimReceipt reclaim;
};

// clang-format off
}
// clang-format on