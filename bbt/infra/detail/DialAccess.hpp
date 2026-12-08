#pragma once

#include <bbt/infra/net/ISource.hpp>

namespace bbt::infra::net {

/**
 * 物理记账入口。能力不支持时在调用来源前返回 operation_not_supported，
 * 不创建预留、不提交拨号。
 */
struct DialAccess {
    static PhysicalDialResult Connect(
        ISource& source,
        const Address& address,
        const bbt::coroutine::WaitOptions& options,
        const PhysicalDialBudget& budget);
};

// clang-format off
}
// clang-format on
