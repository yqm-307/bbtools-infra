#pragma once

#include <functional>
#include <bbt/infra/net/ISource.hpp>

namespace bbt::infra::net {

class TlsSource;

/**
 * 物理记账入口。能力不支持时在调用来源前返回 operation_not_supported，
 * 不创建预留、不提交拨号。
 */
struct DialAccess {

    /**
     * 让提供 TLS 配置的适配器在发起 TCP 拨号前拒绝无效配置。
     */
    static std::error_code PreflightTlsConfiguration(const TlsSource& source) noexcept;

    /**
     * on_tls_transport 只允许提前关闭传输；TLS 建连期间拨号预留仍由原持有者持有。
     */
    static PhysicalDialResult Connect(
        ISource& source,
        const Address& address,
        const bbt::coroutine::WaitOptions& options,
        const PhysicalDialBudget& budget,
        const std::function<void(const std::shared_ptr<IConnection>&)>& on_tls_transport = {});
};

// clang-format off
}
// clang-format on
