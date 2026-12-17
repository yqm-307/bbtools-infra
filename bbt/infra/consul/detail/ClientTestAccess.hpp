#pragma once

/**
 * @brief Consul 测试专用屏障，不属于公共 API；不执行用户回调。
 */
#include <atomic>
#include <memory>
#include <mutex>
#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

namespace bbt::infra::consul {
class Client;

struct HealthDeliveryPause {
    std::atomic<bool> reached{false};
    bbt::coroutine::sync::CoWaiter::SPtr resume = bbt::coroutine::sync::CoWaiter::Create();
};

struct ClientTestAccess {

    /**
     * @brief 为下一次健康查询交付安装一次性屏障。
     */
    bbt_co_domain_only static std::shared_ptr<HealthDeliveryPause> PauseHealthDelivery(const Client& client);

    /**
     * @brief 仅由协议测试定义。持锁期间阻止操作登记为在途。
     */
    bbt_co_domain_only static std::unique_lock<std::mutex> LockOperationAdmission(const Client& client);
};

// clang-format off
}
// clang-format on
