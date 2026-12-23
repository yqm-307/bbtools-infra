/**
 * @file Watch.hpp
 * @brief 最小 watch：在项目协程执行域内轮询 source，按 (version, revision) 去重后回调消费者。
 *
 * 覆盖：初始快照、版本更新、重复版本去重、失败与恢复通知、关闭与晚到通知收口。
 * 回调在协程域执行，不新增 I/O 线程，不在第三方线程执行应用逻辑。
 *
 * 契约来源：docs/decisions/0006-infra-foundation-and-dynamic-config.md；公开契约与边界整理见 docs/guides/config-watch.md。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/infra/common/CoWait.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/config/Snapshot.hpp>
#include <bbt/infra/config/interface/ISource.hpp>

namespace bbt::infra::config {

/**
 * @brief 事件种类：Initial 为首次快照，Updated 为版本变化，Failed/Recovered 为读取失败与恢复。
 */
enum class WatchEventKind { Initial, Updated, Failed, Recovered };

/**
 * @brief 投递给消费者的一次事件。
 */
struct WatchEvent {

    /* 事件种类。 */
    WatchEventKind kind{WatchEventKind::Initial};

    /* Initial、Updated、Recovered 时有效。 */
    Snapshot snapshot;

    /* Failed 时有效。 */
    Error error;
};

/**
 * @brief watch 选项。
 */
struct WatchOptions {

    /* 轮询间隔，须大于零。 */
    std::chrono::milliseconds poll_interval{100};

    /* 是否投递首次快照。 */
    bool deliver_initial{true};
};

/**
 * @brief 消费者回调类型。
 */
using WatchCallback = std::function<void(const WatchEvent&)>;

/**
 * @brief 轮询与回调快照；投递计数在回调获准执行时增加。
 */
struct WatchStats {
    bool closed{false};
    bool callback_inflight{false};
    bool source_failing{false};
    std::uint64_t polls_total{0};
    std::uint64_t poll_failures_total{0};
    std::uint64_t deliveries_total{0};
    std::uint64_t initial_delivered{0};
    std::uint64_t updates_delivered{0};
    std::uint64_t failures_delivered{0};
    std::uint64_t recoveries_delivered{0};
};

/**
 * @brief 轮询 watch 的句柄：拥有 source 与回调，在协程域内按 (version, revision) 去重后投递事件。
 *
 * Close 立即封口，不等正在执行的回调；Shutdown 限时等待已获准的回调。
 * IsClosed 只表示逻辑封口，CloseReason 首次发布后固定。
 * 创建、使用及最后一次释放均须在受管协程内。
 * 轮询任务仅弱持有实现，析构只请求封口，不等待轮询任务退出。
 *
 * 回调与源约束（前置条件，违反即超出本契约）：
 *   - ISource::Read() 与消费者回调在轮询协程内联执行，须同步返回。
 *   - 回调不得阻塞。
 *   - poll_interval 必须大于零，且不超过 std::numeric_limits<int>::max() 毫秒（协程定时器的 int 毫秒口径），否则 Create 返回 InvalidArgument。
 */
class Watcher final : public std::enable_shared_from_this<Watcher>, public bbt::co::CoRuntimeOnly {
public:
    /**
     * @brief Watcher 的共享句柄类型。
     */
    using SPtr = std::shared_ptr<Watcher>;

    /**
     * @brief 创建 watcher 并注册轮询协程。
     *
     * 域外返回 InvalidContext，不启动轮询；poll_interval 非法返回 InvalidArgument；
     * 运行时不可用或协程注册失败返回 RuntimeUnavailable。
     * @param source 配置源。
     * @param callback 消费者回调。
     * @param options 选项。
     */
    BBT_INFRA_API static result<SPtr> Create(SourcePtr source, WatchCallback callback, WatchOptions options = {});

    /**
     * @brief 请求封口（不等待），见类说明。
     */
    BBT_INFRA_API ~Watcher() noexcept;

    /**
     * @brief 返回对象标识，用于运行时诊断。
     */
    BBT_INFRA_API bbt::co::CoObjectInfo GetObjectInfo() const;

    /**
     * @brief 在受管协程内立即封口，不等待 callback。域外返回 InvalidContext，不封口。
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * @brief 在受管协程内限时等待已获准的 callback，不等待轮询任务退出。
     * 域外调用与回调自等待均在封口前返回 InvalidContext。
     * 正在排空时被 Close 打断则返回首因。
     */
    BBT_INFRA_API bbt_co_async result<void> Shutdown(
        bbt::co::Deadline deadline,
        std::optional<Error> reason = std::nullopt);

    /**
     * @brief 首个关闭原因；封口前为空，封口后固定。
     */
    BBT_INFRA_API std::optional<Error> CloseReason() const noexcept;

    /**
     * 只表示不再接纳回调，不证明轮询任务已退出。
     */
    BBT_INFRA_API bool IsClosed() const noexcept;

    /**
     * @brief 读取诊断快照，不读源也不等待回调结束。
     */
    BBT_INFRA_API WatchStats Stats() const noexcept;

    /**
     * @brief 实现细节类型，在 .cc 中定义；此处仅前向声明，消费者不可使用其成员。
     */
    class Impl;

private:
    explicit Watcher(std::shared_ptr<Impl> impl);
    std::shared_ptr<Impl> m_impl;
};

// clang-format off
}
// clang-format on
