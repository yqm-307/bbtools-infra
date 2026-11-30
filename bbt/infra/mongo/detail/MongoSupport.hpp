/**
 * mongo 模块内部支撑：完成回投用的共享 executor strand 封装、
 * operation waiter registry、受管对象关闭态机、WaitStatus 映射与对象身份工厂。
 * 与 http_detail / redis_detail 的同名机制同构但独立副本——各模块实现互不
 * 引用，本头仅供 bbt/infra/mongo/detail/ 使用，不安装、不进公开面。
 *
 * 统一执行域：bbt::coroutine::io::GetExecutor() 返回的共享 executor
 * 派生 strand，实际驱动线程是 Scheduler 现有 PollOnce 事件循环线程。
 * 本模块的阻塞 driver 调用不落在 io 域（worker 线程承担），io 域只用
 * 于完成回投——TryPost 是「发起型投递」的唯一入口，Seal 后一律拒绝。
 */
#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/strand.hpp>

#include <bbt/coroutine/detail/LocalThread.hpp>
#include <bbt/coroutine/detail/Processer.hpp>
#include <bbt/coroutine/object/CoObject.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/coroutine/io/IoExecutor.hpp>

#include <bbt/infra/Result.hpp>

namespace bbt::infra::mongo_detail {

using IoStrand = boost::asio::strand<boost::asio::any_io_executor>;

/**
 * MongoIoEngine：完成回投的串行执行域封装（不拥有 io_context 或线程）。
 * 所有发起型投递经 TryPost 入口，m_post_mtx 内先查停止标志再入队，
 * 保证 Seal 之后不会再有新 handler 落进已封队列。
 */
class MongoIoEngine {
public:
    /**
     * 控制线程调用，幂等且至多生效一次：经 bbt::coroutine::io::GetExecutor()
     * 取得共享 executor 并建立 strand。executor 不可得/无效时返回
     * RuntimeUnavailable——infra 不接触原始 io_context，无法自治兜底。
     */
    result<void> Start();

    /**
     * 所有「发起型」投递必须经此入口。返回 false 表示 io 域未启动、
     * 已封，或 post 自身分配失败——调用方按「执行域不可达」处理。
     * noexcept 调用方依赖本方法不向调用方抛：post 可能抛 bad_alloc，
     * 统一吞为 false。
     */
    template <class F> bool TryPost(F&& f);

    /**
     * 关闭链路调用：封死 TryPost，此后新投递一律拒绝。
     * 不承诺任何已受理 handler 已落定——落定判据是 owner 的在途计数。
     */
    void Seal() noexcept;

private:
    std::optional<IoStrand> m_io;
    std::mutex m_post_mtx;

    /**
     * m_post_mtx 保护
     */
    bool m_stopped{false};
};

/**
 * WaitStatus → 请求侧 Error 的固定映射（Completed 不出现）。
 */
Error WaitStatusToError(bbt::coroutine::WaitStatus status);

/**
 * 登记已占用等待位的 operation；每项 operation 有独立的 CoWaiter 和结果。
 * 封口只拒绝后续登记，不广播 Notify：只有发布该 op 结果的 Finish 才能唤醒。
 */
class OperationWaiterRegistry {
public:
    bool Register(const bbt::coroutine::sync::CoWaiter::SPtr& waiter);

    void Unregister(const bbt::coroutine::sync::CoWaiter* waiter) noexcept;

    void Seal() noexcept;

private:
    std::mutex m_mtx;
    bool m_sealed{false};
    std::vector<bbt::coroutine::sync::CoWaiter::SPtr> m_waiters;
};

/**
 * 每个受管对象一份的关闭态机：Open→Closing→Closed，不重开。
 * 由 owner 发起关闭，物理清理落定后才发布 Closed。
 */
class ManagedCloseState {
public:
    enum Phase : int { kOpen = 0, kClosing = 1, kClosed = 2 };

    ManagedCloseState() = default;

    /**
     * Open→Closing；仅首次返回 true，调用方据此执行一次性 teardown。
     */
    bool BeginClose() noexcept;

    /**
     * 物理清理落定：幂等。
     * 「Closed = 后端不会再访问本组件拥有的操作资源」，而非仅收到关闭意图。
     */
    void MarkClosed() noexcept;

    bool IsClosed() const noexcept { return m_phase.load() == kClosed; }

    bool IsOpen() const noexcept { return m_phase.load() == kOpen; }

private:
    std::atomic<int> m_phase{kOpen};
};

/**
 * CreateObjectInfo 的前置条件是「运行时已初始化」；
 * 抛出的 logic_error 统一映射为 RuntimeUnavailable。
 */
result<bbt::coroutine::CoObjectInfo> NewObjectInfo(std::string kind);

// clang-format off
}
// clang-format on

#include <bbt/infra/mongo/detail/__TMongoSupport.hpp>
