#pragma once

/**
 * @brief stdio 内部测试阶段控制，不属于公共消费面；不执行用户回调。
 */
#include <atomic>
#include <functional>
#include <memory>
#include <utility>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/infra/mcp/McpStdioTransport.hpp>

namespace bbt::infra::mcp {
struct StdioTestPause {
    std::atomic<bool> reached{false};
    bbt::coroutine::sync::CoWaiter::SPtr resume = bbt::coroutine::sync::CoWaiter::Create();
};

struct StdioTestAccess {
    enum class Stage { CloseRecheck, Release };
    enum class WriterWait { EmptyQueue, WritableFd };

    struct WriterCancel {
        WriterCancel(WriterWait target, std::function<void()> cancel_current)
            : wait(target)
            , request_cancel(std::move(cancel_current))
        {
        }

        const WriterWait wait;
        const std::function<void()> request_cancel;
        std::atomic<bool> registered{false};
        std::atomic<bool> returned_cancelled{false};
    };

    static std::shared_ptr<StdioTestPause> Pause(McpStdioTransport& transport, Stage stage);
    static std::shared_ptr<const WriterCancel> CancelOnWriterWait(
        McpStdioTransport& transport,
        WriterWait wait,
        std::function<void()> cancel_current);
    static bool OnlyWritingFrame(const McpStdioTransport& transport);
};

// clang-format off
}
// clang-format on
