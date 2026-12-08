#pragma once

/**
 * @file ConnectionCloseOptions.hpp
 * @brief 已建连接的关闭意图。逻辑等待使用 coroutine 的原始 WaitOptions；不修改通用关闭契约。
 */
#include <bbt/infra/CloseOptions.hpp>
#include <utility>

namespace bbt::infra::net {

class ConnectionCloseOptions {
public:
    enum class Intent { Request, RequestAndWait, Observe };

    ConnectionCloseOptions() = default;

    /**
     * 接受已有的通用 Immediate / wait_release 选项；不把协议 reason 当作 native reason。
     */
    ConnectionCloseOptions(bbt::infra::CloseOptions options)
        : m_request(std::move(options))
    {
    }

    /**
     * 发起关闭，然后等待逻辑终态；等待取消或超时不会撤销封口。
     */
    static ConnectionCloseOptions WaitClosed(bbt::coroutine::WaitOptions wait = {})
    {
        return ConnectionCloseOptions(Intent::RequestAndWait, wait);
    }

    /**
     * 只观察既有终态；不发起封口，不接受新的 native reason。
     */
    static ConnectionCloseOptions ObserveClosed(bbt::coroutine::WaitOptions wait = {})
    {
        return ConnectionCloseOptions(Intent::Observe, wait);
    }

    Intent GetIntent() const noexcept { return m_intent; }

    const CloseOptions& RequestOptions() const noexcept { return m_request; }

    bbt::coroutine::WaitOptions LogicalWait() const noexcept { return {m_request.deadline}; }

private:
    ConnectionCloseOptions(Intent intent, bbt::coroutine::WaitOptions wait)
        : m_intent(intent)
    {
        m_request.deadline = wait.deadline;
    }

    Intent m_intent{Intent::Request};
    CloseOptions m_request;
};

// clang-format off
}
// clang-format on
