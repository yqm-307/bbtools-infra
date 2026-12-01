/**
 * @file CloseSupport.hpp
 * @brief config watch 私有逻辑关闭状态。
 */
#pragma once

#include <atomic>

namespace bbt::infra::config_detail {
class ManagedCloseState {
public:
    bool BeginClose() noexcept;

    void MarkClosed() noexcept { m_phase.store(kClosed); }

    bool IsOpen() const noexcept { return m_phase.load() == kOpen; }

private:
    enum Phase : int { kOpen, kClosing, kClosed };

    std::atomic<int> m_phase{kOpen};
};

// clang-format off
}
// clang-format on
