#pragma once

/**
 * Each wrapped test executable includes this in its single main translation unit.
 */
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <iterator>
#include <sys/socket.h>

/*
 * ---- 线网控制（仅本测试目标：--wrap=sendmsg）----
 * 选中 fd 的发送受 wire_budget 限制：有预算时按预算截断后走真实 sendmsg
 * （字节真实进入内核并到达对端），预算耗尽返回 EAGAIN。未选中的 fd 透传。
 */
std::atomic<int> g_selected_fd{-1};
std::atomic<std::size_t> g_wire_budget{0};
std::atomic<std::size_t> g_wire_bytes{0};
std::atomic<unsigned> g_send_calls{0};

extern "C" ssize_t __real_sendmsg(int, const msghdr*, int);

extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr* message, int flags)
{
    if (fd != g_selected_fd.load(std::memory_order_acquire)) {
        return __real_sendmsg(fd, message, flags);
    }
    g_send_calls.fetch_add(1, std::memory_order_acq_rel);
    auto remaining = g_wire_budget.load(std::memory_order_acquire);
    if (remaining == 0) {
        errno = EAGAIN;
        return -1;
    }
    iovec iov[64];
    auto bounded = *message;
    bounded.msg_iov = iov;
    bounded.msg_iovlen = 0;
    for (std::size_t i = 0; i < message->msg_iovlen && remaining && i < std::size(iov); ++i) {
        auto slice = message->msg_iov[i];
        slice.iov_len = std::min(remaining, slice.iov_len);
        remaining -= slice.iov_len;
        iov[bounded.msg_iovlen++] = slice;
    }
    const auto sent = __real_sendmsg(fd, &bounded, flags);
    if (sent > 0) {
        g_wire_budget.fetch_sub(static_cast<std::size_t>(sent), std::memory_order_acq_rel);
        g_wire_bytes.fetch_add(static_cast<std::size_t>(sent), std::memory_order_acq_rel);
    }
    return sent;
}

/**
 * 线网闸门：按连接 fd 控制预算；opening 为 0 时全部发送注入 EAGAIN。
 */
struct WireGate {
    explicit WireGate(int fd, std::size_t budget)
    {
        g_wire_bytes.store(0);
        g_send_calls.store(0);
        g_wire_budget.store(budget);
        g_selected_fd.store(fd, std::memory_order_release);
    }

    void Open(std::size_t budget = 1 << 22) { g_wire_budget.store(budget, std::memory_order_release); }

    ~WireGate() { g_selected_fd.store(-1, std::memory_order_release); }
};
