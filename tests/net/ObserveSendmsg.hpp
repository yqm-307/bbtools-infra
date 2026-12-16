#pragma once

#include <atomic>
#include <cerrno>
#include <sys/socket.h>

namespace bbt_net_test {

/**
 * Wrappers supply the real syscall. Keep its arguments, result, and errno intact;
 * only the selected connection contributes to the caller's test evidence.
 */
template <class Observe>
ssize_t ObserveSendmsg(
    ssize_t (*send)(int, const msghdr*, int),
    int fd,
    const msghdr* message,
    int flags,
    const std::atomic<int>& selected_fd,
    Observe observe) noexcept
{
    const auto sent = send(fd, message, flags);
    const int error = errno;
    if (fd == selected_fd.load())
        observe(sent, sent < 0 && (error == EAGAIN || error == EWOULDBLOCK));
    errno = error;
    return sent;
}

// clang-format off
}
// clang-format on
