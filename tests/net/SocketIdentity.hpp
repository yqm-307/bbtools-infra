#pragma once

#include <cerrno>
#include <sys/stat.h>

namespace bbt_net_test {

/**
 * Capture the live socket before the transition so descriptor reuse cannot hide closure.
 */
class SocketIdentity {
public:
    explicit SocketIdentity(int fd = -1) :
        m_fd(fd)
    {
        m_valid = fd >= 0 && ::fstat(fd, &m_stat) == 0 && S_ISSOCK(m_stat.st_mode);
    }

    bool IsOpen() const
    {
        struct stat current{};
        return m_valid && ::fstat(m_fd, &current) == 0 && SameSocket(current);
    }

    bool IsClosed() const
    {
        if (!m_valid)
            return false;
        struct stat current{};
        if (::fstat(m_fd, &current) == 0)
            return !SameSocket(current);
        return errno == EBADF;
    }

private:
    bool SameSocket(const struct stat& current) const
    {
        return current.st_dev == m_stat.st_dev && current.st_ino == m_stat.st_ino;
    }

    int m_fd;
    struct stat m_stat{};
    bool m_valid{false};
};

// clang-format off
}
// clang-format on
