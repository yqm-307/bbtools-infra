#pragma once

#include <memory>
#include <system_error>
#include <unistd.h>
#include <boost/asio/posix/stream_descriptor.hpp>

namespace bbt::infra::net {

namespace asio = boost::asio;
using TcpWait = asio::posix::stream_descriptor;

/**
 * 可移动 fd RAII：post 失败/关闭竞争时兜底关闭，交接时 Release。
 */
class FdHandle {
public:
    FdHandle() = default;

    explicit FdHandle(int fd);

    ~FdHandle();

    FdHandle(const FdHandle&) = delete;
    FdHandle& operator=(const FdHandle&) = delete;

    FdHandle(FdHandle&& other) noexcept;

    FdHandle& operator=(FdHandle&& other) noexcept;

    int Get() const noexcept { return m_fd; }

    int Release() noexcept;

    /**
     * 失败收口时显式关闭，不等持有者析构。
     */
    void Close() noexcept;

private:
    int m_fd{-1};
};

std::error_code FromBoost(const boost::system::error_code& error);

// clang-format off
}
// clang-format on
