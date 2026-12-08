#pragma once

#include "SocketIdentity.hpp"

/**
 * Observe client-side TCP sockets for one fixture's ephemeral IPv4 loopback port.
 */
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/socket.h>

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

namespace bbt_net_test {

inline std::vector<int> EstablishedLoopbackClientFds(std::uint16_t port)
{
    std::vector<int> fds;
    for (const auto& item : std::filesystem::directory_iterator("/proc/self/fd")) {
        const int fd = std::stoi(item.path().filename().string());
        sockaddr_in peer{};
        socklen_t size = sizeof(peer);
        if (::getpeername(fd, reinterpret_cast<sockaddr*>(&peer), &size) != 0 || peer.sin_family != AF_INET
            || peer.sin_addr.s_addr != htonl(INADDR_LOOPBACK) || ntohs(peer.sin_port) != port) {
            continue;
        }
        tcp_info info{};
        size = sizeof(info);
        if (::getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &size) == 0 && info.tcpi_state == TCP_ESTABLISHED) {
            fds.push_back(fd);
        }
    }
    return fds;
}

inline bool CaptureEstablishedLoopbackClientSocket(std::uint16_t port, SocketIdentity& socket)
{
    const auto fds = EstablishedLoopbackClientFds(port);
    if (fds.size() != 1)
        return false;
    socket = SocketIdentity(fds.front());
    return socket.IsOpen();
}

// clang-format off
}
// clang-format on
