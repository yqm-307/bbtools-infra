#pragma once
#include <bbt/infra/net/detail/EngineSupport.hpp>

namespace bbt::infra::net {

/**
 * 专属异步等待资源；reset 同时取消等待、关闭 fd 并脱离 io_context。
 */
struct ConnectionSocket {
    explicit ConnectionSocket(TcpWait descriptor)
        : descriptor(std::move(descriptor))
    {
    }

    TcpWait descriptor;
};

// clang-format off
}
// clang-format on
