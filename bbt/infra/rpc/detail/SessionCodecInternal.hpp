#pragma once

#include <algorithm>
#include <cstddef>
#include <string>

#include <bbt/infra/rpc/SessionCodec.hpp>

namespace bbt::infra::rpc {

std::size_t FrameByteLimit(FrameKind kind, std::size_t max_frame_bytes);

} // namespace bbt::infra::rpc

namespace bbt::infra::rpc::detail {

/**
 * 单帧限额约束声明长度，未决限额另留合包空间；握手期只需要少量额外空间。
 */
inline std::size_t FramePendingLimit(std::size_t max_frame_bytes, bool hello_phase) noexcept
{
    const auto limit = std::min(max_frame_bytes, hello_phase ? kRpcV2HelloMaxFrameBytes : kRpcV2MaxFrameBytes);
    const std::size_t floor = hello_phase ? 4 * 1024 : 64 * 1024;
    return std::max(4 + 2 * limit, floor);
}

// 直接编码到写队列使用的拥有型缓冲（含 u32be 前缀）。
result<std::string> EncodeFramedSessionBytes(const SessionFrame& frame, std::size_t max_frame_bytes);

// clang-format off
}
// clang-format on
