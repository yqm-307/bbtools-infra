/**
 * 在未安装的字节通道上交换 Hello / HelloAck。
 */
#include <bbt/infra/rpc/detail/SessionState.hpp>
#include <bbt/infra/rpc/detail/Session.hpp>
#include <bbt/infra/rpc/detail/SessionCodecInternal.hpp>

#include <iterator>
#include <algorithm>
#include <string>
#include <utility>
#include <vector>

namespace bbt::infra::rpc {

namespace {

constexpr std::size_t kHandshakeFeedChunk = 32 * 1024;

/**
 * Handshake helpers（trusted-network plaintext，ADR §3.2/§3.4）
 * 受限握手阶段 I/O：直接在 conn 上 Write/Read（未建 lane worker）。
 * Hello/HelloAck 帧上限 min(max_frame,64KiB) 由 codec 在 hello_phase
 * 前缀阶段强制。先耗 decoder 缓存再 Read；同批 Read 只消费到「下一个
 * 完整握手帧」为止，排在其后的字节经 HandshakeStash 移交调用方——调用
 * 方在验证握手边界的时刻切数据态后按数据限额补喂（合法最终
 * HelloAck+大首数据帧合包不被握手 pending 界误拒；未验证前这些字节
 * 尚未进 decoder，大声明仍按握手限额拒绝）。
 *
 * HandshakeStash：同批 Read 解出握手帧后、decoder 里尚未耗尽的余字节
 * （排在握手帧之后的合包数据）。由调用方持有到握手边界验证完成，再按
 * 数据态补喂——验证前这些字节不属任何阶段限额，未验证不进入 decoder。
 */
struct HandshakeStash {

    /*
     * owning 余量（可为空）
     */
    std::vector<std::uint8_t> bytes;

    bool Empty() const noexcept { return bytes.empty(); }
};

/**
 * 读一帧握手帧。同批 Read 只消费到「下一个完整握手帧」为止——解码成功
 * 的瞬间把 decoder 里尚未耗尽的同批余字节 TakePending 进 stash 返回，
 * 由调用方在握手边界验证完成后按数据态补喂（合法最终 HelloAck+
 * 大首数据帧合包不被握手 pending 界误拒；未验证前这些字节未进
 * decoder，大声明仍按握手限额拒绝）。stash 无跨批语义，每帧调用清零。
 */
result<SessionFrame> ReadHandshakeFrame(
    net::IConnection& channel,
    SessionFrameDecoder& decoder,
    std::size_t pending_limit,
    bbt::co::Deadline deadline,
    HandshakeStash& stash,
    detail::HandshakeTraffic traffic)
{
    const auto feed_size = [&](std::size_t available) {
        return std::min({available, kHandshakeFeedChunk, pending_limit - decoder.PendingBytes()});
    };
    const auto next = [&] {
        const auto pending = decoder.PendingBytes();
        auto frame = decoder.Next();
        if (frame && frame.value() && frame.value()->traffic == TrafficClass::System) {
            traffic.Add(pending - decoder.PendingBytes());
        }
        return frame;
    };

    /**
     * 帧接受门禁：kind 校验 + 已喂未解余字节移交 stash。stash 内字节序 =
     * 字节流序（decoder 余量在前，其后是调用方补喂的未喂输入）。
     */
    const auto accept = [&](SessionFrame&& frame) -> result<SessionFrame> {
        if (frame.kind != FrameKind::Hello && frame.kind != FrameKind::HelloAck
            && frame.kind != FrameKind::SessionError) {
            return result<SessionFrame>::err(Err(ErrorCode::ProtocolError, "non-handshake frame during handshake"));
        }
        if (decoder.PendingBytes() != 0) {

            /**
             * decoder 余量在字节流序中先于 stash 中尚未喂入的尾部——前置
             * 而非覆盖，否则 stash 分支（本调用已从 stash 喂过一块）丢字节。
             */
            auto pending = decoder.TakePending();
            if (!stash.bytes.empty()) {
                pending.insert(
                    pending.end(),
                    std::make_move_iterator(stash.bytes.begin()),
                    std::make_move_iterator(stash.bytes.end()));
            }
            stash.bytes = std::move(pending);
        }
        return result<SessionFrame>::ok(std::move(frame));
    };
    for (;;) {
        if (const auto gate = CheckCall(deadline)) {
            return result<SessionFrame>::err(detail::TcpCallError(gate, "handshake timed out", false));
        }

        /**
         * 先耗缓存：上次已移交的字节先解。一帧到手即返回。
         */
        {
            auto cached = next();
            if (!cached) {
                return result<SessionFrame>::err(cached.error());
            }
            if (cached.value().has_value()) {
                return accept(std::move(cached.value().value()));
            }
        }

        /**
         * 再耗 stash：同批未验证余字节仍按握手限额增量补喂（与下方 Read
         * 批同规则）；解出首个帧即停，未喂余量留在 stash 交调用方裁决。
         */
        while (!stash.Empty()) {
            const std::size_t take = feed_size(stash.bytes.size());
            const auto fed = decoder.Feed(stash.bytes.data(), take);
            if (!fed) {
                return result<SessionFrame>::err(Err(ErrorCode::ProtocolError, "handshake stash decode rejected"));
            }
            stash.bytes.erase(stash.bytes.begin(), stash.bytes.begin() + take);
            auto nxt = next();
            if (!nxt) {
                return result<SessionFrame>::err(nxt.error());
            }
            if (nxt.value().has_value()) {
                return accept(std::move(nxt.value().value()));
            }
        }
        auto [read_data, read_error] = channel.CoRead({deadline});
        if (!read_error) {

            /*
             * 同一 Read 批不整批先按 hello_phase Feed——分段内按
             * kHandshakeFeedChunk 块补喂，每块后尝试解帧；解出首个握手帧即
             * 停喂，本批未喂字节排在 decoder 余量之后移交 stash（由调用方
             * 在边界验证后按数据态补喂）。decoder 缓冲在两次 Next 之间只
             * 容纳不完整的单帧，按剩余容量补喂，避免小帧配置误拒合包。
             */
            const auto& segments = read_data.Segments();
            for (std::size_t si = 0; si < segments.size(); ++si) {
                const auto* base = reinterpret_cast<const std::uint8_t*>(segments[si].data);
                std::size_t offset = 0;
                while (offset < segments[si].size) {
                    const std::size_t take = feed_size(segments[si].size - offset);
                    const auto fed = decoder.Feed(base + offset, take);
                    if (!fed) {
                        return result<SessionFrame>::err(
                            Err(ErrorCode::ProtocolError, "handshake frame decode rejected"));
                    }
                    offset += take;
                    auto nxt = next();
                    if (!nxt) {
                        return result<SessionFrame>::err(nxt.error());
                    }
                    if (nxt.value().has_value()) {
                        auto accepted = accept(std::move(nxt.value().value()));
                        if (!accepted) {
                            return accepted;
                        }

                        /**
                         * 未喂输入排在 decoder 余量之后（字节流序）。
                         */
                        stash.bytes.insert(stash.bytes.end(), base + offset, base + segments[si].size);
                        for (std::size_t sj = si + 1; sj < segments.size(); ++sj) {
                            const auto* tail = reinterpret_cast<const std::uint8_t*>(segments[sj].data);
                            stash.bytes.insert(stash.bytes.end(), tail, tail + segments[sj].size);
                        }
                        return accepted;
                    }
                }
            }
            continue;
        }
        if (read_error == bbt::infra::net::make_error_code(bbt::infra::net::NetErrc::Eof)) {
            return result<SessionFrame>::err(Err(ErrorCode::Unavailable, "peer closed during handshake"));
        }
        return result<SessionFrame>::err(detail::TcpCallError(read_error, "handshake read failed", false));
    }
}

/**
 * 验证最终 ack 后才按数据限额补喂。超出 decoder 容量的尾部仍归
 * read-ahead 持有，reader 在下一次 CoRead 前按流序耗尽它。
 */
result<void> CommitStashAfterFinalAck(
    detail::HandshakeReadAhead& read_ahead,
    HandshakeStash& stash,
    std::size_t max_frame_bytes)
{
    auto& decoder = read_ahead.decoder;
    decoder.SetHelloPhase(false);
    if (stash.Empty()) {
        return result<void>::ok();
    }
    const auto take = std::min(stash.bytes.size(), detail::FramePendingLimit(max_frame_bytes, false));
    const auto fed = decoder.Feed(stash.bytes.data(), take);
    if (!fed) {
        return result<void>::err(Err(ErrorCode::ProtocolError, "handshake stash decode rejected"));
    }
    if (take < stash.bytes.size()) {
        stash.bytes.erase(stash.bytes.begin(), stash.bytes.begin() + take);
        read_ahead.tail = std::move(stash.bytes);
    }
    return result<void>::ok();
}

result<void> WriteHandshakeFrame(
    net::IConnection& channel,
    const SessionFrame& frame,
    bbt::co::Deadline deadline,
    std::size_t max_frame,
    detail::HandshakeTraffic traffic)
{
    auto bytes = EncodeFramedSessionFrame(frame, max_frame);
    if (!bytes) {
        return result<void>::err(bytes.error());
    }
    std::string out(reinterpret_cast<const char*>(bytes.value().data()), bytes.value().size());
    auto wrote = detail::WriteFrameBytes(channel, std::move(out), deadline, "handshake write failed");
    if (wrote) {
        traffic.Add(bytes.value().size());
    }
    return wrote;
}

SessionFrame MakeHello(const ClientOptions& options, std::uint64_t epoch, std::uint64_t nonce)
{
    SessionFrame frame;
    frame.kind = FrameKind::Hello;
    frame.traffic = TrafficClass::System;
    frame.peer_identity = options.LocalIdentity();
    frame.session_epoch = epoch;
    frame.connection_nonce = nonce;
    return frame;
}

SessionFrame MakeHelloAck(const ClientOptions& options, std::uint64_t epoch, std::uint64_t peer_nonce)
{
    SessionFrame frame;
    frame.kind = FrameKind::HelloAck;
    frame.traffic = TrafficClass::System;
    frame.peer_identity = options.LocalIdentity();
    frame.session_epoch = epoch;
    frame.connection_nonce = peer_nonce;
    return frame;
}

// clang-format off
}
// clang-format on

/**
 * 出站方向（拨号侧）：写 Hello → 读 Hello → epoch owner 决定 epoch →
 * 写 HelloAck → 读 HelloAck echo。identity 较小一侧是 epoch owner。
 * 成功时 read_ahead 移交未耗尽的合包余帧，供 session reader 继续消费。
 */
result<std::uint64_t> detail::OutboundHandshakeOnConnection(
    net::IConnection& channel,
    const ClientOptions& options,
    std::uint64_t proposal,
    std::uint64_t nonce,
    std::string& out_peer_identity,
    HandshakeReadAhead& read_ahead,
    bbt::co::Deadline deadline,
    HandshakeTraffic traffic)
{
    using R = result<std::uint64_t>;
    HandshakeStash stash;
    auto hello = MakeHello(options, proposal, nonce);
    if (auto wrote = WriteHandshakeFrame(channel, hello, deadline, options.MaxFrameBytes(), traffic); !wrote) {
        return R::err(wrote.error());
    }
    auto& decoder = read_ahead.decoder;
    const auto pending_limit = FramePendingLimit(options.MaxFrameBytes(), true);
    auto peer_hello = ReadHandshakeFrame(channel, decoder, pending_limit, deadline, stash, traffic);
    if (!peer_hello) {
        return R::err(peer_hello.error());
    }
    if (peer_hello.value().kind != FrameKind::Hello) {
        return R::err(Err(ErrorCode::ProtocolError, "expected Hello from peer"));
    }
    const auto& remote = peer_hello.value();
    if (remote.peer_identity == options.LocalIdentity()) {
        return R::err(Err(ErrorCode::ProtocolError, "self-connection rejected"));
    }
    out_peer_identity = remote.peer_identity;
    const bool i_own_epoch = options.LocalIdentity() < remote.peer_identity;
    std::uint64_t epoch = 0;
    if (i_own_epoch) {

        /**
         * epoch owner：本端 proposal 即 selected。
         */
        epoch = proposal;
        auto ack = MakeHelloAck(options, epoch, remote.connection_nonce);
        if (auto wrote = WriteHandshakeFrame(channel, ack, deadline, options.MaxFrameBytes(), traffic); !wrote) {
            return R::err(wrote.error());
        }
    }

    /**
     * 第一帧取出时若有同批余字节（合包 HelloAck 前缀/数据帧等），留在
     * stash——ReadHandshakeFrame 内按握手限额增量补喂，不整批硬喂。
     */
    auto peer_ack = ReadHandshakeFrame(channel, decoder, pending_limit, deadline, stash, traffic);
    if (!peer_ack) {
        return R::err(peer_ack.error());
    }
    if (peer_ack.value().kind != FrameKind::HelloAck) {
        return R::err(Err(ErrorCode::ProtocolError, "expected HelloAck from peer"));
    }
    const auto& ack = peer_ack.value();
    if (ack.peer_identity != remote.peer_identity) {
        return R::err(Err(ErrorCode::ProtocolError, "HelloAck identity mismatch"));
    }
    if (ack.connection_nonce != nonce || (i_own_epoch && ack.session_epoch != epoch)) {
        return R::err(Err(ErrorCode::ProtocolError, "HelloAck echo mismatch"));
    }
    if (!i_own_epoch) {
        epoch = ack.session_epoch;
        auto echo = MakeHelloAck(options, epoch, remote.connection_nonce);
        if (auto wrote = WriteHandshakeFrame(channel, echo, deadline, options.MaxFrameBytes(), traffic); !wrote) {
            return R::err(wrote.error());
        }
    }
    if (auto committed = CommitStashAfterFinalAck(read_ahead, stash, options.MaxFrameBytes()); !committed) {
        return R::err(committed.error());
    }
    return R::ok(epoch);
}

/**
 * 入站方向（接纳侧）：读 Hello → 写 Hello → 同样规则。
 */
result<std::uint64_t> detail::InboundHandshakeOnConnection(
    net::IConnection& channel,
    const ClientOptions& options,
    std::uint64_t proposal,
    std::uint64_t nonce,
    std::string& out_peer_identity,
    HandshakeReadAhead& read_ahead,
    bbt::co::Deadline deadline,
    HandshakeTraffic traffic)
{
    using R = result<std::uint64_t>;
    HandshakeStash stash;
    auto& decoder = read_ahead.decoder;
    const auto pending_limit = FramePendingLimit(options.MaxFrameBytes(), true);
    auto peer_hello = ReadHandshakeFrame(channel, decoder, pending_limit, deadline, stash, traffic);
    if (!peer_hello) {
        return R::err(peer_hello.error());
    }
    if (peer_hello.value().kind != FrameKind::Hello) {
        return R::err(Err(ErrorCode::ProtocolError, "expected Hello from inbound peer"));
    }
    const auto& remote = peer_hello.value();
    if (remote.peer_identity == options.LocalIdentity()) {
        return R::err(Err(ErrorCode::ProtocolError, "self-connection rejected"));
    }
    out_peer_identity = remote.peer_identity;
    auto hello = MakeHello(options, proposal, nonce);
    if (auto wrote = WriteHandshakeFrame(channel, hello, deadline, options.MaxFrameBytes(), traffic); !wrote) {
        return R::err(wrote.error());
    }
    const bool i_own_epoch = options.LocalIdentity() < remote.peer_identity;
    std::uint64_t epoch = 0;
    if (i_own_epoch) {
        epoch = proposal;
        auto ack = MakeHelloAck(options, epoch, remote.connection_nonce);
        if (auto wrote = WriteHandshakeFrame(channel, ack, deadline, options.MaxFrameBytes(), traffic); !wrote) {
            return R::err(wrote.error());
        }
    }
    auto peer_ack = ReadHandshakeFrame(channel, decoder, pending_limit, deadline, stash, traffic);
    if (!peer_ack) {
        return R::err(peer_ack.error());
    }
    const auto& ack = peer_ack.value();
    if (ack.kind != FrameKind::HelloAck || ack.connection_nonce != nonce || ack.peer_identity != remote.peer_identity
        || (i_own_epoch && ack.session_epoch != epoch)) {
        return R::err(Err(ErrorCode::ProtocolError, "HelloAck echo mismatch"));
    }
    if (!i_own_epoch) {
        epoch = ack.session_epoch;
        auto echo = MakeHelloAck(options, epoch, remote.connection_nonce);
        if (auto wrote = WriteHandshakeFrame(channel, echo, deadline, options.MaxFrameBytes(), traffic); !wrote) {
            return R::err(wrote.error());
        }
    }
    if (auto committed = CommitStashAfterFinalAck(read_ahead, stash, options.MaxFrameBytes()); !committed) {
        return R::err(committed.error());
    }
    return R::ok(epoch);
}

// clang-format off
}
// clang-format on
