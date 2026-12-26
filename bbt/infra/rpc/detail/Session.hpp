#pragma once

/**
 * RPC 会话和接纳的私有入口。
 */
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <bbt/coroutine/sync/WaitTypes.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/rpc/Admission.hpp>
#include <bbt/infra/rpc/Stats.hpp>
#include <bbt/infra/rpc/detail/SessionTestAccess.hpp>
#include <bbt/infra/rpc/SessionCodec.hpp>
#include <bbt/infra/rpc/Options.hpp>

namespace bbt::infra::net {
class IAcceptor;
class IConnection;
// clang-format off
}
// clang-format on

namespace bbt::infra::rpc {

class CoRpcClient;
class CoRpcServer;
class SessionOwnerState;
class ServerState;

namespace detail {

/**
 * @brief admission 不透明实现的构造/收口入口。
 *
 * 只有这里能构造 `ReplyCompletion` / `AdmissionLease` / `AdmissionQueue`，
 * 所以公共头不必暴露 impl 指针，业务也拿不到有效对象。
 */
class AdmissionAccess {
public:
    static std::shared_ptr<AdmissionQueue> MakeQueue(std::shared_ptr<AdmissionQueueImpl> impl);
    static std::shared_ptr<ReplyCompletion> MakeReply(std::shared_ptr<ReplyCompletionImpl> impl);
    static std::shared_ptr<AdmissionLease> MakeLease(std::shared_ptr<AdmissionLeaseImpl> impl);

    /**
     * @brief 把 reply 标记为 terminal 并交出 impl；非首次/无效返回 nullptr。
     *
     * 给 reader 上的拒绝路径用：reader 不能挂起等写终态，只能把错误帧入队，
     * 写责任仍由 writer/Kill 在真实终态结算。
     */
    static std::shared_ptr<ReplyCompletionImpl> ClaimTerminal(ReplyCompletion& reply) noexcept;

    /**
     * @brief 把队列挂到 server 台账（只由 ServerStart 调一次）。
     */
    static void AttachQueue(const std::shared_ptr<AdmissionQueue>& queue, const std::shared_ptr<ServerState>& server);
};

/**
 * Counts system-lane wire bytes before the link has a session ledger.
 */
struct HandshakeTraffic {
    std::atomic<std::uint64_t>* owner{nullptr};
    std::atomic<std::uint64_t>* server{nullptr};

    HandshakeTraffic() noexcept = default;

    HandshakeTraffic(
        std::atomic<std::uint64_t>& owner_counter,
        std::atomic<std::uint64_t>* server_counter = nullptr) noexcept :
        owner(&owner_counter),
        server(server_counter)
    {
    }

    void Add(std::size_t bytes) const noexcept
    {
        if (owner) {
            owner->fetch_add(bytes, std::memory_order_relaxed);
        }
        if (server) {
            server->fetch_add(bytes, std::memory_order_relaxed);
        }
    }
};

/**
 * 握手成功后，reader 按 decoder、tail、新读入字节的顺序消费。
 */
struct HandshakeReadAhead {
    explicit HandshakeReadAhead(std::size_t max_frame_bytes) :
        decoder(max_frame_bytes)
    {
    }

    SessionFrameDecoder decoder;
    std::vector<std::uint8_t> tail;
};

/**
 * @brief 在借用的连接上跑一次 RPC 握手。
 *
 * 调用方须在受管协程内保持连接存活，并负责关闭。返回选定的 epoch，
 * `read_ahead` 保留握手后同批余帧。
 */
result<std::uint64_t> InboundHandshakeOnConnection(
    net::IConnection& connection,
    const ClientOptions& options,
    std::uint64_t proposal,
    std::uint64_t nonce,
    std::string& out_peer_identity,
    HandshakeReadAhead& read_ahead,
    bbt::co::Deadline deadline,
    HandshakeTraffic traffic = {});

result<std::uint64_t> OutboundHandshakeOnConnection(
    net::IConnection& connection,
    const ClientOptions& options,
    std::uint64_t proposal,
    std::uint64_t nonce,
    std::string& out_peer_identity,
    HandshakeReadAhead& read_ahead,
    bbt::co::Deadline deadline,
    HandshakeTraffic traffic = {});

/**
 * @brief owner 逻辑封口：幂等、不可重开，发布首个关闭原因。
 *
 * 立即拒绝新 Call/Send，发起在途 link 关闭并结算全部未终结调用
 * （「失败在途」恰好一次，Draining 下同样执行，与 Graceful 不共用位）；
 * 已提交但无可信终态的调用结算为 OutcomeUnknown。不等待在途调用：
 * 等待顺序与业务任务停止由用户控制。关闭原因不在内部出口附加，统一由
 * Call/Send 的调用方可见返回点读取 owner 原因后附加到 Error.details。
 */
void SessionOwnerSeal(const std::shared_ptr<SessionOwnerState>& owner, Error reason) noexcept;
bool SessionOwnerClosed(const SessionOwnerState& owner) noexcept;
bool SessionOwnerSealed(const SessionOwnerState& owner) noexcept;
std::optional<Error> SessionOwnerCloseReason(const SessionOwnerState& owner);

/**
 * @brief 拒绝新 Call/Send，限时等待逻辑责任结算。立即封口走 SessionOwnerSeal。
 */
result<void> SessionOwnerShutdown(
    const std::shared_ptr<SessionOwnerState>& owner,
    bbt::co::Deadline deadline,
    const std::optional<Error>& reason);

/**
 * Call/Send 的接纳责任：与 Closed/Draining 同门（owner->mu）拒绝或计数；
 * 每个成功接纳必须恰好一次 EndOperation 归还。EndOperation 唤醒 Close
 * 等待者。
 */
bool SessionOwnerBeginOperation(const std::shared_ptr<SessionOwnerState>& owner, Error& closed_error);
void SessionOwnerEndOperation(const std::shared_ptr<SessionOwnerState>& owner) noexcept;

/**
 * @brief Server 生命周期入口（实现唯一在 detail/Session.cc）。
 *
 * Seal 立即封口。Shutdown 停接纳后限时等待 admission、回复和写责任结算，
 * 不观察网络物理回收。
 */
void ServerSeal(const std::shared_ptr<ServerState>& state, Error reason) noexcept;
bool ServerClosed(const ServerState& state) noexcept;
std::optional<Error> ServerCloseReason(const ServerState& state);
void ServerStopAccepting(const std::shared_ptr<ServerState>& state) noexcept;
result<void> ServerStart(const std::shared_ptr<ServerState>& state);
result<void> ServerShutdown(
    const std::shared_ptr<ServerState>& state,
    bbt::co::Deadline deadline,
    const std::optional<Error>& reason);

/**
 * @brief Server 入站状态装配（实现唯一在 detail/Session.cc）。
 *
 * 校验 options、接纳角色域身份，构造 ServerState 并把
 * 完成握手的入站 link 挂回同一 session_owner（inbound_server）。CoRpcServer
 * 的公共 Create 负责从 CoRpcClient 取 owner 并为服务端分配对象身份。
 */
result<std::shared_ptr<ServerState>> ServerCreate(
    std::shared_ptr<net::IAcceptor> acceptor,
    const std::shared_ptr<SessionOwnerState>& owner,
    AdmissionHandler admission_handler,
    ServerOptions options);

/**
 * @brief 出站调用的会话层入口（实现在 detail/RpcSessionOwner.cc）。
 *
 * CoRpcClient::Call/Send 的薄包装经它们落到 CallImpl/SendImpl；关闭原因的
 * 附加（AttachOwnerCloseReason）已在内部完成。
 */
result<Response> SessionOwnerCall(
    const std::shared_ptr<SessionOwnerState>& owner,
    std::string_view target,
    Request request,
    const CallOptions& options);
result<void> SessionOwnerSend(
    const std::shared_ptr<SessionOwnerState>& owner,
    std::string_view target,
    Request message,
    const SendOptions& options);

/**
 * @brief owner 汇总观测快照（实现在 detail/RpcSessionOwner.cc）。
 */
ClientStats SessionOwnerStats(const std::shared_ptr<SessionOwnerState>& owner) noexcept;

// clang-format off
}
// clang-format on
// clang-format off
}
// clang-format on
