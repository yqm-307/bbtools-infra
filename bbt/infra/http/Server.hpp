/**
 * @file Server.hpp
 * @brief 原生协程 HTTP 服务端及其请求、回复和流式响应接口。
 */
#pragma once

#include <bbt/infra/Export.hpp>

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <variant>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/net/interface/IAcceptor.hpp>

namespace bbt::infra::http {

/**
 * @brief 已解析的入站请求。
 *
 * target 为 owning origin-form，不是代理/隧道目标；headers 保持线上顺序；body
 * 已在校验上限内收全。
 */
struct IncomingRequest {
    std::string method;
    std::string target;
    Headers headers;
    std::string body;
};

/**
 * @brief 一次性回复的处理函数：返回完整 Response。
 */
using ServerHandler = std::function<result<Response>(IncomingCallContext, IncomingRequest)>;

/**
 * @brief 响应流首帧：确定缓冲或分块，并给出状态码与头。
 *
 * Mode::Buffered 时 body 为完整响应体（允许空体），first_chunk 不用；Mode::Chunked
 * 时 first_chunk 是头提交后立即写出的首块，可为空（只提交头）。后者只在 session
 * 真正拉取时才有意义，因此两种形态不能合成一个字段。
 */
struct StreamStart {

    /**
     * @brief 首帧发送模式：Buffered 为一次性完整响应体，Chunked 为分块流式发送。
     */
    enum class Mode { Buffered, Chunked } mode;
    int status_code;
    Headers headers;
    std::string body;
    std::string first_chunk;
};

/**
 * @brief 流式响应的拉取源（仅 server 侧；Client::Send 不消费）。
 *
 * ResponseBody 是拉取源而非回调写器：Start 在响应头提交前选择 buffered 或
 * chunked；chunked 开始后 Next 逐个交还自拥 chunk（nullopt=EOF）。HTTP session
 * 经 IConnection::CoWrite 写 wire chunk，调用方不持 socket/fd/序列化器。
 *
 * Start/Next 由 writer 在受管协程内消费；调用方不直接驱动流源。
 */
class ResponseBody {
public:
    virtual ~ResponseBody() = default;

    /**
     * @brief 拉取首帧。
     *
     * 必须在给定 WaitOptions 的 deadline 内产出；err 即未提交头、走普通错误响应。
     */
    bbt_co_async virtual result<StreamStart> Start(const bbt::co::WaitOptions&) = 0;

    /**
     * @brief Chunked 模式下逐块拉取；nullopt 为正常 EOF（写 0-chunk 收尾）。
     */
    bbt_co_async virtual result<std::optional<std::string>> Next(const bbt::co::WaitOptions&) = 0;

    /**
     * @brief 停止拉取；幂等，可在任意域调用，实现不得再交付后续结果。
     */
    virtual void Cancel() noexcept = 0;
};

/**
 * @brief 流式回复的限额。
 *
 * max_chunk_bytes 限制 Next 单块（0 拒绝）；max_stream_lifetime 是头提交后流总期限；
 * stream_write_timeout 是每次 wire 写的期限。
 */
struct StreamingOptions {
    std::size_t max_chunk_bytes{16 * 1024};
    std::chrono::milliseconds max_stream_lifetime{60000};
    std::chrono::milliseconds stream_write_timeout{5000};
};

/**
 * @brief 流式处理函数的回复：完整 Response 或待拉取的响应体。
 */
using ServerReply = std::variant<Response, std::shared_ptr<ResponseBody>>;

/**
 * @brief 可返回流式回复的处理函数。
 */
using StreamingServerHandler = std::function<result<ServerReply>(IncomingCallContext, IncomingRequest)>;

/**
 * @brief 服务端装配选项。
 *
 * limits 给出连接/在飞/头/体上限与入站超时；max_target_bytes 限制请求行 target；write_timeout
 * 是单次 wire 写的期限。
 */
struct ServerOptions {
    NetworkLimits limits{64, 64, 64 * 1024, 8 * 1024 * 1024, std::chrono::milliseconds{5000}};
    std::size_t max_target_bytes{8192};
    std::chrono::milliseconds write_timeout{5000};
};

/**
 * @brief 服务端观测快照。
 *
 * accepted/requests 是累计数；sessions 是尚有任务责任的会话；retiring 是其中已
 * 请求关闭的会话，不指示物理回收。inflight 覆盖授权到
 * 回复写终态或明确放弃，放弃时 handler 仍存活则额度保留到其退出；tasks 是
 * accept/reader/writer/请求执行等受管协程寿命，不含 传输层 driver。
 * max_connections/max_inflight 是装配限额快照。requests_*_total 是已接纳请求的
 * 终态分类累计：completed 回复完整写终态、failed 回复写出失败、rejected 解析
 * 完成但未接纳（封口或准入期满）、abandoned 已接纳未写终态即放弃。
 * streaming_active 是 chunked 头已提交、仍由 writer 持有的流数；
 * streaming_completed_total 是流完整收尾的累计。closed 表示立即关闭已发布；
 * accepting 表示已启动且未停止接纳新连接。
 */
struct ServerStats {
    std::size_t accepted{0};
    std::size_t requests{0};
    std::size_t sessions{0};
    std::size_t retiring{0};
    std::size_t inflight{0};
    std::size_t tasks{0};
    std::size_t max_connections{0};
    std::size_t max_inflight{0};
    std::size_t requests_completed_total{0};
    std::size_t requests_failed_total{0};
    std::size_t requests_rejected_total{0};
    std::size_t requests_abandoned_total{0};
    std::size_t streaming_active{0};
    std::size_t streaming_completed_total{0};
    bool closed{false};
    bool accepting{false};
};

class ServerTestAccess;

/**
 * @brief 原生协程 HTTP 服务端，独占 IAcceptor 的连接消费。
 *
 * 创建、使用和最终释放均在受管协程内；原生宿主只装配并推进接纳角色。
 * Server 不创建线程或启动传输层。
 * 同一接纳队列不得另设 raw reader 或其他接纳消费者。
 * 封口是单向的，逻辑关闭与物理回收见 Close。
 *
 * 每连接只有一个 reader/parser 和一个 writer/sequencer。请求 handler 可重叠
 * 执行，但 writer 按请求顺序写回复，也是唯一拉取流源的角色。请求记录、inflight
 * 与响应队列共用接纳预算，缓冲响应体的总上限为
 * `limits.max_inflight * limits.max_body_bytes`。
 */
class Server : public bbt::co::CoRuntimeOnly {
public:
    BBT_INFRA_API ~Server() noexcept;

    Server(const Server&) = delete;

    Server& operator=(const Server&) = delete;

    /**
     * @brief 装配一次性回复服务端；只存储应用配置好的接纳角色，不开始监听。
     *
     * @param acceptor 应用提供的独占接纳角色
     * @param handler 一次性回复的处理函数
     * @param options 会话/头/体上限与超时
     * @return 装配失败时为错误
     */
    BBT_INFRA_API static result<std::shared_ptr<Server>> Create(
        std::shared_ptr<net::IAcceptor> acceptor,
        ServerHandler handler,
        ServerOptions options = {});

    /**
     * @brief 装配方式同 Create；handler 可返回完整 Response 或 ResponseBody 拉取源。
     *
     * StreamingOptions 校验：max_chunk_bytes 为正且不超过 kNetworkLimitsMaxBodyBytes；
     * max_stream_lifetime/stream_write_timeout 为正且不超过 24h。
     *
     * @param acceptor 应用提供的独占接纳角色
     * @param handler 可返回流式回复的处理函数
     * @param options 会话/头/体上限与超时
     * @param streaming 流式回复的限额
     * @return 装配失败或流式限额非法时为错误
     */
    BBT_INFRA_API static result<std::shared_ptr<Server>> CreateStreaming(
        std::shared_ptr<net::IAcceptor> acceptor,
        StreamingServerHandler handler,
        ServerOptions options = {},
        StreamingOptions streaming = {});

    /**
     * @brief 启动接纳任务：调度器已初始化且 acceptor 提供绑定地址后调用。
     *
     * 一次性；登记失败封口并显式报错。接纳执行失败由 Accept 返回并按服务端生命周期处理。
     * @return 调度器、绑定地址或任务登记不可用时返回错误。
     */
    BBT_INFRA_API result<void> Start();

    /**
     * @brief 同门封新 handler；已授权 handler 及回复可继续。idle/半包会话被关闭。
     */
    BBT_INFRA_API void StopAccepting() noexcept;

    /**
     * @brief 在受管协程内立即封口并取消活动流，不等待 handler 退出或物理回收。
     *
     * @param reason 首次封口的原因；省略时用 Closed，重复调用不改首因
     * @return 成功或 InvalidContext（未封口）
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * @brief 在受管协程内停止接纳，等待已接纳任务退出及在途回复结算。
     *
     * 超时保留未结算责任；等待被 Close 打断时返回首因。Close 后可再次限时等待。
     *
     * @param deadline 有限绝对期限；Deadline::max() 返回 InvalidArgument
     * @param reason 首次封口的原因；省略时用 Closed
     * @return 成功表示逻辑排空，不表示物理回收；非法域和自等待返回 InvalidContext 且不封口
     */
    BBT_INFRA_API bbt_co_async result<void> Shutdown(
        bbt::co::Deadline deadline,
        std::optional<Error> reason = std::nullopt);

    /**
     * @brief 关闭原因；任意模式首次发布后固定。
     */
    BBT_INFRA_API std::optional<Error> CloseReason() const noexcept;

    /**
     * @brief 当前服务端观测快照（只读）。
     */
    BBT_INFRA_API ServerStats Stats() const noexcept;

private:
    friend class ServerTestAccess;
    class State;

    explicit Server(std::shared_ptr<State> state) noexcept;

private:
    std::shared_ptr<State> m_state;
};

// clang-format off
}
// clang-format on
