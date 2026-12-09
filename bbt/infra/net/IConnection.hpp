#pragma once
#include <bbt/infra/net/ConnectionCloseOptions.hpp>

/**
 * @file IConnection.hpp
 * @brief 协议无关的连接视图，没有独立运行时身份。销毁视图不关闭连接。
 * CoRead、CoWrite 和带等待的 Close 仅限受管协程；即使已有结果也先执行域门禁。
 * TryRead、AsyncWrite、默认 Close 和状态查询不挂起。已发前缀、接收尾字节和物理回收
 * 均来自底层连接；接口不做分帧、重发或请求匹配。
 */
#include <cstdint>
#include <memory>
#include <string>
#include <system_error>
#include <tuple>
#include <utility>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/infra/net/Buffer.hpp>

#include <bbt/infra/net/Types.hpp>

namespace bbt::infra::net {

/**
 * @brief 连接状态投影：诊断与资源观察值。
 *
 * 每个字段来自既有真源，读、写两个方向分别采样，不承诺原子的总快照。需要一致结论的调用方应等待
 * ObserveClosed 选项或 IsReleased 进入终态；不能靠一次 Status 证明下一次操作必然成功。
 */
struct ConnectionStatus {

    /* 句柄是否持有效共享状态 */
    bool valid{false};

    /* 库内已发布、尚未交付字节采样 */
    std::size_t readable_bytes{0};

    /* 读方向已见 EOF（可与尾部字节共存） */
    bool read_eof{true};

    /* 持久读错误（可与尾部字节共存） */
    std::error_code read_error;

    /* 写接纳状态真源采样 */
    AcceptanceState write{AcceptanceState::Closed};

    /* 逻辑关闭终态（acceptance Closed 或等价） */
    bool closed{true};

    /* 第一次请求原因固定（含默认空原因） */
    std::error_code close_reason;

    /* fd 已关且 owner 本连接责任清理 */
    bool released{true};
};

/**
 * @brief 协议无关的单连接接口。
 *
 * 只表达读、写、关闭与状态观察；实现方（如 TcpConnectionHandle）是值语义视图，销毁视图不关闭连接。
 */
class IConnection {
public:
    virtual ~IConnection() = default;

    /**
     * ---- 读：拥有式复制消费 ----
     * @brief 等待并复制全部已发布的可读字节到调用方 Buffer，然后消费连接数据。
     *
     * 仅业务协程可调用，可挂起。先执行门禁，再访问数据或快路径。有数据时，原子取走线性化点上
     * 所有已发布的可读字节，复制到 out 后消费连接数据。Busy 或 WouldBlock 由内部等待处理。先交付尾部数据，
     * 耗尽后才返回 Eof 或 Error。options 只约束等待；超时、取消或内存不足都不消费数据，
     * 也不会自动 Close(Immediate)。
     */
    virtual std::error_code CoRead(Buffer& out, const bbt::coroutine::WaitOptions& options = {}) = 0;

    /**
     * @brief 等待读取并以 tuple 返回缓冲区和结果。
     *
     * 失败时不写入 out，也不消费连接数据。
     *
     * @param options 本次等待的选项；deadline 只约束本次等待。
     * @return 包含读取缓冲区和错误码的 tuple；失败时缓冲区为空。
     */
    std::tuple<Buffer, std::error_code> CoRead(const bbt::coroutine::WaitOptions& options = {});

    /**
     * @brief 任意合法调用域；不等待、不校验协程上下文。
     */
    virtual std::error_code TryRead(Buffer& out) = 0;

    /**
     * @brief 非等待读取并以 tuple 返回缓冲区和结果。
     *
     * @return 包含读取缓冲区和错误码的 tuple；失败时缓冲区为空。
     */
    std::tuple<Buffer, std::error_code> TryRead();

    /**
     * ---- 写：非挂起提交 ----
     * @brief 全量接纳或零接纳，不等待容量或发送完成。
     *
     * 任意合法调用域可用，不挂起。空错误只表示库已接纳，后续由 owner 发送；
     * 队列满、连接关闭等接纳错误直接返回，不返回可等待票据、不自动重试。
     * 需要等待容量与本地发送完成时使用 CoWrite。后续发送错误由 raw OnWrite/LastWriteError 观察。
     * 按值取得字符串，move 后即使被拒绝，也不保证调用方原字符串内容保留。
     * TLS 每次只接纳一条记录。加密前容量不足时零接纳且可重试；加密后提交失败或 owner 发送失败时永久关闭。
     */
    virtual std::error_code AsyncWrite(std::string data) = 0;

    /**
     * ---- 写：协程组合等待 ----
     * @brief 同一绝对 deadline 依次等待容量、接纳与本地完成，不等待业务回包。
     *
     * 仅业务协程可调用，可挂起。返回 (n, err)：n 是本次交给内核的前缀字节数，
     * 返回即终值，不表示对端已收到。超时或取消在写锁内撤销本次未发后缀，
     * 前后其他写不受影响；撤销不关闭连接，也不记录为传输错误。
     * 写锁内已经发布终态时返回该终态。零长写返回 (0, {})。
     *
     * TLS 例外：加密前等待底层接纳容量，超时或取消仍可复用连接。每次只暂存一条密文记录，n 仅累计
     * 完整发送记录对应的明文。TLS 状态推进后，超时、取消、传输错误或记录未发完均永久停用该连接，
     * 即使尚未发送任何密文也如此。返回原错误，owner 封口并丢弃未发后缀，同一 TLS 流不可重试。
     * ObserveClosed 只观察逻辑关闭，IsReleased 观察原 TCP owner 的物理回收。
     * 普通 TCP 行为不变。
     *
     * @param data 本次待发数据，接纳时取得其所有权。
     * @param options 容量与完成等待共用的绝对期限和取消条件。
     * @return 已交给内核的字节数与最终错误；部分发送后的协议收口由调用方决定。
     */
    virtual std::tuple<std::size_t, std::error_code> CoWrite(
        std::string data,
        const bbt::coroutine::WaitOptions& options = {}) = 0;

    /**
     * @brief 默认立即封口，首次原生 reason 被固定，未发后缀由 owner 结算。
     * WaitClosed 选项先发起关闭再等待逻辑终态；ObserveClosed 选项只观察，不接受 reason。
     * 两种逻辑等待都复用传入的绝对期限和协程取消；成功不表示 fd 已回收。
     * 通用 Immediate 的 wait_release 等待物理回收，须有有限期限。不支持 Graceful 或协议 reason。
     * 任一等待模式都先校验执行域；非法参数不触发封口。默认 Close 不挂起。
     */
    virtual std::error_code Close(const ConnectionCloseOptions& options = {}, std::error_code reason = {}) = 0;

    /**
     * ---- 状态投影 ----
     * @brief 返回连接状态独立副本，无网络探活副作用。
     *
     * 任意合法调用域可用，不挂起。返回值为独立副本，无需持锁使用。每个字段来自既有真源，读、写
     * 方向分别采样，不承诺原子的总快照。
     */
    virtual ConnectionStatus Status() const = 0;

    /**
     * 非虚便捷投影，不维护第二套标志；这些投影也不提供跨查询原子性。
     * @brief 是否持有效共享状态；等价于 Status().valid。
     */
    bool Valid() const { return Status().valid; }

    /**
     * @brief 逻辑关闭终态；等价于 Status().closed。
     */
    bool IsClosed() const { return Status().closed; }

    /**
     * @brief 物理资源是否已回收；等价于 Status().released。
     */
    bool IsReleased() const { return Status().released; }
};

using ConnectionResult = std::tuple<std::error_code, std::shared_ptr<IConnection>>;

// clang-format off
}
// clang-format on
