#pragma once

/**
 * owner 待发队列：贴近 gnet「首段 + 有界溢出段表」分段结构
 * （gnet v2.10.0 pkg/buffer 的 ring/list 语义参考，MIT，见
 * docs/dependencies/gnet-2.10.0.provenance.md；未复制其实现）。
 *
 * 与 0010 有界资源要求对应：总待发字节有界、段/元数据也有实际界，
 * 拒绝发生在任何修改之前（已有数据在拒绝后不变）。ring 容量是静态段
 * 容量，不是总量上限（与 gnet WriteBufferCap 语义一致，总量另设）。
 *
 * 非线程安全；单 owner 域使用。Append 拷贝数据取得所有权——异步调用的
 * 数据必须复制/转移，不得保存调用栈上的 view。
 * 不得把指向本队列内部存储（如 GatherViews 返回的视图或其子串）的
 * 别名数据再传入本队列：aliasing 输入未定义。
 */
#include <cstddef>
#include <cstring>
#include <deque>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace bbt::infra::net {

class OutboundQueue {
public:
    /**
     * 尾段合并上限：小写入合并进尾段，避免大量零长/一字节段绕开
     * 元数据限额；超过该上限的溢出数据自成一段（受段数界约束）。
     */
    static constexpr std::size_t kMaxMergedSegmentBytes = 4096;

    /**
     * 几何契约：ring_bytes / max_total_bytes / max_segments 任一为 0，或
     * ring_bytes > max_total_bytes 时，构造不失败但队列不可用——任何非空
     * 追加都被保守拒绝，且不为无效几何分配不受 total 约束的 ring。合法
     * 几何构造即分配 ring（受 total 约束的静态段容量）。
     */
    OutboundQueue(std::size_t ring_bytes, std::size_t max_total_bytes, std::size_t max_segments);

    /**
     * 单 owner：拷贝被禁止，转移走显式移动。移动后来源保持合法空队列
     * （同几何可继续追加；ring 段容量随存储转移归零，后续写入走溢出段），
     * 自移动安全；不留「容器已转移而标量未清」的隐式 move。
     */
    OutboundQueue(const OutboundQueue&) = delete;
    OutboundQueue& operator=(const OutboundQueue&) = delete;

    /**
     * 空目标的 deque 默认构造也可能分配：允许 bad_alloc，全部成员
     * 初始化成功前不触碰源；之后 swap/exchange 不分配、不抛。
     * 构造失败无目标对象，源字节/几何完整保持原样。
     */
    OutboundQueue(OutboundQueue&& other);
    OutboundQueue& operator=(OutboundQueue&& other) noexcept;

    std::size_t RingCapacity() const noexcept { return ring_capacity_; }

    std::size_t MaxTotalBytes() const noexcept { return max_total_bytes_; }

    std::size_t MaxSegments() const noexcept { return max_segments_; }

    std::size_t TotalBytes() const noexcept { return size_; }

    std::size_t SegmentCount() const noexcept { return (ring_size_ != 0) + spill_.size(); }

    bool Empty() const noexcept { return size_ == 0; }

    /**
     * 准入和实际追加共享段布局；拒绝或分配失败不提交部分数据。
     */
    bool CanAppend(std::size_t bytes) const noexcept;
    std::error_code Append(std::string_view data);
    std::size_t GatherViews(std::string_view* views, std::size_t max_views) const;
    std::error_code ConsumeSent(std::size_t bytes);

    /**
     * 写锁内按当前存活 FIFO 定位，擦除不分配；调用方已验证范围。
     */
    void Erase(std::size_t offset, std::size_t bytes) noexcept;

private:
    struct Layout {
        std::size_t ring, spill;
        bool merge;
    };

    Layout PlanAppend(std::size_t bytes) const noexcept;
    void EnsureSpace(std::size_t bytes);

    std::size_t Capacity() const noexcept { return extension_ ? max_total_bytes_ : primary_capacity_; }

    struct Span {
        char* data;
        std::size_t size;
    };

    Span SpanAt(std::size_t position) const noexcept;
    void MoveLeft(std::size_t dst, std::size_t src, std::size_t bytes) noexcept;
    void Compact() noexcept;
    void RemoveSegments(std::size_t offset, std::size_t bytes) noexcept;

    /* 小队列使用单环；无法在预算内替换时追加最后一块，之后使用两块组成的线性空间。 */
    std::unique_ptr<char[]> storage_;
    std::unique_ptr<char[]> extension_;
    std::size_t primary_capacity_{0};
    std::size_t head_{0};
    std::size_t size_{0};
    std::size_t ring_capacity_{0};
    std::size_t ring_size_{0};
    std::deque<std::size_t> spill_;
    std::size_t max_total_bytes_;
    std::size_t max_segments_;
    bool geometry_valid_{false};
};

// clang-format off
}
// clang-format on
