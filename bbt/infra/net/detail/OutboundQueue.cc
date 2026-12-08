#include <bbt/infra/net/detail/OutboundQueue.hpp>

#include <algorithm>
#include <cassert>

namespace bbt::infra::net {

OutboundQueue::OutboundQueue(std::size_t ring_bytes, std::size_t max_total_bytes, std::size_t max_segments)
    : max_total_bytes_(max_total_bytes)
    , max_segments_(max_segments)
    , geometry_valid_(ring_bytes && ring_bytes <= max_total_bytes && max_segments)
{
    if (geometry_valid_) {
        storage_ = std::make_unique<char[]>(ring_bytes);
        primary_capacity_ = ring_bytes;
        ring_capacity_ = ring_bytes;
    }
}

OutboundQueue::OutboundQueue(OutboundQueue&& other)
    : max_total_bytes_(other.max_total_bytes_)
    , max_segments_(other.max_segments_)
{
    *this = std::move(other);
}

OutboundQueue& OutboundQueue::operator=(OutboundQueue&& other) noexcept
{
    if (this != &other) {
        extension_ = std::move(other.extension_);
        storage_ = std::move(other.storage_);
        spill_ = std::move(other.spill_);
        head_ = std::exchange(other.head_, 0);
        size_ = std::exchange(other.size_, 0);
        primary_capacity_ = std::exchange(other.primary_capacity_, 0);
        ring_capacity_ = std::exchange(other.ring_capacity_, 0);
        ring_size_ = std::exchange(other.ring_size_, 0);
        max_total_bytes_ = other.max_total_bytes_;
        max_segments_ = other.max_segments_;
        geometry_valid_ = other.geometry_valid_;
    }
    return *this;
}

OutboundQueue::Layout OutboundQueue::PlanAppend(std::size_t bytes) const noexcept
{
    const auto ring = spill_.empty() ? std::min(bytes, ring_capacity_ - ring_size_) : 0;
    const auto spill = bytes - ring;
    const bool merge =
        !spill_.empty() && spill <= kMaxMergedSegmentBytes && spill_.back() <= kMaxMergedSegmentBytes - spill;
    return {ring, spill, merge};
}

bool OutboundQueue::CanAppend(std::size_t bytes) const noexcept
{
    if (!bytes)
        return true;
    if (!geometry_valid_ || bytes > max_total_bytes_ - size_)
        return false;
    const auto plan = PlanAppend(bytes);
    return !plan.spill || plan.merge || spill_.size() < max_segments_;
}

OutboundQueue::Span OutboundQueue::SpanAt(std::size_t position) const noexcept
{
    if (position < primary_capacity_)
        return {storage_.get() + position, primary_capacity_ - position};
    return {extension_.get() + (position - primary_capacity_), Capacity() - position};
}

/**
 * 冷路径按块边界移动；普通部分发送只推进 head_，不搬载荷。
 */
void OutboundQueue::MoveLeft(std::size_t dst, std::size_t src, std::size_t bytes) noexcept
{
    while (bytes) {
        const auto out = SpanAt(dst), in = SpanAt(src);
        const auto take = std::min({bytes, out.size, in.size});
        std::memmove(out.data, in.data, take);
        dst = (dst + take) % Capacity();
        src = (src + take) % Capacity();
        bytes -= take;
    }
}

void OutboundQueue::Compact() noexcept
{
    if (!head_)
        return;
    if (!extension_ && size_ > primary_capacity_ - head_)
        std::rotate(storage_.get(), storage_.get() + head_, storage_.get() + primary_capacity_);
    else
        MoveLeft(0, head_, size_);
    head_ = 0;
}

void OutboundQueue::EnsureSpace(std::size_t bytes)
{
    const auto needed = size_ + bytes;
    if (needed <= Capacity())
        return;
    const auto capacity = primary_capacity_;
    const auto remaining = max_total_bytes_ - capacity;
    const auto next = std::max(needed, capacity + std::min(capacity, remaining));
    if (next > remaining) {

        /* 旧块和替换块无法同时容纳：只分配剩余额度，分配成功才改变布局。 */
        auto extension = std::make_unique<char[]>(remaining);
        Compact();
        extension_.swap(extension);
        return;
    }

    /* 替换过程中两个载荷块之和也不超过 max_total_bytes_。 */
    auto grown = std::make_unique<char[]>(next);
    const auto first = std::min(size_, capacity - head_);
    if (first)
        std::memcpy(grown.get(), storage_.get() + head_, first);
    if (size_ > first)
        std::memcpy(grown.get() + first, storage_.get(), size_ - first);
    storage_.swap(grown);
    primary_capacity_ = next;
    head_ = 0;
}

std::error_code OutboundQueue::Append(std::string_view data)
{
    if (!CanAppend(data.size()))
        return std::make_error_code(std::errc::no_buffer_space);
    if (data.empty())
        return {};
    const auto plan = PlanAppend(data.size());

    /**
     * 两处可能分配；失败时回滚段表，原视图和载荷都未变化。
     */
    if (plan.spill && !plan.merge)
        spill_.push_back(plan.spill);
    try {
        EnsureSpace(data.size());
    } catch (...) {
        if (plan.spill && !plan.merge)
            spill_.pop_back();
        throw;
    }

    /**
     * 双块模式不再绕环，GatherViews 至多在一个物理块边界拆分逻辑段。
     */
    if ((plan.spill || extension_) && head_ > Capacity() - size_ - data.size())
        Compact();
    auto tail = (head_ + size_) % Capacity();
    auto input = data;
    while (!input.empty()) {
        const auto out = SpanAt(tail);
        const auto take = std::min(input.size(), out.size);
        std::memcpy(out.data, input.data(), take);
        input.remove_prefix(take);
        tail = (tail + take) % Capacity();
    }
    if (plan.merge)
        spill_.back() += plan.spill;
    ring_size_ += plan.ring;
    size_ += data.size();
    return {};
}

std::size_t OutboundQueue::GatherViews(std::string_view* views, std::size_t limit) const
{
    std::size_t count = 0, pos = head_;
    const auto gather = [&](std::size_t length) {
        while (length && count < limit) {
            const auto span = SpanAt(pos);
            const auto take = std::min(length, span.size);
            views[count++] = {span.data, take};
            pos = (pos + take) % Capacity();
            length -= take;
        }
    };
    gather(ring_size_);
    for (auto length : spill_) {
        if (count == limit)
            break;
        gather(length);
    }
    return count;
}

void OutboundQueue::RemoveSegments(std::size_t offset, std::size_t bytes) noexcept
{
    const auto remove = [&](std::size_t& length) {
        if (offset >= length) {
            offset -= length;
            return;
        }
        const auto take = std::min(bytes, length - offset);
        length -= take;
        bytes -= take;
        offset = 0;
    };
    remove(ring_size_);
    for (auto it = spill_.begin(); bytes;) {
        remove(*it);
        if (!*it)
            it = spill_.erase(it);
        else
            ++it;
    }
}

void OutboundQueue::Erase(std::size_t offset, std::size_t bytes) noexcept
{
    assert(offset <= size_ && bytes <= size_ - offset);
    if (!bytes)
        return;
    RemoveSegments(offset, bytes);
    if (!offset)
        head_ = (head_ + bytes) % Capacity();
    else
        MoveLeft((head_ + offset) % Capacity(), (head_ + offset + bytes) % Capacity(), size_ - offset - bytes);
    size_ -= bytes;
    if (!size_)
        head_ = 0;
}

std::error_code OutboundQueue::ConsumeSent(std::size_t bytes)
{
    if (bytes > size_)
        return std::make_error_code(std::errc::result_out_of_range);
    Erase(0, bytes);
    return {};
}

// clang-format off
}
// clang-format on
