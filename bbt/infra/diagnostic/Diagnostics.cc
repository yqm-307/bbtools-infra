#include <bbt/infra/diagnostic/detail/DiagHooks.hpp>

#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <mutex>
#include <new>
#include <time.h>

namespace bbt::infra::diagnostic_detail {

std::atomic<std::uint64_t> g_infra_diag_active_generation{0};

// clang-format off
}
// clang-format on

namespace {

using namespace bbt::infra::diagnostics;
using bbt::infra::diagnostic_detail::g_infra_diag_active_generation;
using bbt::infra::diagnostic_detail::RelationToken;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

constexpr std::size_t kMemoryBudget = 2 * 1024 * 1024;
constexpr std::size_t kShardCount = 32;
constexpr std::size_t kActiveSlots = 128;
constexpr std::size_t kRecentSlots = 256;
constexpr std::size_t kMaxItems = 100;
constexpr unsigned kMaxReaders = 2;
constexpr std::uint64_t kNanosPerSecond = 1'000'000'000;

/**
 * 调用方只尝试一次。分片内没有业务锁、阻塞等待或外部回调。
 */
class TryShardLock {
public:
    explicit TryShardLock(std::atomic_flag& flag) noexcept :
        m_flag(flag),
        m_locked(!flag.test_and_set(std::memory_order_acquire))
    {
    }

    ~TryShardLock()
    {
        if (m_locked) {
            m_flag.clear(std::memory_order_release);
        }
    }

    TryShardLock(const TryShardLock&) = delete;
    TryShardLock& operator=(const TryShardLock&) = delete;

    explicit operator bool() const noexcept { return m_locked; }

private:
    std::atomic_flag& m_flag;
    bool m_locked;
};

/**
 * live_record_gen 只标记存活；End 即使抢不到分片锁，也能按记录代次撤销该标记。
 */
struct ActiveSlot {
    std::atomic<std::uint64_t> live_record_gen{0};
    RelationRecord record;
};

struct Shard {
    std::atomic_flag lock = ATOMIC_FLAG_INIT;
    std::uint64_t generation{0};
    std::uint64_t last_record_gen{0};
    std::uint64_t admitted_in_window{0};
    std::size_t recent_next{0};
    std::size_t recent_size{0};
    std::array<ActiveSlot, kActiveSlots> active{};
    std::array<RelationRecord, kRecentSlots> recent{};
};

struct InfraDiagWorkspace {
    std::array<Shard, kShardCount> shards{};
};

static_assert(sizeof(InfraDiagWorkspace) <= 2 * 1024 * 1024, "Infra diagnostic workspace exceeds 2 MiB");

/* 工作区首次发布后不再换地址；新窗口按代次复用槽位，不等待旧读写者。 */
std::unique_ptr<InfraDiagWorkspace> g_workspace;

/* 控制元数据由此锁保护；采集者只读原子发布值，从不取得控制锁。 */
std::mutex g_control_lock;
std::uint64_t g_generation{0};
std::uint64_t g_start_ns{0};
bool g_explicitly_disabled{false};
std::atomic<std::uint64_t> g_deadline_ns{0};
std::atomic<std::uint64_t> g_window_quota{0};
std::atomic<std::uint64_t> g_dropped_total{0};
std::atomic<std::uint64_t> g_resource_gen{0};
std::atomic<std::uint64_t> g_attempt_id{0};
std::atomic<unsigned> g_readers{0};

/**
 * 并发额度用一次 CAS 取得；竞争失败同样返回 Busy，不重试。
 */
class TryReader {
public:
    TryReader() noexcept
    {
        auto readers = g_readers.load(std::memory_order_relaxed);
        m_admitted =
            readers < kMaxReaders && g_readers.compare_exchange_strong(readers, readers + 1, std::memory_order_relaxed);
    }

    ~TryReader()
    {
        if (m_admitted) {
            g_readers.fetch_sub(1, std::memory_order_relaxed);
        }
    }

    TryReader(const TryReader&) = delete;
    TryReader& operator=(const TryReader&) = delete;

    explicit operator bool() const noexcept { return m_admitted; }

private:
    bool m_admitted{false};
};

std::uint64_t ToNs(Clock::time_point time) noexcept
{
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(time.time_since_epoch()).count());
}

void CountDrop() noexcept
{
    g_dropped_total.fetch_add(1, std::memory_order_relaxed);
}

void Expire(std::uint64_t generation) noexcept
{
    g_infra_diag_active_generation.compare_exchange_strong(generation, 0, std::memory_order_acq_rel);
}

ControlStatus ReadStatusLocked(std::uint64_t now_ns) noexcept
{
    const auto deadline_ns = g_deadline_ns.load(std::memory_order_relaxed);
    const bool expired = deadline_ns != 0 && !g_explicitly_disabled && now_ns >= deadline_ns;
    if (expired) {
        Expire(g_generation);
    }
    return {
        true,
        g_infra_diag_active_generation.load(std::memory_order_acquire) != 0,
        expired,
        g_generation,
        g_start_ns,
        deadline_ns,
        kMemoryBudget,
        g_workspace ? sizeof(InfraDiagWorkspace) : 0,
        g_dropped_total.load(std::memory_order_relaxed)};
}

std::optional<std::uint64_t> TrySample(Shard& shard, std::uint64_t generation) noexcept
{
    const auto quota = g_window_quota.load(std::memory_order_acquire);
    if (quota == 0) {
        CountDrop();
        return std::nullopt;
    }
    if (g_infra_diag_active_generation.load(std::memory_order_acquire) != generation) {
        return std::nullopt;
    }
    if (shard.generation != generation) {
        shard.generation = generation;
        shard.admitted_in_window = 0;
        shard.recent_next = 0;
        shard.recent_size = 0;
    }

    /**
     * 先按窗口分片定额做无时钟限流，通过后再读单调时钟检查窗口期限。
     */
    if (shard.admitted_in_window >= quota) {
        CountDrop();
        return std::nullopt;
    }

    const auto deadline = g_deadline_ns.load(std::memory_order_acquire);
    const auto now = ToNs(Clock::now());
    if (now >= deadline) {
        Expire(generation);
        return std::nullopt;
    }
    if (g_infra_diag_active_generation.load(std::memory_order_acquire) != generation) {
        return std::nullopt;
    }
    ++shard.admitted_in_window;
    return now;
}

std::size_t ShardIndex(std::uint64_t resource_id, std::uint64_t resource_gen, std::uint64_t attempt_id) noexcept
{
    return static_cast<std::size_t>(
        (attempt_id ? attempt_id : (resource_gen ? resource_gen : resource_id)) % kShardCount);
}

void StoreRecent(Shard& shard, const RelationRecord& record) noexcept
{
    if (shard.recent_size < kRecentSlots) {
        ++shard.recent_size;
    } else {
        CountDrop();
    }
    shard.recent[shard.recent_next] = record;
    shard.recent_next = (shard.recent_next + 1) % kRecentSlots;
}

template <typename Change> void ChangeRelation(const RelationToken& token, bool ending, Change change) noexcept
{
    const auto generation = g_infra_diag_active_generation.load(std::memory_order_acquire);
    if (generation == 0 || generation != token.generation || !token.valid() || token.shard >= kShardCount
        || token.slot >= kActiveSlots) {
        return;
    }

    auto& shard = g_workspace->shards[token.shard];
    auto& slot = shard.active[token.slot];
    TryShardLock lock(shard.lock);
    if (ending) {
        auto record_gen = token.record_gen;
        if (!slot.live_record_gen.compare_exchange_strong(record_gen, 0, std::memory_order_relaxed)) {
            return;
        }
    } else if (slot.live_record_gen.load(std::memory_order_relaxed) != token.record_gen) {
        return;
    }
    if (!lock) {
        CountDrop();
        return;
    }
    if (g_infra_diag_active_generation.load(std::memory_order_acquire) != generation
        || slot.record.generation != generation) {
        return;
    }

    /* 已准入槽位的状态更新与收尾不再扣减窗口配额，只校验窗口期限。 */
    const auto deadline = g_deadline_ns.load(std::memory_order_acquire);
    const auto now = ToNs(Clock::now());
    if (now >= deadline) {
        Expire(generation);
        return;
    }
    slot.record.updated_ns = now;
    change(slot.record, now);
    if (ending) {
        StoreRecent(shard, slot.record);
    }
}

bool Matches(const RelationRecord& record, const QueryOptions& opts) noexcept
{
    if (opts.local_attempt_id_filter != 0 && record.local_attempt_id != opts.local_attempt_id_filter) {
        return false;
    }
    return (!opts.kind_filter || record.kind == *opts.kind_filter)
           && (opts.coroutine_id_filter == 0 || record.coroutine_id == opts.coroutine_id_filter)
           && (opts.resource_id_filter == 0 || record.resource_id == opts.resource_id_filter);
}

bool CheckQueryBudget(RelationSnapshot& snapshot, Clock::time_point deadline) noexcept
{
    if (Clock::now() >= deadline) {
        snapshot.partial = true;
        snapshot.timed_out = true;
        return false;
    }
    if (g_infra_diag_active_generation.load(std::memory_order_acquire) != snapshot.generation) {
        snapshot.partial = true;
        return false;
    }
    return true;
}

bool ScanRelations(
    InfraDiagWorkspace& workspace,
    RelationSnapshot& snapshot,
    const QueryOptions& opts,
    std::size_t max_items,
    Clock::time_point deadline,
    bool recent) noexcept
{
    auto& records = recent ? snapshot.recent_events : snapshot.active_relations;
    for (auto& shard : workspace.shards) {
        if (!CheckQueryBudget(snapshot, deadline)) {
            return false;
        }
        TryShardLock lock(shard.lock);
        if (!lock) {
            snapshot.partial = true;
            continue;
        }
        if (shard.generation != snapshot.generation) {
            continue;
        }
        const auto count = recent ? shard.recent_size : kActiveSlots;
        for (std::size_t i = 0; i < count; ++i) {
            if (!CheckQueryBudget(snapshot, deadline)) {
                return false;
            }
            if (!recent && shard.active[i].live_record_gen.load(std::memory_order_relaxed) == 0) {
                continue;
            }
            const auto& record = recent ? shard.recent[(shard.recent_next + kRecentSlots - 1 - i) % kRecentSlots]
                                        : shard.active[i].record;
            if (record.generation != snapshot.generation || !Matches(record, opts)) {
                continue;
            }
            if (snapshot.active_relations.size() + snapshot.recent_events.size() == max_items) {
                snapshot.partial = true;
                return false;
            }
            records.push_back(record);
        }
    }
    return true;
}

// clang-format off
}
// clang-format on

namespace bbt::infra::diagnostics {

SwitchStatus Enable(const EnableOptions& options) noexcept
{
    if (options.duration <= 0ms) {
        return SwitchStatus::InvalidArgument;
    }
    std::unique_lock lock(g_control_lock, std::try_to_lock);
    if (!lock) {
        return SwitchStatus::Busy;
    }
    const auto start = Clock::now();
    if (ReadStatusLocked(ToNs(start)).enabled) {
        return SwitchStatus::Busy;
    }
    std::unique_ptr<InfraDiagWorkspace> workspace;
    if (!g_workspace) {
        workspace.reset(new (std::nothrow) InfraDiagWorkspace);
        if (!workspace) {
            return SwitchStatus::Busy;
        }
    }
    const auto duration = std::min(options.duration, std::chrono::milliseconds{30s});
    const auto duration_secs = std::max<std::uint64_t>(1, static_cast<std::uint64_t>((duration.count() + 999) / 1000));
    const auto window_quota = static_cast<std::uint64_t>(options.max_samples_per_sec_per_shard) * duration_secs;
    if (workspace) {
        g_workspace = std::move(workspace);
    }

    /**
     * 先撤销旧代再发布新参数。在途写入即便越过此处，也只能写入旧代标签。
     */
    g_infra_diag_active_generation.store(0, std::memory_order_release);
    g_start_ns = ToNs(start);
    g_explicitly_disabled = false;
    g_deadline_ns.store(ToNs(start + duration), std::memory_order_release);
    g_window_quota.store(window_quota, std::memory_order_release);
    g_infra_diag_active_generation.store(++g_generation, std::memory_order_release);
    return SwitchStatus::Ok;
}

SwitchStatus Disable() noexcept
{
    std::unique_lock lock(g_control_lock, std::try_to_lock);
    if (!lock) {
        return SwitchStatus::Busy;
    }
    if (g_infra_diag_active_generation.exchange(0, std::memory_order_acq_rel) != 0) {
        g_explicitly_disabled = ToNs(Clock::now()) < g_deadline_ns.load(std::memory_order_relaxed);
    }
    return SwitchStatus::Ok;
}

ControlStatus Status() noexcept
{
    std::lock_guard lock(g_control_lock);
    return ReadStatusLocked(ToNs(Clock::now()));
}

RelationSnapshot QueryRelations(const QueryOptions& opts) noexcept
{
    const auto deadline = Clock::now() + std::clamp(opts.timeout, 0ms, 100ms);
    RelationSnapshot snapshot;
    snapshot.status = SwitchStatus::Busy;
    const TryReader reader;
    if (!reader) {
        return snapshot;
    }

    ControlStatus control;
    {
        std::unique_lock lock(g_control_lock, std::try_to_lock);
        if (!lock) {
            return snapshot;
        }
        snapshot.snapshot_ns = ToNs(Clock::now());
        control = ReadStatusLocked(snapshot.snapshot_ns);
    }
    snapshot.status = SwitchStatus::Ok;
    snapshot.dropped_total = control.dropped_total;
    if (!control.enabled) {
        return snapshot;
    }
    snapshot.generation = control.generation;
    snapshot.window_duration_ns = snapshot.snapshot_ns - control.window_start_ns;

    const auto max_items = std::min(opts.max_items, kMaxItems);
    if (CheckQueryBudget(snapshot, deadline)) {
        try {
            snapshot.active_relations.reserve(max_items);
            snapshot.recent_events.reserve(max_items);
        } catch (const std::bad_alloc&) {
            snapshot.status = SwitchStatus::Busy;
            snapshot.partial = true;
            return snapshot;
        }
        if (ScanRelations(*g_workspace, snapshot, opts, max_items, deadline, false)) {
            ScanRelations(*g_workspace, snapshot, opts, max_items, deadline, true);
        }
    }

    if (ToNs(Clock::now()) >= control.window_deadline_ns) {
        Expire(control.generation);
    }
    CheckQueryBudget(snapshot, deadline);
    if (g_infra_diag_active_generation.load(std::memory_order_acquire) != control.generation) {
        snapshot.generation = 0;
        snapshot.active_relations.clear();
        snapshot.recent_events.clear();
        snapshot.window_duration_ns = 0;
        snapshot.partial = true;
    }
    snapshot.dropped_total = g_dropped_total.load(std::memory_order_relaxed);
    return snapshot;
}

// clang-format off
}
// clang-format on

namespace bbt::infra::diagnostic_detail {

std::uint64_t NextResourceGen() noexcept
{
    return g_resource_gen.fetch_add(1, std::memory_order_relaxed) + 1;
}

std::uint64_t NextAttemptId() noexcept
{
    return g_attempt_id.fetch_add(1, std::memory_order_relaxed) + 1;
}

RelationToken RecordRelationBegin(
    RelationKind kind,
    RelationPhase phase,
    std::uint64_t resource_id,
    std::uint64_t resource_gen,
    std::uint64_t local_attempt_id,
    std::uint64_t coroutine_id,
    std::uint64_t worker_or_slot_id,
    std::uint64_t bytes_pending,
    bool shared_resource,
    std::string_view tag) noexcept
{
    const auto generation = g_infra_diag_active_generation.load(std::memory_order_acquire);
    if (generation == 0) {
        return {};
    }
    const auto index = ShardIndex(resource_id, resource_gen, local_attempt_id);
    auto& shard = g_workspace->shards[index];
    TryShardLock lock(shard.lock);
    if (!lock) {
        CountDrop();
        return {};
    }
    std::size_t free_idx = kActiveSlots;
    for (std::size_t i = 0; i < kActiveSlots; ++i) {
        const auto& slot = shard.active[i];
        if (slot.record.generation != generation || slot.live_record_gen.load(std::memory_order_relaxed) == 0) {
            free_idx = i;
            break;
        }
    }
    if (free_idx == kActiveSlots) {
        CountDrop();
        return {};
    }
    const auto now = TrySample(shard, generation);
    if (!now) {
        return {};
    }
    auto& slot = shard.active[free_idx];
    const auto record_gen = ++shard.last_record_gen;
    slot.record = {
        generation,
        record_gen,
        kind,
        phase,
        resource_id,
        resource_gen,
        local_attempt_id,
        coroutine_id,
        worker_or_slot_id,
        *now,
        *now,
        0,
        bytes_pending,
        shared_resource,
        false,
        {}};
    if (!tag.empty()) {
        std::memcpy(slot.record.tag, tag.data(), std::min(tag.size(), sizeof(slot.record.tag) - 1));
    }
    slot.live_record_gen.store(record_gen, std::memory_order_relaxed);
    return {generation, record_gen, static_cast<std::uint16_t>(index), static_cast<std::uint16_t>(free_idx)};
}

void RecordRelationUpdate(
    const RelationToken& token,
    RelationPhase phase,
    std::uint64_t coroutine_id,
    std::uint64_t worker_or_slot_id,
    std::uint64_t queue_wait_ns,
    bool caller_exited) noexcept
{
    ChangeRelation(token, false, [&](RelationRecord& record, std::uint64_t now) noexcept {
        if (queue_wait_ns != 0) {
            record.queue_wait_ns = queue_wait_ns;
        } else if (
            record.phase == RelationPhase::Queued && phase != RelationPhase::Queued && record.queue_wait_ns == 0
            && now >= record.start_ns) {
            record.queue_wait_ns = now - record.start_ns;
        }
        record.phase = phase;
        record.coroutine_id = coroutine_id;
        record.worker_or_slot_id = worker_or_slot_id;
        record.caller_exited |= caller_exited;
    });
}

void RecordRelationEnd(const RelationToken& token, RelationPhase final_phase) noexcept
{
    ChangeRelation(
        token, true, [final_phase](RelationRecord& record, std::uint64_t) noexcept { record.phase = final_phase; });
}

// clang-format off
}
// clang-format on
