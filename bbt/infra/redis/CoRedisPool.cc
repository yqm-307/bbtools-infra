#include <bbt/infra/redis/CoRedisPool.hpp>

#include <deque>
#include <algorithm>
#include <charconv>
#include <optional>
#include <system_error>
#include <unordered_map>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/infra/detail/CloseWait.hpp>
#include <bbt/infra/redis/CoRedisCli.hpp>
#include "detail/PoolTestAccess.hpp"

namespace bbt::infra::redis {
namespace {

Error ClosedError()
{
    return MakeError(ErrorCode::Closed, "redis pool: closed");
}

Error OverloadedError()
{
    return MakeError(ErrorCode::Overloaded, "redis pool: wait queue full");
}

Error ContextError()
{
    return MakeError(ErrorCode::InvalidContext, "redis pool: coroutine context required");
}

template <typename TrackControl>
bbt_co_async(result<net::Address>) DiscoverSentinelMaster(
    const std::shared_ptr<net::ISource>& source,
    const RedisSentinelOptions& sentinel,
    const CallOptions& options,
    TrackControl track)
{
    return bbt_co_bind([source, sentinel, options, track = std::move(track)]() -> result<net::Address> {
        Error last = MakeError(ErrorCode::RuntimeUnavailable, "redis pool: Sentinel discovery failed");
        for (const auto& endpoint : sentinel.addresses) {
            auto created = CoRedisCli::Create(source, endpoint, sentinel.handshake);
            if (!created) {
                last = std::move(created.error());
                continue;
            }
            auto control = std::move(created).value();
            if (auto tracked = track(control); !tracked) {
                return result<net::Address>::err(std::move(tracked.error()));
            }
            struct CloseControl {
                CoRedisCli& client;
                ~CloseControl() { (void)client.Close(); }
            } close_control{*control};
            auto connected = bbt_co_await control->Connect(options);
            if (!connected) {
                last = std::move(connected.error());
                continue;
            }
            auto acquired = bbt_co_await control->AcquireSession(options);
            if (!acquired) {
                last = std::move(acquired.error());
                continue;
            }
            auto session = std::move(acquired).value();
            auto reply =
                bbt_co_await session.Execute({"SENTINEL", "get-master-addr-by-name", sentinel.master_name}, options);

            if (!reply) {
                last = std::move(reply.error());
                continue;
            }
            auto value = std::move(reply).value();
            if (value.GetType() != RespValue::Type::Array || value.GetElements().size() != 2
                || value.GetElements()[0].GetType() != RespValue::Type::Bulk
                || value.GetElements()[1].GetType() != RespValue::Type::Bulk) {
                last = MakeError(ErrorCode::ProtocolError, "redis pool: invalid Sentinel master reply");
                continue;
            }
            std::int64_t port = 0;
            const auto port_text = value.GetElements()[1].GetText();
            const auto parsed = std::from_chars(port_text.data(), port_text.data() + port_text.size(), port);
            if (parsed.ec != std::errc{} || parsed.ptr != port_text.data() + port_text.size() || port <= 0
                || port > 65535) {
                last = MakeError(ErrorCode::ProtocolError, "redis pool: invalid Sentinel master port");
                continue;
            }
            std::error_code error;
            auto address =
                net::Address::Ip(std::string(value.GetElements()[0].GetText()), static_cast<int>(port), error);
            if (!address.Valid() || error) {
                last = MakeError(ErrorCode::ProtocolError, "redis pool: invalid Sentinel master address");
                continue;
            }
            return result<net::Address>::ok(std::move(address));
        }
        return result<net::Address>::err(std::move(last));
    });
}

// clang-format off
}
// clang-format on

/**
 * 命令包装共用样板：按现有借还语义借连接（失败原样透传），把借到的
 * client 交给 invoke，返回其终态；离开作用域时 Borrow RAII 按实际流
 * 健康状态归还或退役，不改变既有命令的可观察行为。
 */
template <typename R, typename Invoke>
bbt_co_async(R)
    CoRedisPool::RunBorrowed(const std::shared_ptr<State>& state, const CallOptions& options, Invoke&& invoke)
{
    return bbt_co_bind([state, options, invoke = std::forward<Invoke>(invoke)]() mutable -> R {
        auto acquired = bbt_co_await Acquire(state, options);
        if (!acquired) {
            return R::err(std::move(acquired.error()));
        }
        auto borrow = std::move(acquired).value();

        /**
     * borrow 析构归还。
     */
        return bbt_co_await invoke(*borrow.client);
    });
}

/**
 * State：公开句柄与 State 各自持有 shared_ptr；命令入口先拷贝 state 再挂起，
 * 恢复后不再访问公开句柄。每个等待者持独立 CoWaiter（单等待位语义），归还方
 * 锁内 handoff 连接后 Notify，无 native 条件变量等待，不阻塞 worker。
 * mutex 只保护接纳/借还/发布/封口，永不跨挂起。
 */
struct CoRedisPool::State {
    struct Slot {
        std::shared_ptr<CoRedisCli> client;

        /**
         * 坏流退役后置 false；只能由显式 Connect 重建。
         */
        bool alive{false};
    };

    /**
     * 一个排队等待者：handoff 槽位 + 唤醒门。生命周期由 shared_ptr 管理，
     * 挂起恢复迁移 worker 安全。
     */
    struct Waiter {
        bbt::coroutine::sync::CoWaiter::SPtr gate;

        /**
         * 归还方在锁内放入后 Notify。
         */
        std::shared_ptr<CoRedisCli> handed;
        std::size_t handed_index{0};
        bool in_queue{false};
    };

    const std::shared_ptr<net::ISource> source;
    net::Address address;
    const PoolOptions options;

    mutable std::mutex mutex;
    bool closed{false};

    /**
     * 封口不等于强制关闭；只有显式 Immediate 才终止后续 Graceful 的继续等待。
     */
    bool immediate{false};
    bool ready{false};
    bool connecting{false};

    /**
     * 首个关闭原因固定
     */
    std::optional<Error> close_reason;
    bbt::coroutine::sync::CoSignal graceful_ready;
    bbt::coroutine::sync::CoWaiter::SPtr release_progress = bbt::coroutine::sync::CoWaiter::Create();
    std::function<void(int)> wait_hook;
    std::vector<Slot> slots;
    std::uint64_t generation{0};

    /* 物理额度不随逻辑槽清空。每个数据槽与独立 Sentinel 控制面各有一个额度。 */
    std::vector<std::shared_ptr<CoRedisCli>> data_dials;
    std::shared_ptr<CoRedisCli> control_dial;

    /**
     * 空闲健康 slot 索引 FIFO
     */
    std::deque<std::size_t> available;

    /**
     * 有界 FIFO
     */
    std::deque<std::shared_ptr<Waiter>> waiters;

    /**
     * 已借出连接数（含等待者已 handoff、尚未构造 Borrow 的窗口）与借出方协程：
     * Graceful 等它归零；Close 自等待按协程 id 拒绝。
     */
    std::size_t borrowed{0};
    std::unordered_map<bbt::coroutine::detail::CoroutineId, std::uint32_t> borrowers;

    State(std::shared_ptr<net::ISource> src, net::Address a, PoolOptions opt) :
        source(std::move(src)),
        address(std::move(a)),
        options(opt)
    {
    }

    ~State()
    {
        std::lock_guard<std::mutex> lock(mutex);
        closed = true;
        for (auto& waiter : waiters) {
            waiter->gate->Notify();
        }
        waiters.clear();
    }

    result<void> TrackDial(
        std::shared_ptr<CoRedisCli>& entry,
        const std::shared_ptr<CoRedisCli>& candidate,
        bbt::coroutine::Deadline deadline)
    {
        for (;;) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (closed) {
                    return result<void>::err(ClosedError());
                }
                if (!entry || entry->Released()) {
                    entry = candidate;
                    return result<void>::ok();
                }
            }
            if (std::chrono::steady_clock::now() >= deadline) {
                return result<void>::err(MakeError(ErrorCode::TimedOut, "redis pool: previous dial still retiring"));
            }
            auto waited =
                bbt::infra::detail::WaitCloseSlice(release_progress, bbt::infra::detail::NextCloseSlice(deadline));
            if (!waited) {
                return result<void>::err(std::move(waited.error()));
            }
        }
    }

    void CloseTrackedDials() const
    {

        /**
         * 封口后 TrackDial 不再写入，锁外关闭以免 Session 归还重入池锁。
         */
        for (const auto& client : data_dials) {
            if (client) {
                (void)client->Close();
            }
        }
        if (control_dial) {
            (void)control_dial->Close();
        }
    }

    /**
     * 快路径借取；调用方持锁。false 表示池空/未就绪/已封口。
     */
    bool TryTakeLocked(std::shared_ptr<CoRedisCli>& out, std::size_t& index)
    {
        if (closed || !ready || available.empty()) {
            return false;
        }
        index = available.front();
        available.pop_front();
        out = slots[index].client;
        ++borrowed;
        return true;
    }

    /**
     * 队列接纳检查（持锁调用）：max_waiters=0 或队列满即拒绝，不排队。
     */
    bool AdmitLocked() const { return options.max_waiters != 0 && waiters.size() < options.max_waiters; }

    void DequeueLocked(const std::shared_ptr<Waiter>& waiter)
    {
        if (!waiter->in_queue) {
            return;
        }
        waiter->in_queue = false;
        for (auto it = waiters.begin(); it != waiters.end(); ++it) {
            if (*it == waiter) {
                waiters.erase(it);
                return;
            }
        }
    }

    /**
     * 连接交还（持锁调用）：优先 FIFO handoff 给队首等待者；无人等则回空闲
     * 队列。封口后丢弃——封口即池内不再持有连接；slot 已被修复替换时同样
     * 丢弃旧连接。Discarded/Idle 的借用计数由调用方按实际借出责任结算；
     * Handed 表示责任移交给下一等待者，计数不变。
     */
    enum class RequeueResult { Idle, Handed, Discarded };

    bool OwnsLiveSlotLocked(std::size_t index, const std::shared_ptr<CoRedisCli>& client) const
    {
        return index < slots.size() && slots[index].alive && slots[index].client == client;
    }

    void NotifyGracefulReadyLocked() noexcept
    {

        /**
         * 封口后不能新增借用。Immediate 也结束 Graceful 等待，但不等于归零。
         */
        if (closed && (borrowed == 0 || immediate)) {
            graceful_ready.Notify();
        }
    }

    void NotifyReleaseProgressLocked() noexcept
    {
        if (release_progress) {
            release_progress->Notify();
        }
    }

    void SettleBorrowLocked() noexcept
    {
        --borrowed;
        if (closed && borrowed == 0) {
            NotifyGracefulReadyLocked();
            NotifyReleaseProgressLocked();
        }
    }

    RequeueResult RequeueLocked(std::shared_ptr<CoRedisCli> client, std::size_t index)
    {
        if (closed || !client) {
            return RequeueResult::Discarded;
        }
        if (!OwnsLiveSlotLocked(index, client)) {
            return RequeueResult::Discarded;
        }
        if (!waiters.empty()) {
            auto waiter = waiters.front();
            waiters.pop_front();
            waiter->in_queue = false;
            waiter->handed = std::move(client);
            waiter->handed_index = index;
            waiter->gate->Notify();

            /**
             * 借用责任移交给等待者，borrowed 不变
             */
            return RequeueResult::Handed;
        }
        available.push_back(index);
        return RequeueResult::Idle;
    }

    /**
     * 命令失败退役（持锁调用）：只标记仍归属本 slot 的连接，不误标修复后的新连接。
     */
    void RetireLocked(const std::shared_ptr<CoRedisCli>& client, std::size_t index)
    {
        if (index < slots.size() && slots[index].client == client) {
            slots[index].alive = false;
        }
    }
};

/**
 * 测试探针只保存池状态和选项，消费时才尝试借连接。
 */
bbt_co_async(result<CoRedisPool::Borrow>) PoolTestAccess::Take(CoRedisPool& pool, const CallOptions& options)
{
    return bbt_co_bind([state = pool.state_, options] { return bbt_co_await CoRedisPool::Acquire(state, options); });
}

std::size_t PoolTestAccess::Queued(const CoRedisPool& pool)
{
    std::lock_guard<std::mutex> lock(pool.state_->mutex);
    return pool.state_->waiters.size();
}

void PoolTestAccess::SetWaitHook(CoRedisPool& pool, std::function<void(int)> hook)
{
    pool.state_->wait_hook = std::move(hook);
}

CoRedisPool::Borrow::Borrow(
    std::shared_ptr<State> state,
    std::shared_ptr<CoRedisCli> client,
    std::size_t index,
    std::uint64_t borrower) :
    client(std::move(client)),
    state_(std::move(state)),
    index_(index),
    borrower_(borrower)
{
}

CoRedisPool::Borrow& CoRedisPool::Borrow::operator=(Borrow&& other) noexcept
{
    if (this == &other) {
        return *this;
    }
    GiveBack();
    client = std::move(other.client);
    state_ = std::move(other.state_);
    index_ = other.index_;
    borrower_ = other.borrower_;
    finished_ = other.finished_;
    other.finished_ = true;
    other.index_ = 0;
    other.borrower_ = 0;
    return *this;
}

/**
 * RAII 归还：无论命令成败，离开作用域即交还 State 的锁内 handoff/回队逻辑；
 * Retire 已置 finished_ 时本析构为空操作。
 */
CoRedisPool::Borrow::~Borrow()
{
    GiveBack();
}

/**
 * 归还：交给 State 的锁内 handoff/回队逻辑；封口或 slot 已替换时连接被丢弃
 * 并在锁外物理关闭。借出方协程 id 从登记集合中移除。
 */
void CoRedisPool::Borrow::GiveBack(bool force_retire, RedisSession::Lease* session)
{
    if (finished_ || !client) {
        return;
    }
    finished_ = true;
    const bool retired = force_retire || !client->StreamHealthy();
    if (retired) {
        (void)client->Close();
    }
    auto requeued = State::RequeueResult::Discarded;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        if (retired) {
            state_->RetireLocked(client, index_);
        } else {
            requeued = state_->RequeueLocked(client, index_);
        }
        if (requeued != State::RequeueResult::Handed) {
            state_->SettleBorrowLocked();
        }
        if (borrower_ != 0) {
            if (const auto it = state_->borrowers.find(borrower_); it != state_->borrowers.end()) {
                if (--it->second == 0) {
                    state_->borrowers.erase(it);
                }
            }
        }
        if (session) {
            CoRedisCli::PublishPoolSessionSettlement(*session, retired);
        }
    }
    if (!retired && requeued == State::RequeueResult::Discarded) {
        (void)client->Close();
    }
    client.reset();
}

/**
 * 命令失败：关闭连接并退役归属 slot，不归还；等待显式 Connect 修复。
 */
void CoRedisPool::Borrow::Retire()
{
    GiveBack(true);
}

CoRedisPool::CoRedisPool(std::shared_ptr<State> state) noexcept :
    state_(std::move(state))
{
}

CoRedisPool::~CoRedisPool() noexcept
{
    (void)Close();
}

result<std::shared_ptr<CoRedisPool>> CoRedisPool::Create(
    std::shared_ptr<net::ISource> source,
    net::Address address,
    PoolOptions options)
{
    if (!source || !address.Valid()
        || (address.Family() != net::AddressFamily::IPv4 && address.Family() != net::AddressFamily::IPv6)) {
        return result<std::shared_ptr<CoRedisPool>>::err(
            MakeError(ErrorCode::InvalidArgument, "redis pool: source and IP address required"));
    }
    if (options.connections == 0) {
        return result<std::shared_ptr<CoRedisPool>>::err(
            MakeError(ErrorCode::InvalidArgument, "redis pool: connections must be greater than zero"));
    }
    if (options.sentinel) {
        if (options.sentinel->addresses.empty() || options.sentinel->master_name.empty()) {
            return result<std::shared_ptr<CoRedisPool>>::err(
                MakeError(ErrorCode::InvalidArgument, "redis pool: Sentinel addresses and master name required"));
        }
        for (const auto& sentinel : options.sentinel->addresses) {
            if (!sentinel.Valid()
                || (sentinel.Family() != net::AddressFamily::IPv4 && sentinel.Family() != net::AddressFamily::IPv6)) {
                return result<std::shared_ptr<CoRedisPool>>::err(
                    MakeError(ErrorCode::InvalidArgument, "redis pool: Sentinel address must be IPv4 or IPv6"));
            }
        }
    }
    auto state = std::make_shared<State>(std::move(source), std::move(address), options);
    return result<std::shared_ptr<CoRedisPool>>::ok(std::shared_ptr<CoRedisPool>(new CoRedisPool(std::move(state))));
}

/**
 * Connect 执行体：幂等/修复判定、逐 slot 建连与发布收口全部在此；
 * 挂起恢复后只访问 state 快照，不访问公开句柄。
 */

bbt_co_async(result<void>) CoRedisPool::Connect(const CallOptions& options)
{
    return bbt_co_bind([state = state_, options]() mutable -> result<void> {
        if (bbt::coroutine::GetLocalCoroutineId() == 0) {
            return result<void>::err(ContextError());
        }
        bool need_build = false;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->closed) {
                return result<void>::err(ClosedError());
            }
            if (state->connecting) {
                return result<void>::err(OverloadedError());
            }
            if (state->ready) {

                /**
                 * 幂等：全健康时零动作；有坏 slot 时进入修复，只重建坏 slot。
                 */
                for (const auto& slot : state->slots) {
                    if (!slot.alive) {
                        need_build = true;
                        break;
                    }
                }
                if (!need_build && !state->options.sentinel) {
                    return result<void>::ok();
                }
            } else {
                if (state->slots.empty()) {
                    state->data_dials.resize(state->options.connections);
                    state->slots.resize(state->options.connections);
                }
                need_build = true;
            }
            state->connecting = true;
        }

        /**
         * 逐 slot 建连：新池建全部，修复只建坏 slot。部分失败回滚本次建立的
         * 连接并清 connecting，不发布半就绪状态。
         */
        std::vector<std::shared_ptr<CoRedisCli>> established;

        struct BuildCleanup {
            std::shared_ptr<State> state;
            std::vector<std::shared_ptr<CoRedisCli>>& established;

            ~BuildCleanup()
            {
                for (auto& client : established) {
                    if (client) {
                        (void)client->Close();
                    }
                }
                std::lock_guard<std::mutex> lock(state->mutex);
                state->connecting = false;
                if (state->closed) {
                    state->NotifyReleaseProgressLocked();
                }
            }
        } cleanup{state, established};

        net::Address discovered = state->address;
        bool topology_changed = false;
        std::vector<std::shared_ptr<CoRedisCli>> retired;
        if (state->options.sentinel) {
            auto master = bbt_co_await DiscoverSentinelMaster(
                state->source,
                *state->options.sentinel,
                options,
                [state, deadline = options.deadline](const auto& control) {
                    return state->TrackDial(state->control_dial, control, deadline);
                });
            if (!master) {
                return result<void>::err(std::move(master.error()));
            }
            discovered = std::move(master).value();
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->closed) {
                return result<void>::err(ClosedError());
            }
            topology_changed = discovered.ToString() != state->address.ToString();
            if (topology_changed) {
                retired.reserve(state->slots.size());
                for (auto& slot : state->slots) {
                    if (slot.client) {
                        retired.push_back(std::move(slot.client));
                    }
                    slot.alive = false;
                }
                state->available.clear();
                state->ready = false;
            }
        }

        for (const auto& client : retired) {
            (void)client->Close();
        }

        std::vector<std::size_t> targets;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            for (std::size_t slot_index = 0; slot_index < state->slots.size(); ++slot_index) {
                if (!state->slots[slot_index].alive) {
                    targets.push_back(slot_index);
                }
            }
        }
        established.reserve(targets.size());
        for (const auto index : targets) {

            /**
             * 每条连接（含修复/重建）都用池配置的握手走三参 Create；
             * 握手配置非法或握手失败时下方 rollback 统一归还预算。
             */
            auto created = CoRedisCli::Create(state->source, discovered, state->options.handshake);
            if (!created) {
                return result<void>::err(std::move(created.error()));
            }
            auto client = std::move(created).value();
            if (auto tracked = state->TrackDial(state->data_dials[index], client, options.deadline); !tracked) {
                return result<void>::err(std::move(tracked.error()));
            }
            established.push_back(client);
            auto connected = bbt_co_await client->Connect(options);
            if (!connected) {
                return result<void>::err(std::move(connected.error()));
            }
        }
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->closed) {
                return result<void>::err(ClosedError());
            }
            std::size_t cursor = 0;
            for (const auto target : targets) {
                state->slots[target].client = std::move(established[cursor++]);
                state->slots[target].alive = true;
                if (state->RequeueLocked(state->slots[target].client, target) == State::RequeueResult::Handed) {

                    /**
                     * 修复发布的是新借用责任，不是旧借用的转交。
                     */
                    ++state->borrowed;
                }
            }
            state->ready = true;
            if (topology_changed || state->generation == 0) {
                state->address = std::move(discovered);
                ++state->generation;
            }
        }
        return result<void>::ok();
    });
}

void CoRedisPool::_BeginClose(Error reason) noexcept
{
    const auto state = state_;
    std::deque<std::shared_ptr<State::Waiter>> pending;
    try {
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->closed) {
                return;
            }

            /**
             * 与接纳/借还/发布共用短锁的线性化点。
             */
            state->closed = true;
            state->ready = false;
            if (!state->close_reason) {
                state->close_reason = std::move(reason);
            }
            pending.swap(state->waiters);
            state->available.clear();
            for (auto& waiter : pending) {
                waiter->in_queue = false;
            }
            state->NotifyGracefulReadyLocked();
        }
    } catch (...) {
        return;
    }
    for (auto& waiter : pending) {
        waiter->gate->Notify();
    }
}

void CoRedisPool::_CloseConnections() noexcept
{
    const auto state = state_;
    std::deque<std::shared_ptr<State::Waiter>> pending;
    std::vector<State::Slot> slots;
    try {
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->immediate = true;
            if (!state->close_reason) {
                state->close_reason = MakeError(ErrorCode::Closed, "redis pool: closed by owner");
            }
            if (!state->closed) {
                state->closed = true;
                state->ready = false;
                state->available.clear();
            }
            pending.swap(state->waiters);
            for (auto& waiter : pending) {
                waiter->in_queue = false;
            }

            /**
             * 含在借连接：本函数是物理关闭面
             */
            slots.swap(state->slots);
            state->NotifyGracefulReadyLocked();
            state->NotifyReleaseProgressLocked();
        }
    } catch (...) {

        /**
         * noexcept 契约：封口位已先行写定；关闭失败不可放大为 terminate。
         */
        return;
    }

    /**
     * 锁外封口各 client 并唤醒全部等待者；等待者恢复后在锁内看到 closed。
     */
    state->CloseTrackedDials();
    for (auto& waiter : pending) {
        waiter->gate->Notify();
    }
}

result<void> CoRedisPool::Close(const CloseOptions& options)
{
    const auto state = state_;
    if (const auto valid = bbt::infra::detail::ValidateCloseOptions(options); !valid) {
        return result<void>::err(valid.error());
    }
    const bool waits = options.mode == CloseMode::Graceful || options.wait_release;
    if (waits && !bbt::coroutine::IsInCoroutineContext()) {
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "redis pool: Close requires coroutine context"));
    }
    const auto self = bbt::coroutine::GetLocalCoroutineId();
    {
        std::lock_guard<std::mutex> lock(state->mutex);

        /**
         * 自等待拒绝先于任何封口副作用：借出连接/执行命令的协程不能等自己归还。
         */
        if (waits && state->borrowers.find(self) != state->borrowers.end()) {
            return result<void>::err(
                MakeError(ErrorCode::InvalidContext, "redis pool: Close rejected from a borrowed connection"));
        }
    }
    const auto reason = bbt::infra::detail::SettleCloseError(options.reason, "redis pool: closed by owner");
    if (options.mode == CloseMode::Immediate) {
        _BeginClose(reason);
        _CloseConnections();
        return bbt::infra::detail::FinishCloseWithRelease(
            options, [state](bbt::coroutine::Deadline deadline) { return WaitStoppedOn(state, deadline); });
    }
    _BeginClose(reason);
    using bbt::coroutine::WaitStatus;
    {
        std::unique_lock<std::mutex> lock(state->mutex);
        if (state->borrowed != 0 && !state->immediate) {
            lock.unlock();
            switch (state->graceful_ready.Wait({options.deadline})) {
            case WaitStatus::Completed:
            case WaitStatus::TimedOut:
                break;
            case WaitStatus::Cancelled:
                return result<void>::err(MakeError(ErrorCode::Cancelled, "redis pool: close wait cancelled"));
            case WaitStatus::InvalidContext:
                return result<void>::err(ContextError());
            default:
                return result<void>::err(
                    MakeError(ErrorCode::RuntimeUnavailable, "redis pool: close wait unavailable"));
            }
            lock.lock();
        }
        if (state->borrowed != 0) {
            if (state->immediate) {
                return result<void>::err(*state->close_reason);
            }
            return result<void>::err(
                MakeError(ErrorCode::TimedOut, "redis pool: graceful close deadline expired; borrow retained"));
        }
    }
    /**
     * 已借出责任归零：关闭池内剩余连接。
     */
    std::vector<State::Slot> slots;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        slots.swap(state->slots);
        state->NotifyReleaseProgressLocked();
    }
    state->CloseTrackedDials();
    return bbt::infra::detail::FinishCloseWithRelease(
        options, [state](bbt::coroutine::Deadline deadline) { return WaitStoppedOn(state, deadline); });
}

bbt_co_async(result<void>) CoRedisPool::_WaitReleased(bbt::coroutine::Deadline deadline)
{
    const auto state = state_;
    bbt_co_return WaitStoppedOn(state, deadline);
}

result<void> CoRedisPool::WaitStoppedOn(const std::shared_ptr<State>& state, bbt::coroutine::Deadline deadline)
{
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidContext, "redis pool: WaitStopped requires coroutine context"));
    }
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (!state->closed) {
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "redis pool: close before WaitStopped"));
        }
        if (state->borrowers.count(bbt::coroutine::GetLocalCoroutineId()) != 0) {
            return result<void>::err(MakeError(ErrorCode::InvalidContext, "redis pool: cannot wait for own borrow"));
        }
    }
    for (;;) {
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->slots.empty() && state->borrowed == 0 && !state->connecting
                && (!state->control_dial || state->control_dial->Released())
                && std::all_of(state->data_dials.begin(), state->data_dials.end(), [](const auto& client) {
                       return !client || client->Released();
                   })) {
                return result<void>::ok();
            }
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return result<void>::err(MakeError(ErrorCode::TimedOut, "redis pool: physical stop deadline expired"));
        }

        /**
         * Engine 不向池发布 fd 退役回执；局部进展通知不能替代分片复查。
         */
        auto waited =
            bbt::infra::detail::WaitCloseSlice(state->release_progress, bbt::infra::detail::NextCloseSlice(deadline));
        if (!waited) {
            return result<void>::err(waited.error());
        }
    }
}

bool CoRedisPool::IsClosed() const noexcept
{
    const auto state = state_;
    std::lock_guard<std::mutex> lock(state->mutex);
    return state->closed;
}

std::uint64_t CoRedisPool::Generation() const noexcept
{
    const auto state = state_;
    std::lock_guard<std::mutex> lock(state->mutex);
    return state->generation;
}

net::Address CoRedisPool::DataAddress() const
{
    const auto state = state_;
    std::lock_guard<std::mutex> lock(state->mutex);
    return state->address;
}

bbt_co_async(result<RedisSession>) CoRedisPool::AcquireSession(const CallOptions& options)
{
    return bbt_co_bind([state = state_, options]() -> result<RedisSession> {
        auto acquired = bbt_co_await Acquire(state, options);
        if (!acquired) {
            return result<RedisSession>::err(std::move(acquired.error()));
        }
        auto borrow = std::make_shared<Borrow>(std::move(acquired).value());
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->closed) {
            return result<RedisSession>::err(ClosedError());
        }
        if (!state->OwnsLiveSlotLocked(borrow->index_, borrow->client)) {
            return result<RedisSession>::err(
                MakeError(ErrorCode::RuntimeUnavailable, "redis pool: borrowed slot retired"));
        }
        return CoRedisCli::LeaseConnection(
            borrow->client->state_, options, [borrow](RedisSession::Lease& lease) { borrow->GiveBack(false, &lease); });
    });
}

/**
 * Acquire 执行体：快路径、有界 FIFO 排队与 handoff/离场结算全部在此；
 * 等待者与借用责任账本只经 state 快照维护，挂起恢复后不触碰公开句柄。
 */

bbt_co_async(result<CoRedisPool::Borrow>)
    CoRedisPool::Acquire(const std::shared_ptr<State>& owner, const CallOptions& call_options)
{
    const auto state = owner;
    const auto options = call_options;
    if (bbt::coroutine::GetLocalCoroutineId() == 0) {
        bbt_co_return result<Borrow>::err(ContextError());
    }
    std::shared_ptr<CoRedisCli> taken;
    std::size_t index = 0;
    {
        std::unique_lock<std::mutex> lock(state->mutex);
        if (state->closed) {
            bbt_co_return result<Borrow>::err(ClosedError());
        }
        if (!state->ready) {
            bbt_co_return result<Borrow>::err(MakeError(ErrorCode::RuntimeUnavailable, "redis pool: not connected"));
        }
        if (state->TryTakeLocked(taken, index)) {
            const auto id = bbt::coroutine::GetLocalCoroutineId();
            ++state->borrowers[id];
            auto acquired = result<Borrow>::ok(Borrow(state, std::move(taken), index, id));

            /**
             * 返回包装可能分配失败；Borrow 析构归还时会再取池锁。
             */
            lock.unlock();
            bbt_co_return std::move(acquired);
        }
        if (!state->AdmitLocked()) {
            bbt_co_return result<Borrow>::err(OverloadedError());
        }
    }
    auto waiter = std::make_shared<State::Waiter>();
    waiter->gate = bbt::coroutine::sync::CoWaiter::Create();
    if (!waiter->gate) {
        bbt_co_return result<Borrow>::err(MakeError(ErrorCode::InternalError, "redis pool: waiter allocation failed"));
    }

    /**
     * 所有退出路径（包括登记失败、回调异常）统一出账并归还已交接的槽。
     */
    struct Cleanup {
        std::shared_ptr<State> state;
        std::shared_ptr<State::Waiter> waiter;

        ~Cleanup()
        {
            std::shared_ptr<CoRedisCli> discard;
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                state->DequeueLocked(waiter);
                if (waiter->handed) {
                    auto orphan = std::move(waiter->handed);

                    /**
                     * 只有 Discarded 才在锁外物理关闭
                     */
                    discard = orphan;
                    const auto result = state->RequeueLocked(std::move(orphan), waiter->handed_index);
                    if (result == State::RequeueResult::Handed) {
                        discard.reset();
                    } else {
                        state->SettleBorrowLocked();
                        if (result == State::RequeueResult::Idle) {

                            /**
                             * 已回空闲队列，连接仍由池持有
                             */
                            discard.reset();
                        }
                    }
                }
            }
            if (discard) {
                (void)discard->Close();
            }
        }
    } cleanup{state, waiter};

    bool overloaded = false;
    std::exception_ptr registration_error;
    if (state->wait_hook) {
        state->wait_hook(0);
    }

    /**
     * CoWaiter 已登记后才复查/入队；锁内发布状态后 Notify 不会丢失。
     */
    const auto status = waiter->gate->WaitWithCallback({options.deadline}, [&] {
        try {
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                if (state->closed) {
                    waiter->gate->Notify();
                } else if (state->TryTakeLocked(waiter->handed, waiter->handed_index)) {
                    waiter->gate->Notify();
                } else if (!state->AdmitLocked()) {
                    overloaded = true;
                    waiter->gate->Notify();
                } else {
                    state->waiters.push_back(waiter);
                    waiter->in_queue = true;
                }
            }
            if (state->wait_hook) {
                state->wait_hook(1);
            }
        } catch (...) {

            /**
             * on_registered 在调度器栈执行，异常不能穿过 runtime 回调边界。
             */
            registration_error = std::current_exception();
            waiter->gate->Notify();
        }
        return true;
    });
    if (registration_error) {
        std::rethrow_exception(registration_error);
    }
    if (state->wait_hook) {
        state->wait_hook(2);
    }
    bool closed_now = false;
    bool retired_handoff = false;
    std::shared_ptr<CoRedisCli> discard;
    {
        std::unique_lock<std::mutex> lock(state->mutex);
        state->DequeueLocked(waiter);
        if (state->closed) {
            closed_now = true;
        } else if (overloaded) {

            /**
             * 下面统一返回 Overloaded。
             */
        } else if (
            status == bbt::coroutine::WaitStatus::Completed && waiter->handed
            && state->OwnsLiveSlotLocked(waiter->handed_index, waiter->handed)) {
            const auto id = bbt::coroutine::GetLocalCoroutineId();
            ++state->borrowers[id];
            auto acquired = result<Borrow>::ok(Borrow(state, std::move(waiter->handed), waiter->handed_index, id));
            lock.unlock();
            bbt_co_return std::move(acquired);
        } else if (waiter->handed) {
            retired_handoff = status == bbt::coroutine::WaitStatus::Completed;

            /*
             * 取消/超时归还可用槽；换代时只结算旧借用，不能再派发旧连接。
             */
            auto orphan = std::move(waiter->handed);
            discard = orphan;
            const auto result = state->RequeueLocked(std::move(orphan), waiter->handed_index);
            if (result == State::RequeueResult::Handed) {
                discard.reset();
            } else {
                state->SettleBorrowLocked();
                if (result == State::RequeueResult::Idle) {

                    /**
                     * 已回空闲队列，连接仍由池持有
                     */
                    discard.reset();
                }
            }
        }
    }
    if (discard) {
        (void)discard->Close();
    }
    if (closed_now) {
        bbt_co_return result<Borrow>::err(ClosedError());
    }
    if (overloaded) {
        bbt_co_return result<Borrow>::err(OverloadedError());
    }
    if (retired_handoff) {
        bbt_co_return result<Borrow>::err(MakeError(ErrorCode::RuntimeUnavailable, "redis pool: handed slot retired"));
    }
    if (status == bbt::coroutine::WaitStatus::Cancelled) {
        bbt_co_return result<Borrow>::err(MakeError(ErrorCode::Cancelled, "redis pool: acquire cancelled"));
    }
    if (status == bbt::coroutine::WaitStatus::TimedOut) {
        bbt_co_return result<Borrow>::err(MakeError(ErrorCode::TimedOut, "redis pool: acquire timeout"));
    }
    bbt_co_return result<Borrow>::err(MakeError(ErrorCode::RuntimeUnavailable, "redis pool: wait registration failed"));
}

bbt_co_async(result<void>) CoRedisPool::Ping(const CallOptions& options)
{
    return RunBorrowed<result<void>>(state_, options, [options](CoRedisCli& client) { return client.Ping(options); });
}

bbt_co_async(result<std::optional<std::string>>) CoRedisPool::Get(std::string_view key, const CallOptions& options)
{
    return RunBorrowed<result<std::optional<std::string>>>(
        state_, options, [key = std::string(key), options](CoRedisCli& client) { return client.Get(key, options); });
}

bbt_co_async(result<void>) CoRedisPool::Set(std::string_view key, std::string_view value, const CallOptions& options)
{
    return RunBorrowed<result<void>>(
        state_, options, [key = std::string(key), value = std::string(value), options](CoRedisCli& client) {
            return client.Set(key, value, options);
        });
}

bbt_co_async(result<bool>) CoRedisPool::Set(
    std::string_view key,
    std::string_view value,
    const SetOptions& set_options,
    const CallOptions& options)
{
    return RunBorrowed<result<bool>>(
        state_,
        options,
        [key = std::string(key), value = std::string(value), set_options, options](CoRedisCli& client) {
            return client.Set(key, value, set_options, options);
        });
}

bbt_co_async(result<bool>) CoRedisPool::Exists(std::string_view key, const CallOptions& options)
{
    return RunBorrowed<result<bool>>(
        state_, options, [key = std::string(key), options](CoRedisCli& client) { return client.Exists(key, options); });
}

bbt_co_async(result<std::uint64_t>) CoRedisPool::Delete(std::vector<std::string> keys, const CallOptions& options)
{
    return RunBorrowed<result<std::uint64_t>>(
        state_, options, [keys = std::move(keys), options](CoRedisCli& client) mutable {
            return client.Delete(std::move(keys), options);
        });
}

bbt_co_async(result<bool>)
    CoRedisPool::Expire(std::string_view key, std::chrono::milliseconds ttl, const CallOptions& options)
{
    return RunBorrowed<result<bool>>(state_, options, [key = std::string(key), ttl, options](CoRedisCli& client) {
        return client.Expire(key, ttl, options);
    });
}

bbt_co_async(result<TtlResult>) CoRedisPool::Ttl(std::string_view key, const CallOptions& options)
{
    return RunBorrowed<result<TtlResult>>(
        state_, options, [key = std::string(key), options](CoRedisCli& client) { return client.Ttl(key, options); });
}

bbt_co_async(result<std::int64_t>) CoRedisPool::Incr(std::string_view key, const CallOptions& options)
{
    return RunBorrowed<result<std::int64_t>>(
        state_, options, [key = std::string(key), options](CoRedisCli& client) { return client.Incr(key, options); });
}

bbt_co_async(result<std::int64_t>) CoRedisPool::Decr(std::string_view key, const CallOptions& options)
{
    return RunBorrowed<result<std::int64_t>>(
        state_, options, [key = std::string(key), options](CoRedisCli& client) { return client.Decr(key, options); });
}

bbt_co_async(result<std::int64_t>)
    CoRedisPool::IncrBy(std::string_view key, std::int64_t delta, const CallOptions& options)
{
    return RunBorrowed<result<std::int64_t>>(
        state_, options, [key = std::string(key), delta, options](CoRedisCli& client) {
            return client.IncrBy(key, delta, options);
        });
}

bbt_co_async(result<std::int64_t>)
    CoRedisPool::DecrBy(std::string_view key, std::int64_t delta, const CallOptions& options)
{
    return RunBorrowed<result<std::int64_t>>(
        state_, options, [key = std::string(key), delta, options](CoRedisCli& client) {
            return client.DecrBy(key, delta, options);
        });
}

bbt_co_async(result<bool>)
    CoRedisPool::HSet(std::string_view key, std::string_view field, std::string_view value, const CallOptions& options)
{
    return RunBorrowed<result<bool>>(
        state_,
        options,
        [key = std::string(key), field = std::string(field), value = std::string(value), options](CoRedisCli& client) {
            return client.HSet(key, field, value, options);
        });
}

bbt_co_async(result<std::optional<std::string>>)
    CoRedisPool::HGet(std::string_view key, std::string_view field, const CallOptions& options)
{
    return RunBorrowed<result<std::optional<std::string>>>(
        state_, options, [key = std::string(key), field = std::string(field), options](CoRedisCli& client) {
            return client.HGet(key, field, options);
        });
}

bbt_co_async(result<std::uint64_t>)
    CoRedisPool::HDel(std::string_view key, std::vector<std::string> fields, const CallOptions& options)
{
    return RunBorrowed<result<std::uint64_t>>(
        state_, options, [key = std::string(key), fields = std::move(fields), options](CoRedisCli& client) mutable {
            return client.HDel(key, std::move(fields), options);
        });
}

bbt_co_async(result<bool>)
    CoRedisPool::HExists(std::string_view key, std::string_view field, const CallOptions& options)
{
    return RunBorrowed<result<bool>>(
        state_, options, [key = std::string(key), field = std::string(field), options](CoRedisCli& client) {
            return client.HExists(key, field, options);
        });
}

bbt_co_async(result<HashEntries>) CoRedisPool::HGetAll(std::string_view key, const CallOptions& options)
{
    return RunBorrowed<result<HashEntries>>(state_, options, [key = std::string(key), options](CoRedisCli& client) {
        return client.HGetAll(key, options);
    });
}

// clang-format off
}
// clang-format on