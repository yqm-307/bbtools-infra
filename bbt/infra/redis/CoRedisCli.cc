#include <bbt/infra/redis/CoRedisCli.hpp>
#include <algorithm>
#include <chrono>
#include <deque>
#include <limits>
#include <mutex>
#include <set>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <hiredis/hiredis.h>

#include <bbt/infra/NetError.hpp>
#include <bbt/infra/detail/CloseWait.hpp>
#include <bbt/infra/detail/DialAccess.hpp>
#include <bbt/infra/net/TlsSource.hpp>
#include "detail/RedisDetail.hpp"

namespace bbt::infra::redis {
namespace {
using Reader = std::unique_ptr<redisReader, decltype(&redisReaderFree)>;
using Reply = std::unique_ptr<redisReply, decltype(&freeReplyObject)>;

Error ClosedError()
{
    return MakeError(ErrorCode::Closed, "redis: client closed");
}

Error BusyError()
{
    return MakeError(ErrorCode::Overloaded, "redis: operation already active");
}

Error ContextError()
{
    return MakeError(ErrorCode::InvalidContext, "redis: coroutine context required");
}

Error ProtocolError()
{
    auto error = MakeError(ErrorCode::ProtocolError, "redis: unexpected Redis reply");
    error.backend_category = "hiredis";
    error.backend_code = REDIS_ERR_PROTOCOL;
    return error;
}

const char* CauseName(ErrorCode code)
{
    switch (code) {
    case ErrorCode::Closed:
        return "Closed";
    case ErrorCode::TimedOut:
        return "TimedOut";
    case ErrorCode::Cancelled:
        return "Cancelled";
    case ErrorCode::InvalidContext:
        return "InvalidContext";
    case ErrorCode::RuntimeUnavailable:
        return "RuntimeUnavailable";
    case ErrorCode::Overloaded:
        return "Overloaded";
    case ErrorCode::TransportError:
        return "TransportError";
    default:
        return "InternalError";
    }
}

/**
 * 底层分类交给公共桥 NetToError；closed/runtime_unavailable 是 Redis
 * 客户端自身封口及未接纳的建连失败，由调用方补充分类。
 */
Error NetError(std::error_code code, bool closed, bool runtime_unavailable = false)
{
    auto error = NetToError(code, "redis net: " + code.message());

    /**
     * 优先级：Closed（含 NetErrc::Closed，桥已给）> RuntimeUnavailable。
     */
    if (closed) {
        error.code = ErrorCode::Closed;
    } else if (runtime_unavailable && error.code != ErrorCode::Closed) {
        error.code = ErrorCode::RuntimeUnavailable;
    }
    return error;
}

Error UnknownOutcome(Error cause)
{
    cause.details.emplace_back("cause", CauseName(cause.code));
    cause.code = ErrorCode::OutcomeUnknown;
    return cause;
}

/**
 * ExpectedReply 判定「回复形态是否属于该命令」。set_nil_ok 只用于带选项
 * 的 SET：NX/XX 条件不满足时服务端回 nil，是合法终态而非协议错误。
 */
bool ExpectedReply(const std::string& command, const RespValue& reply, bool set_nil_ok)
{
    if (command == "PING") {
        return reply.GetType() == RespValue::Type::Status && reply.GetText() == "PONG";
    }
    if (command == "SET") {
        if (reply.GetType() == RespValue::Type::Status && reply.GetText() == "OK") {
            return true;
        }
        return set_nil_ok && reply.GetType() == RespValue::Type::Nil;
    }
    if (command == "GET" || command == "HGET") {
        return reply.GetType() == RespValue::Type::Bulk || reply.GetType() == RespValue::Type::Nil;
    }
    if (command == "EXISTS" || command == "HEXISTS" || command == "PEXPIRE" || command == "HSET") {
        return reply.GetType() == RespValue::Type::Integer && (reply.GetInteger() == 0 || reply.GetInteger() == 1);
    }
    if (command == "DEL" || command == "HDEL") {
        return reply.GetType() == RespValue::Type::Integer && reply.GetInteger() >= 0;
    }
    if (command == "PTTL") {
        return reply.GetType() == RespValue::Type::Integer && reply.GetInteger() >= -2;
    }
    if (command == "INCR" || command == "DECR" || command == "INCRBY" || command == "DECRBY") {
        return reply.GetType() == RespValue::Type::Integer;
    }

    if (command == "HGETALL") {
        if (reply.GetType() != RespValue::Type::Array && reply.GetType() != RespValue::Type::Map) {
            return false;
        }
        const auto& elements = reply.GetElements();
        const auto is_field_or_value = [](const RespValue& element) {
            const auto type = element.GetType();
            return type == RespValue::Type::Bulk || type == RespValue::Type::Status || type == RespValue::Type::Integer;
        };
        return elements.size() % 2 == 0 && std::all_of(elements.begin(), elements.end(), is_field_or_value);
    }
    if (command == "AUTH" || command == "SELECT") {
        return reply.GetType() == RespValue::Type::Status && reply.GetText() == "OK";
    }
    return false;
}

// clang-format off
}
// clang-format on

namespace {

enum class TransactionCommand { Other, Watch, Unwatch, Multi, Exec, Discard, Reset };
enum class TransactionPhase { Clean, Watching, Queuing };

bool CommandEquals(std::string_view name, std::string_view expected)
{
    return std::equal(name.begin(), name.end(), expected.begin(), expected.end(), [](char actual, char upper) {
        return (actual >= 'a' && actual <= 'z' ? actual - 'a' + 'A' : actual) == upper;
    });
}

enum class CommandEffect { Ordinary, ChangesContext, BreaksFraming };

CommandEffect ClassifyCommand(const std::vector<std::string>& args, RedisProtocol protocol)
{
    const auto& command = args.front();
    const auto is = [&](std::string_view name) {
        return CommandEquals(command, name);
    };
    const auto sub = [&](std::string_view name) {
        return args.size() > 1 && CommandEquals(args[1], name);
    };
    if (command.find('\0') != std::string::npos
        || (args.size() > 1 && (is("CLIENT") || is("SCRIPT")) && args[1].find('\0') != std::string::npos)) {
        return CommandEffect::BreaksFraming;
    }
    if (is("HELLO") && args.size() > 1) {
        if (args[1] != (protocol == RedisProtocol::Resp3 ? "3" : "2")) {
            return CommandEffect::BreaksFraming;
        }
        return args.size() > 2 ? CommandEffect::ChangesContext : CommandEffect::Ordinary;
    }
    if ((protocol == RedisProtocol::Resp3 && is("RESET")) || (is("CLIENT") && sub("REPLY"))
        || (is("SCRIPT") && sub("DEBUG"))) {
        return CommandEffect::BreaksFraming;
    }
    constexpr std::string_view framing[] = {
        "SUBSCRIBE",
        "UNSUBSCRIBE",
        "PSUBSCRIBE",
        "PUNSUBSCRIBE",
        "SSUBSCRIBE",
        "SUNSUBSCRIBE",
        "MONITOR",
        "SYNC",
        "PSYNC",
        "REPLCONF",
        "QUIT",
        "SHUTDOWN"};
    if (std::any_of(std::begin(framing), std::end(framing), is)) {
        return CommandEffect::BreaksFraming;
    }
    constexpr std::string_view context[] = {"AUTH", "SELECT", "RESET", "ASKING", "READONLY", "READWRITE"};
    constexpr std::string_view client_context[] = {"SETNAME", "SETINFO", "TRACKING", "CACHING", "NO-EVICT", "NO-TOUCH"};
    if (std::any_of(std::begin(context), std::end(context), is)
        || (is("CLIENT") && std::any_of(std::begin(client_context), std::end(client_context), sub))) {
        return CommandEffect::ChangesContext;
    }
    return CommandEffect::Ordinary;
}

const RespValue& WithoutAttributes(const RespValue& reply)
{
    auto* value = &reply;
    while (value->GetType() == RespValue::Type::Attribute) {
        value = &value->GetAttributedValue();
    }
    return *value;
}

bool IsErrorReply(const RespValue& reply)
{
    return reply.GetType() == RespValue::Type::Error || reply.GetType() == RespValue::Type::BlobError;
}

bool ConfirmsResp3(RespValue& reply)
{
    const auto& value = WithoutAttributes(reply);
    if (value.GetType() != RespValue::Type::Map) {
        return false;
    }
    const auto& elements = value.GetElements();
    bool found = false;
    for (std::size_t i = 0; i < elements.size(); i += 2) {
        const auto& key = WithoutAttributes(elements[i]);
        if ((key.GetType() == RespValue::Type::Bulk || key.GetType() == RespValue::Type::Status)
            && key.GetText() == "proto") {
            const auto& version = WithoutAttributes(elements[i + 1]);
            if (found || version.GetType() != RespValue::Type::Integer || version.GetInteger() != 3) {
                return false;
            }
            found = true;
        }
    }
    return found;
}

TransactionCommand ClassifyTransactionCommand(std::string_view name)
{
    constexpr std::pair<std::string_view, TransactionCommand> controls[] = {
        {"WATCH", TransactionCommand::Watch},
        {"UNWATCH", TransactionCommand::Unwatch},
        {"MULTI", TransactionCommand::Multi},
        {"EXEC", TransactionCommand::Exec},
        {"DISCARD", TransactionCommand::Discard},
        {"RESET", TransactionCommand::Reset}};
    for (const auto& [text, command] : controls) {
        if (CommandEquals(name, text)) {
            return command;
        }
    }
    return TransactionCommand::Other;
}

bool IsStatus(const RespValue& reply, std::string_view text)
{
    return reply.GetType() == RespValue::Type::Status && reply.GetText() == text;
}

bool EndsTransaction(TransactionCommand command, const RespValue& reply)
{
    using Type = RespValue::Type;
    if (command == TransactionCommand::Exec) {
        return reply.GetType() == Type::Array || reply.GetType() == Type::Nil
               || (IsErrorReply(reply) && reply.GetText().compare(0, 10, "EXECABORT ") == 0);
    }
    return (command == TransactionCommand::Discard && IsStatus(reply, "OK"))
           || (command == TransactionCommand::Reset && IsStatus(reply, "RESET"));
}

std::size_t PushCost(const RespValue& value)
{
    using Type = RespValue::Type;
    std::size_t cost = sizeof(RespValue);
    switch (value.GetType()) {
    case Type::Attribute:
    case Type::Push:
    case Type::Array:
    case Type::Map:
    case Type::Set:
        for (const auto& element : value.GetElements()) {
            cost += PushCost(element);
        }
        return cost;
    case Type::Status:
    case Type::Bulk:
    case Type::Error:
    case Type::BlobError:
    case Type::BigNumber:
        return cost + value.GetText().size();
    case Type::Double:
        return cost + value.GetDoubleText().size();
    case Type::VerbatimString:
        return cost + value.GetVerbatimFormat().size() + value.GetVerbatimText().size();
    default:
        return cost;
    }
}

struct PushQueue {
    static constexpr std::size_t kMaxFrames = 64;
    static constexpr std::size_t kMaxCost = 32 * 1024 * 1024;
    std::deque<std::pair<RespValue, std::size_t>> frames;
    std::size_t cost{0};

    bool Enqueue(RespValue value)
    {
        const auto size = PushCost(value);
        if (frames.size() == kMaxFrames || size > kMaxCost - cost) {
            return false;
        }
        frames.emplace_back(std::move(value), size);
        cost += size;
        return true;
    }

    RespValue Pop()
    {
        auto [value, size] = std::move(frames.front());
        frames.pop_front();
        cost -= size;
        return value;
    }

    void Clear()
    {
        frames.clear();
        cost = 0;
    }
};

std::string_view PushText(const RespValue& value)
{
    const auto& leaf = WithoutAttributes(value);
    return leaf.GetType() == RespValue::Type::Bulk || leaf.GetType() == RespValue::Type::Status
               ? std::string_view(leaf.GetText())
               : std::string_view{};
}

bool IsSubscriptionAck(std::string_view kind)
{
    return kind == "subscribe" || kind == "unsubscribe" || kind == "psubscribe" || kind == "punsubscribe"
           || kind == "ssubscribe" || kind == "sunsubscribe";
}

struct SubscriptionAcks {
    std::set<std::string, std::less<>> remaining;
    const bool subscribing;
    std::size_t accepted{0};

    bool Accept(std::string_view kind, const RespValue::Elements& elements)
    {
        if (kind != (subscribing ? "subscribe" : "unsubscribe") || elements.size() != 3 || remaining.empty()) {
            return false;
        }
        const auto& topic = WithoutAttributes(elements[1]);
        const auto& count = WithoutAttributes(elements[2]);
        if ((topic.GetType() != RespValue::Type::Bulk && topic.GetType() != RespValue::Type::Status)
            || count.GetType() != RespValue::Type::Integer
            || count.GetInteger() != static_cast<std::int64_t>(subscribing ? accepted + 1 : remaining.size() - 1)) {
            return false;
        }
        const auto found = remaining.find(topic.GetText());
        if (found == remaining.end()) {
            return false;
        }
        remaining.erase(found);
        ++accepted;
        return true;
    }
};

// clang-format off
}
// clang-format on

struct RedisTransaction::State {
    const std::shared_ptr<RedisSession::Lease> lease;
};

struct RedisSession::Lease {
    const std::shared_ptr<CoRedisCli::State> owner;
    CoRedisCli::SessionRelease release_slot;
    State status{State::Leased};
    std::weak_ptr<RedisTransaction::State> transaction;
    TransactionPhase transaction_phase{TransactionPhase::Clean};
    bool context_changed{false};
    std::vector<std::string> subscriptions;
    PushQueue pushes;
    std::optional<Error> push_error;
    bool unsubscribed{false};
    bbt::coroutine::detail::CoroutineId executor{0};
    std::optional<Error> close_reason;
    bool immediate{false};
    bbt::coroutine::sync::CoSignal settled;

    Lease(std::shared_ptr<CoRedisCli::State> client, CoRedisCli::SessionRelease release) :
        owner(std::move(client)),
        release_slot(std::move(release))
    {
    }

    void PublishSettlement(bool retired) noexcept
    {
        status = retired ? State::Retired : State::Released;
        settled.Notify();
    }
};

struct CoRedisCli::State {
    using Lease = RedisSession::Lease;
    using LeaseState = RedisSession::State;

    /*
     * mutex 保护接纳/发布/封口；活动操作独占 reader，Close 在 busy 时不能释放它。
     * 这一个位置同时串行化 Connect 与五个命令，锁永不跨 Connect/Write/Read。
     */
    std::mutex mutex;
    const std::shared_ptr<net::ISource> source;
    const net::Address address;
    const RedisHandshake handshake;
    const std::error_code tls_configuration_error;
    std::shared_ptr<net::IConnection> connection;
    std::shared_ptr<net::IConnection> tls_handshake_transport;
    Reader reader{redisReaderCreate(), &redisReaderFree};
    std::optional<redis_detail::Resp3Reader> resp3;
    PushQueue unleased_pushes;

    /* 未交付的拨号由来源持有额度；交付后通过连接状态观察回收。 */
    net::PhysicalDialBudget dials;

    std::shared_ptr<net::IConnection> tracked_connection;
    const bbt::coroutine::sync::CoWaiter::SPtr release_progress = bbt::coroutine::sync::CoWaiter::Create();
    std::optional<Error> close_reason;
    bool closed{false};
    bool busy{false};
    bool broken{false};
    std::weak_ptr<Lease> session;

    State(
        std::shared_ptr<net::ISource> target,
        net::Address endpoint,
        RedisHandshake shake,
        std::error_code tls_error) :
        source(std::move(target)),
        address(std::move(endpoint)),
        handshake(std::move(shake)),
        tls_configuration_error(tls_error)
    {
    }

    struct Active {
        State& state;
        std::shared_ptr<Lease> lease{};

        ~Active()
        {
            std::unique_lock<std::mutex> lock(state.mutex);
            state.busy = false;
            if (state.closed || state.broken) {
                state.ResetStream();
            }
            if (lease) {
                lease->executor = 0;
                if (state.closed || state.broken || lease->status == LeaseState::Closing) {
                    state.SettleLease(lock, lease);
                } else {
                    lease->status = LeaseState::Leased;
                }
            }
        }
    };

    bool PhysicalReleasedLocked() const
    {
        return dials.Empty() && (!tracked_connection || tracked_connection->IsReleased());
    }

    void CloseConnectionLocked()
    {
        if (connection) {
            (void)connection->Close();
        }
        if (tls_handshake_transport) {
            (void)tls_handshake_transport->Close();
        }
    }

    void SettleLease(std::unique_lock<std::mutex>& lock, const std::shared_ptr<Lease>& lease)
    {
        const bool retire = closed || broken || !connection || connection->IsClosed()
                            || lease->transaction_phase != TransactionPhase::Clean || !lease->subscriptions.empty()
                            || (lease->release_slot && lease->context_changed) || (resp3 && resp3->HasPending());
        if (retire && !closed && !broken) {
            RetireStreamLocked();
        }
        if (retire || !lease->unsubscribed) {
            lease->pushes.Clear();
        }
        lease->subscriptions.clear();
        lease->status = LeaseState::Closing;
        session.reset();
        auto release_slot = std::move(lease->release_slot);
        if (release_slot) {
            lock.unlock();
            release_slot(*lease);
        } else {
            lease->PublishSettlement(retire);
        }
    }

    void CloseLease(std::unique_lock<std::mutex>& lock, const std::shared_ptr<Lease>& lease, bool immediate)
    {
        if (session.lock() != lease) {
            return;
        }
        lease->status = LeaseState::Closing;
        if (!busy) {
            SettleLease(lock, lease);
        } else if (immediate && !lease->immediate) {
            lease->immediate = true;
            broken = true;
            CloseConnectionLocked();
        }
    }

    void RetireStreamLocked()
    {
        broken = true;
        CloseConnectionLocked();
        connection = {};
        ResetStream();
    }

    void ResetStream()
    {
        reader.reset();
        resp3.reset();
        unleased_pushes.Clear();
    }

    void ApplyTransactionReply(Lease& lease, TransactionCommand command, const RespValue& reply)
    {
        if (command == TransactionCommand::Other) {
            return;
        }
        std::lock_guard<std::mutex> lock(mutex);
        if (EndsTransaction(command, reply)) {
            lease.transaction_phase = TransactionPhase::Clean;
            lease.transaction.reset();
        } else if (command == TransactionCommand::Multi && IsStatus(reply, "OK")) {
            lease.transaction_phase = TransactionPhase::Queuing;
        } else if (command == TransactionCommand::Watch && IsStatus(reply, "OK")) {
            lease.transaction_phase = TransactionPhase::Watching;
        } else if (
            command == TransactionCommand::Unwatch && IsStatus(reply, "OK")
            && lease.transaction_phase == TransactionPhase::Watching) {
            lease.transaction_phase = TransactionPhase::Clean;
        }
    }

    void NoteContextChange(Lease& lease)
    {
        std::lock_guard<std::mutex> lock(mutex);

        /**
         * QUEUED 和完整错误回复都不能证明握手基线未变。
         */
        lease.context_changed = true;
    }

    Error SettleCommandError(Error cause, RequestPhase phase, std::size_t sent = 0)
    {
        cause.request_phase = phase;
        cause.transferred_bytes = sent;
        if (cause.code == ErrorCode::ProtocolError || cause.code == ErrorCode::TransportError
            || cause.code == ErrorCode::Closed || phase == RequestPhase::Writing
            || phase == RequestPhase::RequestCommitted) {
            std::lock_guard<std::mutex> lock(mutex);
            RetireStreamLocked();
        }
        if (phase == RequestPhase::RequestCommitted && cause.code != ErrorCode::ProtocolError) {
            return UnknownOutcome(std::move(cause));
        }
        return cause;
    }

    Error CommandNetError(std::error_code error)
    {
        bool sealed;
        {
            std::lock_guard<std::mutex> lock(mutex);
            const auto lease = session.lock();
            sealed = closed || (lease && lease->immediate);
        }
        return NetError(error, sealed);
    }

    bbt_co_async(result<void>) Connect(CallOptions options)
    {
        if (bbt::coroutine::GetLocalCoroutineId() == 0) {
            bbt_co_return result<void>::err(ContextError());
        }
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (closed) {
                bbt_co_return result<void>::err(ClosedError());
            }

            /**
         * 已健康连接的幂等 Connect 不触碰 reader，也不占活动位置。
         */
            if (!session.expired()) {
                bbt_co_return result<void>::err(BusyError());
            }
            if (!broken && connection && !connection->IsClosed()) {
                bbt_co_return result<void>::ok();
            }
            if (busy) {
                bbt_co_return result<void>::err(BusyError());
            }
            if (tls_configuration_error) {
                auto error = NetError(tls_configuration_error, false);
                error.request_phase = RequestPhase::NotStarted;
                bbt_co_return result<void>::err(std::move(error));
            }
            busy = true;
            if (connection) {
                RetireStreamLocked();
            }
        }
        Active active{*this};
        for (;;) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (closed) {
                    bbt_co_return result<void>::err(ClosedError());
                }
                if (PhysicalReleasedLocked()) {
                    tracked_connection.reset();
                    break;
                }
            }
            if (std::chrono::steady_clock::now() >= options.deadline) {
                bbt_co_return result<void>::err(MakeError(ErrorCode::TimedOut, "redis: previous dial still retiring"));
            }
            auto waited = bbt::infra::detail::WaitCloseSlice(
                release_progress, bbt::infra::detail::NextCloseSlice(options.deadline));
            if (!waited) {
                bbt_co_return result<void>::err(std::move(waited.error()));
            }
        }
        auto dial = net::DialAccess::Connect(
            *source, address, {options.deadline}, dials, [this](const auto& transport) noexcept {
                std::lock_guard<std::mutex> lock(mutex);
                if (closed) {
                    (void)transport->Close();
                } else {
                    tls_handshake_transport = transport;
                }
            });
        auto dial_error = dial.error;
        auto delivered = std::move(dial.connection);
        auto reservation = std::move(dial.reservation);
        std::shared_ptr<net::IConnection> local;
        {
            std::lock_guard<std::mutex> lock(mutex);

            /**
             * 先发布物理观察句柄，再归还来源交还的额度。
             */
            tracked_connection = delivered;
            broken = broken || bool(tls_handshake_transport) || bool(delivered);
            tls_handshake_transport.reset();
            reservation.Reset();
            if (closed) {
                if (delivered) {
                    (void)delivered->Close();
                }
                auto error = ClosedError();
                error.request_phase = RequestPhase::NotStarted;
                bbt_co_return result<void>::err(std::move(error));
            }
            if (dial_error) {

                /*
                 * A source reports runtime availability without exposing Engine. A running source
                 * may still reject delivery after the post was attempted, which remains Cancelled.
                 */
                const bool unavailable = !source->IsRunning() && dial_error == std::errc::operation_canceled;
                auto error = NetError(dial_error, false, unavailable);
                error.request_phase = RequestPhase::NotStarted;
                bbt_co_return result<void>::err(std::move(error));
            }
            if (!delivered) {
                bbt_co_return result<void>::err(
                    MakeError(ErrorCode::InternalError, "redis: source delivered no connection"));
            }

            /**
         * 只有显式建连成功才恢复流；失败期间不发布任何可用连接。
         */
            if (!reader) {
                reader.reset(redisReaderCreate());
            }
            if (!reader) {
                (void)delivered->Close();
                bbt_co_return result<void>::err(MakeError(ErrorCode::InternalError, "redis: reader allocation failed"));
            }
            connection = std::move(delivered);

            /**
         * 握手全程用锁内快照的本地句柄：Close 可能与握手 I/O 并发，不在
         * 挂起恢复后读写共享成员 connection；句柄共享同一底层状态，
         * Close 对成员的 RequestClose 仍会封掉这条连接的在途 I/O。
         */
            local = connection;
        }

        /**
     * 连接级握手：配置后在每次建连（含显式重连）内按 AUTH 再 SELECT
     * 顺序各等 +OK。仍占本次活动位置与同一绝对 deadline，不流水线；
     * 锁不跨挂起——握手 I/O 在锁外执行。
     * 失败返回原样错误（RemoteError 不回密码），随后标记 broken 使后续
     * 命令按「显式 Connect required」处理；未配置时零动作。
     */
        if (const auto outcome = bbt_co_await RunHandshake(options, local); !outcome) {

            /**
         * 握手失败即退役连接：显式置 broken，后续命令按
         * 「explicit Connect required」处理，client 仍可 Close。
         */
            {
                std::lock_guard<std::mutex> lock(mutex);
                RetireStreamLocked();
            }
            auto error = outcome.error();
            if (error.code == ErrorCode::RemoteError) {
                error.message = "redis: connection handshake rejected";
                error.domain_code = "redis.handshake_rejected";
            }
            bbt_co_return result<void>::err(std::move(error));
        }

        /**
     * 握手成功后的线性化复查：Close 在握手期间胜出时 Connect 不得返回
     * 成功——与 Close 共用同一状态锁的线性化点，退役本次已发布连接。
     */
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (closed) {
                RetireStreamLocked();
                bbt_co_return result<void>::err(ClosedError());
            }
            broken = false;
        }
        bbt_co_return result<void>::ok();
    }

    /**
     * 仅在 Connect 的活动位置内调用；非空结果表示握手失败（错误原样上抛，
     * 随后统一置 broken）。错误消息与 details 不含密码。local 为发布锁内
     * 快照的本地句柄，握手期间不再访问共享成员 connection。
     */

    bbt_co_async(result<void>) RunHandshake(CallOptions options, std::shared_ptr<net::IConnection> local)
    {
        return bbt_co_bind([this, options, local]() -> result<void> {
            if (!handshake.password.empty()) {
                std::vector<std::string> args{"AUTH"};
                if (!handshake.username.empty()) {
                    args.push_back(handshake.username);
                }
                args.push_back(handshake.password);
                auto reply = bbt_co_await RedisRoundtrip(std::move(args), options, false, local);
                if (!reply) {
                    auto error = std::move(reply.error());
                    error.message = "redis: AUTH failed";
                    return result<void>::err(std::move(error));
                }
            }
            if (handshake.protocol == RedisProtocol::Resp3) {
                resp3.emplace();
                auto reply = bbt_co_await RedisRoundtrip(
                    {"HELLO", "3"}, options, false, local, false, nullptr, ConfirmsResp3, nullptr, false);
                if (!reply) {
                    return result<void>::err(std::move(reply.error()));
                }
            }
            if (handshake.database >= 0) {
                auto reply = bbt_co_await RedisRoundtrip(
                    {"SELECT", std::to_string(handshake.database)},
                    options,
                    false,
                    local,
                    true,
                    nullptr,
                    {},
                    nullptr,
                    false);
                if (!reply) {
                    return result<void>::err(std::move(reply.error()));
                }
            }
            return result<void>::ok();
        });
    }

    /**
     * 已接纳的一次命令全量写 + 分帧读一条完整回复：编码、写、读循环、解析
     * 与错误结算集中于此。调用方须占用 busy 并持有本连接 local 句柄。
     * set_nil_ok 见 ExpectedReply：带选项 SET 的 nil 回复是合法终态。
     */
    using Frame = result<std::optional<RespValue>>;

    Frame NextFrame()
    {
        if (resp3) {
            return resp3->Next();
        }
        if (reader->len == reader->pos) {
            return Frame::ok(std::nullopt);
        }
        void* raw = nullptr;
        const auto parsed = redisReaderGetReply(reader.get(), &raw);
        Reply reply(static_cast<redisReply*>(raw), &freeReplyObject);
        if (parsed != REDIS_OK) {
            return Frame::err(
                redis_detail::ClassifyHiredisError(reader->err, reader->errstr, "redis: reply parse failed"));
        }
        if (!reply) {
            return Frame::ok(std::nullopt);
        }
        auto value = redis_detail::DecodeReply(reply.get());
        return value ? Frame::ok(std::move(value.value())) : Frame::err(std::move(value.error()));
    }

    result<void> FeedFrames(const net::Buffer& read_data)
    {
        const auto bytes = read_data.CopyTo();
        if (resp3) {
            resp3->Feed(bytes);
        } else if (redisReaderFeed(reader.get(), bytes.data(), bytes.size()) != REDIS_OK) {
            return result<void>::err(
                redis_detail::ClassifyHiredisError(reader->err, reader->errstr, "redis: reader feed failed"));
        }
        return result<void>::ok();
    }

    result<void> ReadFrames(net::IConnection& stream, const bbt::coroutine::WaitOptions& wait)
    {
        auto [data, error] = stream.CoRead(wait);
        return error ? result<void>::err(CommandNetError(error)) : FeedFrames(data);
    }

    result<bool> RoutePush(RespValue frame, SubscriptionAcks* acks = nullptr)
    {
        const auto& elements = WithoutAttributes(frame).GetElements();
        const auto kind = elements.empty() ? std::string_view{} : PushText(elements.front());
        if (IsSubscriptionAck(kind)) {
            if (!acks || !acks->Accept(kind, elements)) {
                return result<bool>::err(ProtocolError());
            }
            return result<bool>::ok(acks->remaining.empty());
        }

        std::lock_guard<std::mutex> lock(mutex);
        const auto lease = session.lock();
        auto& pushes = lease ? lease->pushes : unleased_pushes;
        if (!pushes.Enqueue(std::move(frame))) {
            auto error = MakeError(ErrorCode::Overloaded, "redis: Push queue limit exceeded");
            if (lease) {
                lease->push_error = error;
            }
            RetireStreamLocked();
            return result<bool>::err(std::move(error));
        }
        return result<bool>::ok(false);
    }

    result<RespValue> ReadCommandReply(
        net::IConnection& stream,
        const CallOptions& options,
        SubscriptionAcks* acks = nullptr)
    {
        const bbt::coroutine::WaitOptions wait{options.deadline};
        for (;;) {
            auto frame = NextFrame();
            if (!frame) {
                return result<RespValue>::err(std::move(frame.error()));
            }
            if (frame.value()) {
                const auto& value = WithoutAttributes(*frame.value());
                if (value.GetType() != RespValue::Type::Push) {
                    if (acks && (acks->accepted != 0 || !IsErrorReply(value))) {
                        return result<RespValue>::err(ProtocolError());
                    }
                    return result<RespValue>::ok(std::move(*frame.value()));
                }
                auto routed = RoutePush(std::move(*frame.value()), acks);
                if (!routed) {
                    return result<RespValue>::err(std::move(routed.error()));
                }
                if (routed.value()) {
                    return result<RespValue>::ok(RespValue{});
                }
            }
            if (std::chrono::steady_clock::now() >= options.deadline) {
                return result<RespValue>::err(MakeError(ErrorCode::TimedOut, "redis: deadline expired before reply"));
            }
            if (!frame.value()) {
                auto read = ReadFrames(stream, wait);
                if (!read) {
                    return result<RespValue>::err(std::move(read.error()));
                }
            }
        }
    }

    result<void> DrainBufferedPushes()
    {
        if (!resp3) {
            return reader->len == reader->pos ? result<void>::ok() : result<void>::err(ProtocolError());
        }
        while (resp3->HasPending()) {
            auto frame = resp3->Next();
            if (!frame) {
                return result<void>::err(std::move(frame.error()));
            }
            if (!frame.value()) {
                break;
            }
            if (WithoutAttributes(*frame.value()).GetType() != RespValue::Type::Push) {
                return result<void>::err(ProtocolError());
            }
            auto routed = RoutePush(std::move(*frame.value()));
            if (!routed) {
                return result<void>::err(std::move(routed.error()));
            }
        }
        return result<void>::ok();
    }

    result<void> BeforeWrite(net::IConnection& stream, const CallOptions& options)
    {

        /**
         * TLS 可能有尚未由 Status 投影的明文，必须实际尝试读取。
         */
        for (;;) {
            if (auto drained = DrainBufferedPushes(); !drained) {
                return drained;
            }
            if (std::chrono::steady_clock::now() >= options.deadline) {
                return result<void>::err(MakeError(ErrorCode::TimedOut, "redis: deadline expired before write"));
            }
            auto [data, error] = stream.TryRead();
            if (error == net::NetErrc::WouldBlock || error == net::NetErrc::Busy) {
                if (!resp3 || !resp3->HasPending()) {
                    return result<void>::ok();
                }
                if (auto read = ReadFrames(stream, {options.deadline}); !read) {
                    return read;
                }
            } else if (error) {
                return result<void>::err(CommandNetError(error));
            } else if (!resp3) {
                return result<void>::err(ProtocolError());
            } else if (auto fed = FeedFrames(data); !fed) {
                return fed;
            }
        }
    }

    bbt_co_async(result<RespValue>) RedisRoundtrip(
        std::vector<std::string> args,
        CallOptions options,
        bool set_nil_ok,
        std::shared_ptr<net::IConnection> local,
        bool typed_reply = true,
        std::size_t* reply_bytes = nullptr,
        RedisSession::ReplyProjector project = {},
        SubscriptionAcks* acks = nullptr,
        bool preserve_reply_on_overflow = true,
        Lease* changing_context = nullptr)
    {
        return bbt_co_bind(
            [this,
             args = std::move(args),
             options,
             set_nil_ok,
             local,
             typed_reply,
             reply_bytes,
             project = std::move(project),
             acks,
             preserve_reply_on_overflow,
             changing_context]() mutable -> result<RespValue> {
                if (auto ready = BeforeWrite(*local, options); !ready) {
                    return result<RespValue>::err(
                        SettleCommandError(std::move(ready.error()), RequestPhase::NotStarted));
                }
                std::vector<const char*> argv;
                std::vector<std::size_t> lengths;
                for (const auto& arg : args) {
                    argv.push_back(arg.data());
                    lengths.push_back(arg.size());
                }
                char* formatted = nullptr;
                const auto size =
                    redisFormatCommandArgv(&formatted, static_cast<int>(argv.size()), argv.data(), lengths.data());
                std::unique_ptr<char, decltype(&redisFreeCommand)> allocation(formatted, &redisFreeCommand);
                if (size < 0 || !formatted) {
                    return result<RespValue>::err(SettleCommandError(
                        MakeError(ErrorCode::InternalError, "redis: command allocation failed"),
                        RequestPhase::NotStarted));
                }
                std::string command(formatted, static_cast<std::size_t>(size));
                const auto command_size = command.size();
                const bbt::coroutine::WaitOptions wait{options.deadline};
                if (std::chrono::steady_clock::now() >= options.deadline) {
                    return result<RespValue>::err(SettleCommandError(
                        MakeError(ErrorCode::TimedOut, "redis: deadline expired before write"),
                        RequestPhase::NotStarted));
                }
                const auto [sent, write_error] = local->CoWrite(std::move(command), wait);
                if (changing_context && sent != 0) {
                    NoteContextChange(*changing_context);
                }
                if (write_error) {
                    auto cause = CommandNetError(write_error);
                    if (sent == 0 && cause.code == ErrorCode::Overloaded) {
                        return result<RespValue>::err(SettleCommandError(std::move(cause), RequestPhase::NotStarted));
                    }
                    const auto phase = sent == command_size ? RequestPhase::RequestCommitted : RequestPhase::Writing;
                    return result<RespValue>::err(SettleCommandError(std::move(cause), phase, sent));
                }

                auto decoded = ReadCommandReply(*local, options, acks);
                if (!decoded) {
                    return result<RespValue>::err(
                        SettleCommandError(std::move(decoded.error()), RequestPhase::RequestCommitted, sent));
                }
                if (auto drained = DrainBufferedPushes(); !drained) {
                    if (acks || !preserve_reply_on_overflow || drained.error().code != ErrorCode::Overloaded) {
                        const auto phase = drained.error().code == ErrorCode::Overloaded
                                               ? RequestPhase::ReplyTerminal
                                               : RequestPhase::RequestCommitted;
                        return result<RespValue>::err(SettleCommandError(std::move(drained.error()), phase, sent));
                    }
                }
                if (typed_reply && resp3) {
                    redis_detail::StripReplyAttributes(decoded.value());
                }
                const auto& value = WithoutAttributes(decoded.value());
                if ((typed_reply || project || acks) && IsErrorReply(value)) {
                    const auto& text = value.GetText();
                    auto error = args[0] == "AUTH"
                                     ? MakeError(ErrorCode::RemoteError, "redis: AUTH rejected")
                                     : MakeError(ErrorCode::RemoteError, "redis: server error reply: " + text);
                    error.domain_code = args[0] == "AUTH" ? "redis.auth_rejected" : text.substr(0, text.find(' '));
                    error.backend_category = "redis";
                    return result<RespValue>::err(
                        SettleCommandError(std::move(error), RequestPhase::ReplyTerminal, sent));
                }
                if ((typed_reply && !ExpectedReply(args[0], value, set_nil_ok))
                    || (project && !project(decoded.value()))) {
                    return result<RespValue>::err(
                        SettleCommandError(ProtocolError(), RequestPhase::ReplyTerminal, sent));
                }
                if (reply_bytes) {
                    *reply_bytes = sent;
                }
                return decoded;
            });
    }

    /**
     * 参数先全量校验再锁内接纳；set_nil_ok 透传给 RedisRoundtrip 的
     * ExpectedReply（见上）。HDEL 与 DEL 一样要求列表非空。
     */

    bbt_co_async(result<RespValue>) Execute(
        std::vector<std::string> args,
        CallOptions options,
        bool set_nil_ok = false,
        std::shared_ptr<Lease> lease = {},
        bool typed_reply = true,
        std::shared_ptr<RedisTransaction::State> transaction = {},
        RedisTransaction::Step step = RedisTransaction::Step::Queue,
        RedisSession::ReplyProjector project = {},
        bool subscription_owner = false)
    {
        return bbt_co_bind(
            [this,
             args = std::move(args),
             options,
             set_nil_ok,
             lease = std::move(lease),
             typed_reply,
             transaction = std::move(transaction),
             step,
             project = std::move(project),
             subscription_owner]() mutable -> result<RespValue> {
                if (bbt::coroutine::GetLocalCoroutineId() == 0) {
                    return result<RespValue>::err(ContextError());
                }
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    if (closed) {
                        return result<RespValue>::err(ClosedError());
                    }
                }

                /**
         * 参数拥有于本调用，编码后不借用调用者的 key/value/options。
         * args[0] 是命令名；以下参数（i>=1）才做 key/field 空值校验：
         * - DEL/HDEL：全部后续参数为 key/field，须非空且列表非空；
         * - HSET/HGET/HEXISTS：args[1] key 与 args[2] field 都须非空；
         * - 其余命令：第一个参数（key）须非空，value/delta 等允许空串。
         */
                if (args.empty() || args[0].empty()) {
                    return result<RespValue>::err(MakeError(ErrorCode::InvalidArgument, "redis: empty command"));
                }
                const bool list_command = typed_reply && (args[0] == "DEL" || args[0] == "HDEL");
                if ((args.size() == 1 && list_command)
                    || args.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
                    return result<RespValue>::err(MakeError(ErrorCode::InvalidArgument, "redis: invalid key list"));
                }
                const bool hash_field_command =
                    typed_reply && (args[0] == "HSET" || args[0] == "HGET" || args[0] == "HEXISTS");
                for (std::size_t i = 1; i < args.size(); ++i) {
                    if (!args[i].empty()) {
                        continue;
                    }
                    if (typed_reply && (list_command || i == 1 || (hash_field_command && i == 2))) {
                        return result<RespValue>::err(
                            MakeError(ErrorCode::InvalidArgument, "redis: empty key or field"));
                    }
                }
                const auto effect = ClassifyCommand(args, handshake.protocol);
                if (effect == CommandEffect::BreaksFraming) {
                    return result<RespValue>::err(
                        MakeError(ErrorCode::InvalidArgument, "redis: command changes connection reply framing"));
                }
                const auto command = lease ? ClassifyTransactionCommand(args[0]) : TransactionCommand::Other;
                std::shared_ptr<net::IConnection> local;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    if (closed
                        || (lease && lease->status != LeaseState::Leased && lease->status != LeaseState::Executing)) {
                        return result<RespValue>::err(ClosedError());
                    }
                    if (busy || (!lease && !session.expired())) {
                        return result<RespValue>::err(BusyError());
                    }
                    if (lease) {
                        if (!lease->subscriptions.empty()
                            && (!subscription_owner || command != TransactionCommand::Other)) {
                            return result<RespValue>::err(BusyError());
                        }
                        const auto current = lease->transaction.lock();
                        if (transaction && current != transaction) {
                            return result<RespValue>::err(ClosedError());
                        }
                        if (current && !transaction) {
                            return result<RespValue>::err(BusyError());
                        }
                        if (transaction) {
                            using Step = RedisTransaction::Step;
                            const bool in_multi = lease->transaction_phase == TransactionPhase::Queuing;
                            const bool needs_multi = step != Step::Watch && step != Step::Multi;
                            if (in_multi != needs_multi || (step == Step::Watch && args.size() < 2)
                                || (step == Step::Queue && command != TransactionCommand::Other)) {
                                return result<RespValue>::err(MakeError(
                                    ErrorCode::InvalidArgument, "redis: invalid command for transaction phase"));
                            }
                        }
                    }
                    if (broken || (connection && connection->IsClosed())) {
                        RetireStreamLocked();
                        if (lease) {
                            SettleLease(lock, lease);
                        }
                        return result<RespValue>::err(
                            MakeError(ErrorCode::TransportError, "redis: explicit Connect required"));
                    }
                    if (!connection) {
                        return result<RespValue>::err(MakeError(ErrorCode::RuntimeUnavailable, "redis: not connected"));
                    }
                    busy = true;
                    if (lease) {
                        lease->status = LeaseState::Executing;
                        lease->executor = bbt::coroutine::GetLocalCoroutineId();
                    }
                    local = connection;
                }
                Active active{*this, lease};
                std::size_t reply_bytes = 0;
                auto reply = bbt_co_await RedisRoundtrip(
                    std::move(args),
                    options,
                    set_nil_ok,
                    std::move(local),
                    typed_reply,
                    transaction ? &reply_bytes : nullptr,
                    std::move(project),
                    nullptr,
                    true,
                    effect == CommandEffect::ChangesContext ? lease.get() : nullptr);
                if (!reply || !lease) {
                    return reply;
                }
                const auto& value = WithoutAttributes(reply.value());
                if (transaction) {
                    using Step = RedisTransaction::Step;
                    if (IsErrorReply(value) && step != Step::Exec) {
                        const auto& text = value.GetText();
                        auto error = MakeError(ErrorCode::RemoteError, "redis: server error reply: " + text);
                        error.domain_code = text.substr(0, text.find(' '));
                        error.backend_category = "redis";
                        return result<RespValue>::err(
                            SettleCommandError(std::move(error), RequestPhase::ReplyTerminal, reply_bytes));
                    }
                    const bool valid = step == Step::Exec ? EndsTransaction(command, value) || IsErrorReply(value)
                                                          : IsStatus(value, step == Step::Queue ? "QUEUED" : "OK");
                    if (!valid) {
                        return result<RespValue>::err(
                            SettleCommandError(ProtocolError(), RequestPhase::ReplyTerminal, reply_bytes));
                    }
                }
                ApplyTransactionReply(*lease, command, value);
                return reply;
            });
    }

    bbt_co_async(result<RespValue>)
        ExecuteSubscribed(std::vector<std::string> args, CallOptions options, std::shared_ptr<Lease> lease)
    {
        return Execute(
            std::move(args), options, false, std::move(lease), false, {}, RedisTransaction::Step::Queue, {}, true);
    }

    bbt_co_async(result<void>) ChangeSubscription(
        const std::shared_ptr<Lease>& lease,
        std::vector<std::string> topics,
        bool subscribing,
        const CallOptions& options)
    {
        const auto executor = bbt::coroutine::GetLocalCoroutineId();
        if (executor == 0) {
            bbt_co_return result<void>::err(ContextError());
        }
        std::unique_lock<std::mutex> lock(mutex);
        if (!subscribing && lease->unsubscribed && lease->status == LeaseState::Released) {
            bbt_co_return result<void>::ok();
        }
        if (closed || session.lock() != lease || lease->status == LeaseState::Closing) {
            bbt_co_return result<void>::err(ClosedError());
        }
        if (busy || !lease->transaction.expired() || lease->transaction_phase != TransactionPhase::Clean) {
            bbt_co_return result<void>::err(BusyError());
        }
        if (!resp3) {
            bbt_co_return result<void>::err(
                MakeError(ErrorCode::InvalidArgument, "redis: subscriptions require RESP3"));
        }
        if (!subscribing) {
            topics = lease->subscriptions;
        }
        SubscriptionAcks acks{{topics.begin(), topics.end()}, subscribing};
        if (topics.empty() || topics.size() >= static_cast<std::size_t>(std::numeric_limits<int>::max())
            || topics.size() != acks.remaining.size()) {
            bbt_co_return result<void>::err(
                MakeError(ErrorCode::InvalidArgument, "redis: expected distinct subscription topics"));
        }
        if (broken || !connection || connection->IsClosed()) {
            SettleLease(lock, lease);
            bbt_co_return result<void>::err(MakeError(ErrorCode::TransportError, "redis: subscription stream closed"));
        }
        std::vector<std::string> args;
        args.reserve(topics.size() + 1);
        args.emplace_back(subscribing ? "SUBSCRIBE" : "UNSUBSCRIBE");
        args.insert(args.end(), topics.begin(), topics.end());

        busy = true;
        lease->status = LeaseState::Executing;
        lease->executor = executor;
        if (subscribing) {
            lease->subscriptions = std::move(topics);
        }
        const auto local = connection;
        lock.unlock();
        Active active{*this, lease};

        auto reply = bbt_co_await RedisRoundtrip(std::move(args), options, false, local, false, nullptr, {}, &acks);
        if (!subscribing) {
            std::lock_guard<std::mutex> guard(mutex);
            if (reply && !closed && !broken && !local->IsClosed() && !resp3->HasPending()) {
                lease->subscriptions.clear();
                lease->unsubscribed = true;
            }
            lease->status = LeaseState::Closing;
        }
        bbt_co_return reply ? result<void>::ok() : result<void>::err(std::move(reply.error()));
    }

    result<RespValue> NextPush(const std::shared_ptr<Lease>& lease, const CallOptions& options, bool subscription_owner)
    {
        const auto executor = bbt::coroutine::GetLocalCoroutineId();
        if (executor == 0) {
            return result<RespValue>::err(ContextError());
        }
        std::unique_lock<std::mutex> lock(mutex);
        if (lease->push_error) {
            return result<RespValue>::err(*lease->push_error);
        }
        if (subscription_owner && lease->unsubscribed && lease->status == LeaseState::Released) {
            return lease->pushes.frames.empty() ? result<RespValue>::err(ClosedError())
                                                : result<RespValue>::ok(lease->pushes.Pop());
        }
        if (closed || session.lock() != lease || lease->status == LeaseState::Closing) {
            return result<RespValue>::err(ClosedError());
        }
        if (busy || !lease->transaction.expired() || (!lease->subscriptions.empty() && !subscription_owner)) {
            return result<RespValue>::err(BusyError());
        }
        if (!resp3) {
            return result<RespValue>::err(MakeError(ErrorCode::InvalidArgument, "redis: Push requires RESP3"));
        }
        if (!lease->pushes.frames.empty()) {
            return result<RespValue>::ok(lease->pushes.Pop());
        }
        busy = true;
        lease->status = LeaseState::Executing;
        lease->executor = executor;
        const auto local = connection;
        lock.unlock();
        Active active{*this, lease};
        for (;;) {
            auto frame = NextFrame();
            if (!frame) {
                std::lock_guard<std::mutex> guard(mutex);
                RetireStreamLocked();
                return result<RespValue>::err(std::move(frame.error()));
            }
            if (frame.value()) {
                if (WithoutAttributes(*frame.value()).GetType() != RespValue::Type::Push) {
                    return result<RespValue>::err(SettleCommandError(ProtocolError(), RequestPhase::NotStarted));
                }
                auto routed = RoutePush(std::move(*frame.value()));
                if (!routed) {
                    return result<RespValue>::err(
                        SettleCommandError(std::move(routed.error()), RequestPhase::NotStarted));
                }
                std::lock_guard<std::mutex> guard(mutex);
                if (closed || lease->immediate) {
                    return result<RespValue>::err(ClosedError());
                }
                return result<RespValue>::ok(lease->pushes.Pop());
            }
            if (auto read = ReadFrames(*local, {options.deadline}); !read) {
                if (read.error().code != ErrorCode::TimedOut) {
                    std::lock_guard<std::mutex> guard(mutex);
                    RetireStreamLocked();
                }
                return result<RespValue>::err(std::move(read.error()));
            }
        }
    }

    bbt_co_async(result<RedisPipelineResult>) ExecutePipeline(
        std::vector<std::vector<std::string>> commands,
        CallOptions options,
        std::shared_ptr<Lease> lease)
    {
        return bbt_co_bind(
            [this, commands = std::move(commands), options, lease = std::move(lease)]() mutable
                -> result<RedisPipelineResult> {
                const auto executor = bbt::coroutine::GetLocalCoroutineId();
                if (executor == 0) {
                    return result<RedisPipelineResult>::err(ContextError());
                }
                std::string batch;
                std::vector<std::size_t> offsets{0};
                std::optional<std::size_t> first_context_change;
                for (const auto& args : commands) {
                    if (args.empty() || args.front().empty()
                        || args.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
                        return result<RedisPipelineResult>::err(
                            MakeError(ErrorCode::InvalidArgument, "redis: invalid pipeline command"));
                    }
                    const auto effect = ClassifyCommand(args, handshake.protocol);
                    if (effect == CommandEffect::BreaksFraming) {
                        return result<RedisPipelineResult>::err(
                            MakeError(ErrorCode::InvalidArgument, "redis: command changes connection reply framing"));
                    }
                    if (effect == CommandEffect::ChangesContext && !first_context_change) {
                        first_context_change = batch.size();
                    }
                    std::vector<const char*> argv;
                    std::vector<std::size_t> lengths;
                    for (const auto& arg : args) {
                        argv.push_back(arg.data());
                        lengths.push_back(arg.size());
                    }
                    char* formatted = nullptr;
                    const auto size =
                        redisFormatCommandArgv(&formatted, static_cast<int>(argv.size()), argv.data(), lengths.data());
                    std::unique_ptr<char, decltype(&redisFreeCommand)> allocation(formatted, &redisFreeCommand);
                    if (size < 0 || !formatted) {
                        return result<RedisPipelineResult>::err(
                            MakeError(ErrorCode::InternalError, "redis: pipeline command allocation failed"));
                    }
                    batch.append(formatted, static_cast<std::size_t>(size));
                    offsets.push_back(batch.size());
                }

                RedisPipelineResult output;
                output.items.resize(commands.size());
                std::unique_lock<std::mutex> lock(mutex);
                if (closed || !lease
                    || (lease->status != LeaseState::Leased && lease->status != LeaseState::Executing)) {
                    return result<RedisPipelineResult>::err(ClosedError());
                }
                if (busy || !lease->transaction.expired() || !lease->subscriptions.empty()) {
                    return result<RedisPipelineResult>::err(BusyError());
                }
                if (broken || !connection || connection->IsClosed()) {
                    SettleLease(lock, lease);
                    return result<RedisPipelineResult>::err(
                        MakeError(ErrorCode::TransportError, "redis: explicit Connect required"));
                }
                if (commands.empty()) {
                    return result<RedisPipelineResult>::ok(std::move(output));
                }
                busy = true;
                lease->status = LeaseState::Executing;
                lease->executor = executor;
                const auto local = connection;
                lock.unlock();
                Active active{*this, lease};
                const auto item_size = [&](std::size_t index) {
                    return offsets[index + 1] - offsets[index];
                };

                const bbt::coroutine::WaitOptions wait{options.deadline};
                if (auto ready = BeforeWrite(*local, options); !ready) {
                    output.terminal_error = SettleCommandError(std::move(ready.error()), RequestPhase::NotStarted);
                    return result<RedisPipelineResult>::ok(std::move(output));
                }
                const auto [sent, write_error] = local->CoWrite(std::move(batch), wait);
                if (first_context_change && sent > *first_context_change) {
                    NoteContextChange(*lease);
                }
                if (write_error) {
                    const auto cause = CommandNetError(write_error);
                    const auto batch_phase = sent == 0               ? RequestPhase::NotStarted
                                             : sent < offsets.back() ? RequestPhase::Writing
                                                                     : RequestPhase::RequestCommitted;
                    output.terminal_error = SettleCommandError(cause, batch_phase, sent);
                    for (std::size_t index = 0; index < output.items.size() && sent > offsets[index]; ++index) {
                        auto& item = output.items[index];
                        const bool committed = sent >= offsets[index + 1];
                        item.state = committed ? RedisPipelineItem::State::Unknown : RedisPipelineItem::State::Writing;
                        item.phase = committed ? RequestPhase::RequestCommitted : RequestPhase::Writing;
                        item.transferred_bytes = std::min(sent - offsets[index], item_size(index));
                        item.error = committed ? UnknownOutcome(cause) : cause;
                        item.error->request_phase = item.phase;
                        item.error->transferred_bytes = item.transferred_bytes;
                    }
                    return result<RedisPipelineResult>::ok(std::move(output));
                }

                for (std::size_t index = 0; index < output.items.size(); ++index) {
                    auto decoded = ReadCommandReply(*local, options);
                    if (!decoded) {
                        auto error =
                            SettleCommandError(std::move(decoded.error()), RequestPhase::RequestCommitted, sent);
                        for (; index < output.items.size(); ++index) {
                            auto& item = output.items[index];
                            item.state = RedisPipelineItem::State::Unknown;
                            item.phase = RequestPhase::RequestCommitted;
                            item.transferred_bytes = item_size(index);
                            item.error = error;
                            item.error->transferred_bytes = item.transferred_bytes;
                        }
                        output.terminal_error = std::move(error);
                        return result<RedisPipelineResult>::ok(std::move(output));
                    }
                    auto& item = output.items[index];
                    const auto& value = WithoutAttributes(decoded.value());
                    ApplyTransactionReply(*lease, ClassifyTransactionCommand(commands[index][0]), value);
                    item.phase = RequestPhase::ReplyTerminal;
                    item.transferred_bytes = item_size(index);
                    if (IsErrorReply(value)) {
                        const auto& text = value.GetText();
                        auto error = MakeError(ErrorCode::RemoteError, "redis: server error reply: " + text);
                        error.domain_code = text.substr(0, text.find(' '));
                        error.backend_category = "redis";
                        error.request_phase = item.phase;
                        error.transferred_bytes = item.transferred_bytes;
                        item.state = RedisPipelineItem::State::Error;
                        item.error = std::move(error);
                    } else {
                        item.state = RedisPipelineItem::State::Reply;
                    }
                    item.reply = std::move(decoded.value());
                }
                if (auto drained = DrainBufferedPushes(); !drained) {
                    const auto phase = drained.error().code == ErrorCode::Overloaded ? RequestPhase::ReplyTerminal
                                                                                     : RequestPhase::RequestCommitted;
                    output.terminal_error = SettleCommandError(std::move(drained.error()), phase, sent);
                }
                return result<RedisPipelineResult>::ok(std::move(output));
            });
    }
};

CoRedisCli::CoRedisCli(std::shared_ptr<State> state) noexcept :
    state_(std::move(state))
{
}

CoRedisCli::~CoRedisCli() noexcept
{
    (void)Close();
}

result<std::shared_ptr<CoRedisCli>> CoRedisCli::Create(std::shared_ptr<net::ISource> source, net::Address address)
{
    return Create(std::move(source), std::move(address), RedisHandshake{});
}

result<std::shared_ptr<CoRedisCli>> CoRedisCli::Create(
    std::shared_ptr<net::ISource> source,
    net::Address address,
    RedisHandshake handshake)
{
    if (!source || !address.Valid()
        || (address.Family() != net::AddressFamily::IPv4 && address.Family() != net::AddressFamily::IPv6)) {
        return result<std::shared_ptr<CoRedisCli>>::err(
            MakeError(ErrorCode::InvalidArgument, "redis: source and IP address required"));
    }
    if (handshake.database < -1 || handshake.database > kMaxDatabase) {
        return result<std::shared_ptr<CoRedisCli>>::err(
            MakeError(ErrorCode::InvalidArgument, "redis: handshake database out of range"));
    }
    std::error_code tls_configuration_error;
    if (handshake.tls) {
        if (std::dynamic_pointer_cast<net::TlsSource>(source)) {
            return result<std::shared_ptr<CoRedisCli>>::err(
                MakeError(ErrorCode::InvalidArgument, "redis: TLS configured on both source and handshake"));
        }
        const auto& tls = *handshake.tls;
        auto name = tls.peer_name;
        if (name.empty()) {
            const auto endpoint = address.ToString();
            name = address.Family() == net::AddressFamily::IPv6 ? endpoint.substr(1, endpoint.find_first_of("%]") - 1)
                                                                : endpoint.substr(0, endpoint.find(':'));
        }
        net::TlsClientOptions options{name, tls.ca_file, tls.certificate_file, tls.private_key_file};
        options.allow_tls13 = true;
        auto tls_source = std::make_shared<net::TlsSource>(std::move(source), std::move(options));
        tls_configuration_error = net::DialAccess::PreflightTlsConfiguration(*tls_source);
        source = std::move(tls_source);
    }
    auto state =
        std::make_shared<State>(std::move(source), std::move(address), std::move(handshake), tls_configuration_error);
    if (!state->reader) {
        return result<std::shared_ptr<CoRedisCli>>::err(
            MakeError(ErrorCode::InternalError, "redis: reader allocation failed"));
    }
    return result<std::shared_ptr<CoRedisCli>>::ok(std::shared_ptr<CoRedisCli>(new CoRedisCli(std::move(state))));
}

void CoRedisCli::_CloseConnection(Error reason) noexcept
{
    const auto state = state_;
    std::unique_lock<std::mutex> lock(state->mutex);
    if (!state->close_reason)
        state->close_reason = std::move(reason);

    /**
     * 与接纳和连接发布共用短锁的线性化点。
     */
    state->closed = true;
    state->CloseConnectionLocked();
    state->release_progress->Notify();
    if (!state->busy) {
        state->ResetStream();
    }
    if (auto lease = state->session.lock()) {
        state->CloseLease(lock, lease, true);
    }
}

bool CoRedisCli::StreamHealthy() const noexcept
{
    const auto state = state_;
    std::lock_guard<std::mutex> lock(state->mutex);
    return !state->closed && !state->broken && state->connection && !state->connection->IsClosed();
}

bool CoRedisCli::IsClosed() const noexcept
{
    const auto state = state_;
    std::lock_guard<std::mutex> lock(state->mutex);
    return state->closed;
}

bbt_co_async(result<void>) CoRedisCli::Connect(const CallOptions& options)
{
    return bbt_co_bind([state = state_, options]() -> result<void> { return bbt_co_await state->Connect(options); });
}

result<RedisSession> CoRedisCli::LeaseConnection(
    const std::shared_ptr<State>& state,
    const CallOptions& options,
    SessionRelease release)
{
    if (!bbt::coroutine::IsInCoroutineContext()) {
        return result<RedisSession>::err(ContextError());
    }
    std::lock_guard<std::mutex> lock(state->mutex);
    if (state->closed) {
        return result<RedisSession>::err(ClosedError());
    }
    if (std::chrono::steady_clock::now() >= options.deadline) {
        return result<RedisSession>::err(MakeError(ErrorCode::TimedOut, "redis: session acquisition deadline expired"));
    }
    if (state->busy || !state->session.expired()) {
        return result<RedisSession>::err(BusyError());
    }
    if (state->broken || (state->connection && state->connection->IsClosed())) {
        state->RetireStreamLocked();
        return result<RedisSession>::err(MakeError(ErrorCode::TransportError, "redis: explicit Connect required"));
    }
    if (!state->connection) {
        return result<RedisSession>::err(MakeError(ErrorCode::RuntimeUnavailable, "redis: not connected"));
    }
    auto lease = std::make_shared<RedisSession::Lease>(state, std::move(release));
    lease->pushes = std::exchange(state->unleased_pushes, PushQueue{});
    state->session = lease;
    return result<RedisSession>::ok(RedisSession(std::move(lease)));
}

void CoRedisCli::PublishPoolSessionSettlement(RedisSession::Lease& lease, bool retired) noexcept
{
    std::lock_guard<std::mutex> lock(lease.owner->mutex);
    lease.PublishSettlement(retired);
}

bbt_co_async(result<RedisSession>) CoRedisCli::AcquireSession(const CallOptions& options)
{
    return bbt_co_bind([state = state_, options] { return LeaseConnection(state, options); });
}

bbt_co_async(result<RedisPipelineResult>) RedisSession::ExecutePipeline(
    std::shared_ptr<Lease> lease,
    std::vector<std::vector<std::string>> commands,
    const CallOptions& options)
{
    return bbt_co_bind(
        [lease = std::move(lease), commands = std::move(commands), options]() mutable -> result<RedisPipelineResult> {
            if (!lease) {
                return result<RedisPipelineResult>::err(MakeError(ErrorCode::Closed, "redis session: lease is closed"));
            }
            return bbt_co_await lease->owner->ExecutePipeline(std::move(commands), options, lease);
        });
}

result<void> RedisSession::CheckPipelineAdmission() const
{
    if (!lease_) {
        return result<void>::err(ClosedError());
    }
    std::lock_guard<std::mutex> lock(lease_->owner->mutex);
    if (lease_->owner->closed || (lease_->status != State::Leased && lease_->status != State::Executing)) {
        return result<void>::err(ClosedError());
    }
    return lease_->transaction.expired() && lease_->subscriptions.empty() ? result<void>::ok()
                                                                          : result<void>::err(BusyError());
}

result<RedisTransaction> RedisSession::BeginTransaction()
{
    const auto lease = lease_;
    if (!lease) {
        return result<RedisTransaction>::err(ClosedError());
    }
    auto& owner = *lease->owner;
    std::unique_lock<std::mutex> lock(owner.mutex);
    if (owner.closed || (lease->status != State::Leased && lease->status != State::Executing)) {
        return result<RedisTransaction>::err(ClosedError());
    }
    if (owner.busy || !lease->transaction.expired() || lease->transaction_phase != TransactionPhase::Clean
        || !lease->subscriptions.empty()) {
        return result<RedisTransaction>::err(BusyError());
    }
    if (owner.broken || !owner.connection || owner.connection->IsClosed()) {
        owner.SettleLease(lock, lease);
        return result<RedisTransaction>::err(MakeError(ErrorCode::TransportError, "redis: explicit Connect required"));
    }
    auto transaction = std::make_shared<RedisTransaction::State>(RedisTransaction::State{lease});
    lease->transaction = transaction;
    return result<RedisTransaction>::ok(RedisTransaction(std::move(transaction)));
}

bbt_co_async(result<RespValue>) RedisTransaction::Execute(
    std::shared_ptr<State> state,
    Step step,
    std::vector<std::string> args,
    CallOptions options)
{
    return bbt_co_bind(
        [state = std::move(state), step, args = std::move(args), options]() mutable -> result<RespValue> {
            if (!state) {
                return result<RespValue>::err(ClosedError());
            }
            const auto& lease = state->lease;
            return bbt_co_await lease->owner->Execute(std::move(args), options, false, lease, false, state, step);
        });
}

result<void> RedisTransaction::Close(const CloseOptions& options)
{
    const auto state = state_;
    return RedisSession::CloseLease(state ? state->lease : nullptr, options, state);
}

RedisSession::State RedisSession::GetState() const noexcept
{
    if (!lease_) {
        return State::Released;
    }
    std::lock_guard<std::mutex> lock(lease_->owner->mutex);
    return lease_->status;
}

result<void> RedisSession::Close(const CloseOptions& options)
{
    return CloseLease(lease_, options);
}

result<void> RedisSession::CloseLease(
    std::shared_ptr<Lease> lease,
    const CloseOptions& options,
    const std::shared_ptr<RedisTransaction::State>& transaction)
{
    if (options.wait_release) {
        return result<void>::err(
            MakeError(ErrorCode::InvalidArgument, "redis session: owner handles physical release"));
    }
    if (const auto valid = bbt::infra::detail::ValidateCloseOptions(options); !valid) {
        return result<void>::err(valid.error());
    }
    const bool immediate = options.mode == CloseMode::Immediate;
    if (!immediate && !bbt::coroutine::IsInCoroutineContext()) {
        return result<void>::err(ContextError());
    }
    if (!lease) {
        return result<void>::ok();
    }
    const auto& owner = lease->owner;
    {
        std::unique_lock<std::mutex> lock(owner->mutex);
        if (lease->status == State::Released || lease->status == State::Retired) {
            return result<void>::ok();
        }
        if (transaction) {
            if (lease->transaction.lock() != transaction) {
                return result<void>::ok();
            }
            if (!owner->busy && lease->status == State::Leased && lease->transaction_phase == TransactionPhase::Clean) {
                lease->transaction.reset();
                return result<void>::ok();
            }
        }
        if (!immediate && lease->executor == bbt::coroutine::GetLocalCoroutineId()) {
            return result<void>::err(
                MakeError(ErrorCode::InvalidContext, "redis session: cannot wait for own operation"));
        }
        if (!lease->close_reason) {
            lease->close_reason =
                bbt::infra::detail::SettleCloseError(options.reason, "redis session: closed by owner");
        }
        owner->CloseLease(lock, lease, immediate);
    }
    if (immediate) {
        return result<void>::ok();
    }
    using bbt::coroutine::WaitStatus;
    switch (lease->settled.Wait({options.deadline})) {
    case WaitStatus::Completed:
        return result<void>::ok();
    case WaitStatus::TimedOut:
        return result<void>::err(MakeError(ErrorCode::TimedOut, "redis session: graceful close deadline expired"));
    case WaitStatus::Cancelled:
        return result<void>::err(MakeError(ErrorCode::Cancelled, "redis session: close wait cancelled"));
    case WaitStatus::InvalidContext:
        return result<void>::err(ContextError());
    default:
        return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "redis session: close wait unavailable"));
    }
}

bbt_co_async(result<RespValue>) RedisSession::Execute(std::vector<std::string> args, const CallOptions& options)
{
    return bbt_co_bind([lease = lease_, args = std::move(args), options]() mutable -> result<RespValue> {
        if (!lease) {
            return result<RespValue>::err(ClosedError());
        }
        return bbt_co_await lease->owner->Execute(std::move(args), options, false, lease, false);
    });
}

bbt_co_async(result<RespValue>) RedisSession::NextPush(const CallOptions& options)
{
    return bbt_co_bind([lease = lease_, options]() -> result<RespValue> {
        return lease ? lease->owner->NextPush(lease, options, false) : result<RespValue>::err(ClosedError());
    });
}

bbt_co_async(result<RedisSubscription>)
    RedisSession::Subscribe(std::vector<std::string> topics, const CallOptions& options) &&
{
    return bbt_co_bind(
        [session = std::move(*this), topics = std::move(topics), options]() mutable -> result<RedisSubscription> {
            const auto& lease = session.lease_;
            if (!lease) {
                return result<RedisSubscription>::err(ClosedError());
            }
            auto started = bbt_co_await lease->owner->ChangeSubscription(lease, std::move(topics), true, options);
            if (!started) {
                return result<RedisSubscription>::err(std::move(started.error()));
            }
            return result<RedisSubscription>::ok(RedisSubscription(std::make_unique<RedisSession>(std::move(session))));
        });
}

RedisSubscription::RedisSubscription(std::unique_ptr<RedisSession> session) noexcept :
    session_(std::move(session))
{
}

RedisSubscription::RedisSubscription(RedisSubscription&&) noexcept = default;
RedisSubscription& RedisSubscription::operator=(RedisSubscription&&) noexcept = default;
RedisSubscription::~RedisSubscription() noexcept = default;

bbt_co_async(result<RespValue>) RedisSubscription::NextPush(const CallOptions& options)
{
    return bbt_co_bind([lease = session_ ? session_->lease_ : nullptr, options]() -> result<RespValue> {
        return lease ? lease->owner->NextPush(lease, options, true) : result<RespValue>::err(ClosedError());
    });
}

bbt_co_async(result<RespValue>) RedisSubscription::Execute(std::vector<std::string> args, const CallOptions& options)
{
    return bbt_co_bind(
        [lease = session_ ? session_->lease_ : nullptr,
         args = std::move(args),
         options]() mutable -> result<RespValue> {
            if (!lease) {
                return result<RespValue>::err(ClosedError());
            }
            return bbt_co_await lease->owner->ExecuteSubscribed(std::move(args), options, lease);
        });
}

bbt_co_async(result<void>) RedisSubscription::Unsubscribe(const CallOptions& options)
{
    return bbt_co_bind([lease = session_ ? session_->lease_ : nullptr, options]() -> result<void> {
        return lease ? bbt_co_await lease->owner->ChangeSubscription(lease, {}, false, options)
                     : result<void>::err(ClosedError());
    });
}

result<void> RedisSubscription::Close(const CloseOptions& options)
{
    if (!session_) {
        return result<void>::ok();
    }
    auto closed = session_->Close(options);
    if (closed) {
        const auto& lease = session_->lease_;
        std::lock_guard<std::mutex> lock(lease->owner->mutex);
        lease->pushes.Clear();
    }
    return closed;
}

bbt_co_async(result<RespValue>) RedisSession::ExecuteChecked(
    std::shared_ptr<Lease> lease,
    std::vector<std::string> args,
    const CallOptions& options,
    ReplyProjector project)
{
    return bbt_co_bind(
        [lease = std::move(lease), args = std::move(args), options, project = std::move(project)]() mutable
            -> result<RespValue> {
            if (!lease) {
                return result<RespValue>::err(ClosedError());
            }
            return bbt_co_await lease->owner->Execute(
                std::move(args), options, false, lease, false, {}, RedisTransaction::Step::Queue, std::move(project));
        });
}

bbt_co_async(result<void>) CoRedisCli::Ping(const CallOptions& options)
{
    return bbt_co_bind([state = state_, options]() -> result<void> {
        auto value = bbt_co_await state->Execute({"PING"}, options);
        return value ? result<void>::ok() : result<void>::err(std::move(value.error()));
    });
}

bbt_co_async(result<std::optional<std::string>>) CoRedisCli::Get(std::string_view key, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), options]() -> result<std::optional<std::string>> {
        auto value = bbt_co_await state->Execute({"GET", key}, options);
        if (!value) {
            return result<std::optional<std::string>>::err(std::move(value.error()));
        }
        if (value.value().GetType() == RespValue::Type::Nil) {
            return result<std::optional<std::string>>::ok(std::nullopt);
        }
        return result<std::optional<std::string>>::ok(std::move(value.value()).GetText());
    });
}

bbt_co_async(result<void>) CoRedisCli::Set(std::string_view key, std::string_view value, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), value = std::string(value), options]() -> result<void> {
        auto reply = bbt_co_await state->Execute({"SET", key, value}, options);
        return reply ? result<void>::ok() : result<void>::err(std::move(reply.error()));
    });
}

bbt_co_async(result<bool>) CoRedisCli::Exists(std::string_view key, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), options]() -> result<bool> {
        auto value = bbt_co_await state->Execute({"EXISTS", key}, options);
        if (!value) {
            return result<bool>::err(std::move(value.error()));
        }
        return result<bool>::ok(value.value().GetInteger() == 1);
    });
}

bbt_co_async(result<std::uint64_t>) CoRedisCli::Delete(std::vector<std::string> keys, const CallOptions& options)
{
    return bbt_co_bind([state = state_, keys = std::move(keys), options]() mutable -> result<std::uint64_t> {
        keys.insert(keys.begin(), "DEL");
        auto value = bbt_co_await state->Execute(std::move(keys), options);
        if (!value) {
            return result<std::uint64_t>::err(std::move(value.error()));
        }
        return result<std::uint64_t>::ok(static_cast<std::uint64_t>(value.value().GetInteger()));
    });
}

bbt_co_async(result<bool>) CoRedisCli::Set(
    std::string_view key,
    std::string_view value,
    const SetOptions& set_options,
    const CallOptions& options)
{
    return bbt_co_bind(
        [state = state_, key = std::string(key), value = std::string(value), set_options, options]() -> result<bool> {
            if (set_options.expire
                && (*set_options.expire <= std::chrono::milliseconds{0} || *set_options.expire > kMaxSetExpire)) {
                return result<bool>::err(MakeError(ErrorCode::InvalidArgument, "redis: SET expire out of range"));
            }
            std::vector<std::string> args{"SET", key, value};
            if (set_options.expire) {
                args.emplace_back("PX");
                args.push_back(std::to_string(set_options.expire->count()));
            }
            switch (set_options.condition) {
            case SetOptions::Condition::NX:
                args.emplace_back("NX");
                break;
            case SetOptions::Condition::XX:
                args.emplace_back("XX");
                break;
            case SetOptions::Condition::None:
                break;
            }
            auto reply = bbt_co_await state->Execute(std::move(args), options, true);
            if (!reply) {
                return result<bool>::err(std::move(reply.error()));
            }

            return result<bool>::ok(reply.value().GetType() == RespValue::Type::Status);
        });
}

bbt_co_async(result<bool>)
    CoRedisCli::Expire(std::string_view key, std::chrono::milliseconds ttl, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), ttl, options]() -> result<bool> {
        if (ttl <= std::chrono::milliseconds{0}) {
            return result<bool>::err(MakeError(ErrorCode::InvalidArgument, "redis: expire must be positive"));
        }
        auto value = bbt_co_await state->Execute({"PEXPIRE", key, std::to_string(ttl.count())}, options);
        if (!value) {
            return result<bool>::err(std::move(value.error()));
        }
        return result<bool>::ok(value.value().GetInteger() == 1);
    });
}

bbt_co_async(result<TtlResult>) CoRedisCli::Ttl(std::string_view key, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), options]() -> result<TtlResult> {
        auto value = bbt_co_await state->Execute({"PTTL", key}, options);
        if (!value) {
            return result<TtlResult>::err(std::move(value.error()));
        }
        const auto ms = value.value().GetInteger();
        if (ms == -2) {
            return result<TtlResult>::ok({TtlResult::State::KeyMissing, {}});
        }
        if (ms == -1) {
            return result<TtlResult>::ok({TtlResult::State::NoExpiry, {}});
        }
        return result<TtlResult>::ok({TtlResult::State::Expires, std::chrono::milliseconds{ms}});
    });
}

bbt_co_async(result<std::int64_t>) CoRedisCli::Incr(std::string_view key, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), options]() -> result<std::int64_t> {
        auto value = bbt_co_await state->Execute({"INCR", key}, options);
        if (!value) {
            return result<std::int64_t>::err(std::move(value.error()));
        }
        return result<std::int64_t>::ok(value.value().GetInteger());
    });
}

bbt_co_async(result<std::int64_t>) CoRedisCli::Decr(std::string_view key, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), options]() -> result<std::int64_t> {
        auto value = bbt_co_await state->Execute({"DECR", key}, options);
        if (!value) {
            return result<std::int64_t>::err(std::move(value.error()));
        }
        return result<std::int64_t>::ok(value.value().GetInteger());
    });
}

bbt_co_async(result<std::int64_t>)
    CoRedisCli::IncrBy(std::string_view key, std::int64_t delta, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), delta, options]() -> result<std::int64_t> {
        auto value = bbt_co_await state->Execute({"INCRBY", key, std::to_string(delta)}, options);
        if (!value) {
            return result<std::int64_t>::err(std::move(value.error()));
        }
        return result<std::int64_t>::ok(value.value().GetInteger());
    });
}

bbt_co_async(result<std::int64_t>)
    CoRedisCli::DecrBy(std::string_view key, std::int64_t delta, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), delta, options]() -> result<std::int64_t> {
        auto value = bbt_co_await state->Execute({"DECRBY", key, std::to_string(delta)}, options);
        if (!value) {
            return result<std::int64_t>::err(std::move(value.error()));
        }
        return result<std::int64_t>::ok(value.value().GetInteger());
    });
}

bbt_co_async(result<bool>)
    CoRedisCli::HSet(std::string_view key, std::string_view field, std::string_view value, const CallOptions& options)
{
    return bbt_co_bind(
        [state = state_, key = std::string(key), field = std::string(field), value = std::string(value), options]()
            -> result<bool> {
            auto reply = bbt_co_await state->Execute({"HSET", key, field, value}, options);
            if (!reply) {
                return result<bool>::err(std::move(reply.error()));
            }
            return result<bool>::ok(reply.value().GetInteger() == 1);
        });
}

bbt_co_async(result<std::optional<std::string>>)
    CoRedisCli::HGet(std::string_view key, std::string_view field, const CallOptions& options)
{
    return bbt_co_bind(
        [state = state_, key = std::string(key), field = std::string(field), options]()
            -> result<std::optional<std::string>> {
            auto value = bbt_co_await state->Execute({"HGET", key, field}, options);
            if (!value) {
                return result<std::optional<std::string>>::err(std::move(value.error()));
            }
            if (value.value().GetType() == RespValue::Type::Nil) {
                return result<std::optional<std::string>>::ok(std::nullopt);
            }
            return result<std::optional<std::string>>::ok(std::move(value.value()).GetText());
        });
}

bbt_co_async(result<std::uint64_t>)
    CoRedisCli::HDel(std::string_view key, std::vector<std::string> fields, const CallOptions& options)
{
    return bbt_co_bind(
        [state = state_, key = std::string(key), fields = std::move(fields), options]() mutable
            -> result<std::uint64_t> {
            if (fields.empty()) {
                return result<std::uint64_t>::err(MakeError(ErrorCode::InvalidArgument, "redis: empty field list"));
            }
            std::vector<std::string> args;
            args.reserve(fields.size() + 2);
            args.emplace_back("HDEL");
            args.emplace_back(key);
            for (auto& field : fields) {
                args.push_back(std::move(field));
            }
            auto value = bbt_co_await state->Execute(std::move(args), options);
            if (!value) {
                return result<std::uint64_t>::err(std::move(value.error()));
            }
            return result<std::uint64_t>::ok(static_cast<std::uint64_t>(value.value().GetInteger()));
        });
}

bbt_co_async(result<bool>) CoRedisCli::HExists(std::string_view key, std::string_view field, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), field = std::string(field), options]() -> result<bool> {
        auto value = bbt_co_await state->Execute({"HEXISTS", key, field}, options);
        if (!value) {
            return result<bool>::err(std::move(value.error()));
        }
        return result<bool>::ok(value.value().GetInteger() == 1);
    });
}

bbt_co_async(result<HashEntries>) CoRedisCli::HGetAll(std::string_view key, const CallOptions& options)
{
    return bbt_co_bind([state = state_, key = std::string(key), options]() -> result<HashEntries> {
        auto value = bbt_co_await state->Execute({"HGETALL", key}, options);
        if (!value) {
            return result<HashEntries>::err(std::move(value.error()));
        }
        auto elements = std::move(value.value()).GetElements();
        const auto take_text = [](RespValue& element) {
            return element.GetType() == RespValue::Type::Integer ? std::to_string(element.GetInteger())
                                                                 : std::move(element).GetText();
        };
        HashEntries entries;
        entries.reserve(elements.size() / 2);
        for (std::size_t i = 0; i < elements.size(); i += 2) {
            entries.emplace_back(take_text(elements[i]), take_text(elements[i + 1]));
        }
        return result<HashEntries>::ok(std::move(entries));
    });
}

// clang-format off
}
// clang-format on

namespace bbt::infra::redis

{
result<void> CoRedisCli::Close(const CloseOptions& options)
{
    if (options.mode != CloseMode::Immediate || options.wait_release)
        return result<void>::err(
            MakeError(ErrorCode::InvalidArgument, "redis client: graceful/release waiting unsupported"));
    _CloseConnection(bbt::infra::detail::SettleCloseError(options.reason, "redis: client closed by owner"));
    return result<void>::ok();
}

// clang-format off
}
// clang-format on

namespace bbt::infra::redis {
bool CoRedisCli::Released() const noexcept
{
    const auto state = state_;
    std::lock_guard<std::mutex> lock(state->mutex);
    return !state->busy && state->PhysicalReleasedLocked();
}

std::optional<Error> CoRedisCli::CloseReason() const noexcept
{
    std::lock_guard<std::mutex> lock(state_->mutex);
    return state_->close_reason;
}

// clang-format off
}
// clang-format on