#include "ObserveSendmsg.hpp"
#include "ProcessRuntimeTestMain.hpp"
#include "SlowReaderStaircase.hpp"
#include "SocketIdentity.hpp"

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/Buffer.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/Options.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <thread>
#include <utility>
#include <vector>

namespace {
using namespace bbt::infra::net;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using bbt_net_test::kStaircaseTicks;
constexpr auto kTick = 200ms;
constexpr auto kWait = 2s;
constexpr auto kMaxFastWindow = 10s;
constexpr int kSendBuffer = 4096;
constexpr int kSlowReceiveBuffer = 8192;
constexpr std::size_t kPressureBytes = 64 * 1024;
constexpr std::size_t kSmall = 64;
constexpr std::size_t kLarge = 1024;
constexpr unsigned kMaxStairFrames = 8;
constexpr std::size_t kMaxStairFill = 8 * 1024 * 1024;
constexpr unsigned kRampRejectionOffers = 1 + kStaircaseTicks;
constexpr unsigned kCloseRejectionOffers = 1;
constexpr auto kStairRecovery = 3s;
const auto kCanceled = std::make_error_code(std::errc::operation_canceled);
std::atomic<int> g_slow_fd{-1};
std::atomic<unsigned> g_kernel_eagain{0};
std::atomic<std::size_t> g_slow_sent{0};
// clang-format off
}
// clang-format on

/**
 * Observe only. The slow lane's real send result, errno, and readiness are not altered.
 */
extern "C" ssize_t __real_sendmsg(int, const msghdr*, int);

extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr* message, int flags)
{
    return bbt_net_test::ObserveSendmsg(__real_sendmsg, fd, message, flags, g_slow_fd, [](ssize_t sent, bool blocked) {
        if (blocked)
            ++g_kernel_eagain;
        else if (sent > 0)
            g_slow_sent += static_cast<std::size_t>(sent);
    });
}

namespace {
void Check(bool ok, const char* failure)
{
    if (!ok)
        throw std::runtime_error(failure);
}

template <class Ready> bool Await(Ready ready, Clock::time_point deadline = Clock::now() + kWait)
{
    do {
        if (ready())
            return true;
        std::this_thread::sleep_for(1ms);
    } while (Clock::now() < deadline);
    return false;
}

struct Observer final : RawHandler {
    std::mutex mutex;
    std::shared_ptr<Connection> accepted;

    /* Slow peer is connected first, without concurrent accepts. */
    std::uint64_t slow_id = 0;

    std::uint64_t steady_id = 0;
    std::uint64_t last_steady_operation = 0;
    std::atomic<unsigned> accepts{0};
    std::shared_ptr<Connection> expected_healthy_conn;
    std::size_t expected_healthy_size = 0;
    std::atomic<unsigned> healthy_writes{0};
    std::atomic<unsigned> bad_healthy_writes{0};
    std::array<WriteResult, 2 * kMaxStairFrames + 2> slow_results;
    unsigned slow_writes = 0;
    unsigned slow_closes = 0;
    unsigned slow_writes_at_close = 0;
    std::error_code slow_close_reason;

    void OnAccept(std::shared_ptr<Connection> conn) override
    {
        std::lock_guard lock(mutex);
        if (++accepts == 1)
            slow_id = conn->Id();
        accepted = std::move(conn);
    }

    void OnWrite(std::shared_ptr<Connection> conn, WriteResult result) override
    {
        std::lock_guard lock(mutex);
        if (!conn || conn->Id() != slow_id) {
            const bool steady = conn && conn->Id() == steady_id;

            /**
             * Steady writes are submitted one at a time, in per-connection operation order.
             */
            if (!conn || conn != expected_healthy_conn || result.sent != expected_healthy_size || result.error
                || !result.operation || (steady && result.operation <= last_steady_operation)) {
                ++bad_healthy_writes;
            } else {
                if (steady)
                    last_steady_operation = result.operation;

                /**
                 * A second completion has no matching pending write.
                 */
                expected_healthy_conn.reset();
            }
            ++healthy_writes;
            return;
        }
        if (slow_writes < slow_results.size())
            slow_results[slow_writes] = result;
        ++slow_writes;
    }

    void OnClose(std::shared_ptr<Connection> conn, std::error_code reason) override
    {
        if (conn->Id() == slow_id) {
            std::lock_guard lock(mutex);
            ++slow_closes;
            slow_writes_at_close = slow_writes;
            slow_close_reason = reason;
        }
    }

    unsigned SlowWrites()
    {
        std::lock_guard lock(mutex);
        return slow_writes;
    }
};

struct Link {
    NativeSocket peer;
    std::shared_ptr<Connection> conn;
};

using DriverRefs = std::vector<std::weak_ptr<ReactorDriver>>;

void ReadWire(NativeSocket& peer, std::string_view expected, Clock::time_point deadline = Clock::now() + kWait)
{
    std::size_t offset = 0;
    Check(
        Await(
            [&] {
                char bytes[4096];
                const auto got =
                    ::recv(peer.Handle(), bytes, std::min(sizeof(bytes), expected.size() - offset), MSG_DONTWAIT);
                if (got < 0) {
                    Check(errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR, "peer recv error");
                    return false;
                }
                Check(got != 0, "peer EOF before full reply");
                const auto size = static_cast<std::size_t>(got);
                Check(std::string_view(bytes, size) == expected.substr(offset, size), "wire bytes differ");
                offset += size;
                return offset == expected.size();
            },
            deadline),
        "peer reply deadline");
}

struct StaircaseSendTap {
    StaircaseSendTap()
    {
        Check(g_slow_fd.load() < 0, "previous slow socket selection still active");
        g_kernel_eagain = 0;
        g_slow_sent = 0;
    }

    void Select(int fd)
    {
        Check(fd >= 0, "no slow FD to select");
        g_slow_fd = fd;
    }

    ~StaircaseSendTap() { g_slow_fd = -1; }
};

struct Fixture {

    /* Outlives Engine and its runner, including when an assertion throws. */
    std::optional<StaircaseSendTap> staircase_tap;

    std::shared_ptr<Observer> observer = std::make_shared<Observer>();
    Engine engine{observer};
    std::thread runner;
    std::error_code run_error;
    Address address;
    unsigned persistent = 0;
    unsigned churn = 0;
    unsigned churn_reclaimed = 0;
    unsigned pressure_rejects = 0;
    std::size_t healthy_bytes = 0;
    std::size_t slow_wire_bytes = 0;
    unsigned checked_slow_writes = 0;
    std::uint64_t last_slow_operation = 0;
    std::size_t slow_success_bytes = 0;
    const Clock::time_point started = Clock::now();
    Clock::time_point last_progress = started;
    const char* phase = "setup";
    unsigned generation = 0;

    ~Fixture()
    {
        if (runner.joinable()) {
            (void)engine.Close();

            /**
             * CTest's hard timeout also bounds a wedged product close.
             */
            runner.join();
        }
    }

    void Report(const char* status)
    {
        const auto now = Clock::now();
        std::cerr << "mixed TCP " << status << " phase=" << phase;
        if (generation)
            std::cerr << " generation=" << generation;
        std::cerr << " elapsed_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(now - started).count()
                  << " last_progress_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(last_progress - started).count()
                  << " accepted=" << observer->accepts.load() << " persistent=" << persistent << " churn=" << churn
                  << " churn_reclaimed=" << churn_reclaimed << " healthy_bytes_each_way=" << healthy_bytes
                  << " healthy_terminal=" << observer->healthy_writes.load()
                  << " bad_healthy_terminal=" << observer->bad_healthy_writes.load()
                  << " kernel_eagain=" << g_kernel_eagain.load() << " capacity_rejected=" << pressure_rejects
                  << " slow_wire_bytes=" << slow_wire_bytes << " slow_terminal=" << observer->SlowWrites() << std::endl;
    }

    void Start(bool use_defaults = false)
    {
        std::error_code error;
        EngineConfig config;
        config.listen_addresses = {Address::Ip("127.0.0.1", 0, error)};
        Check(!error, "loopback address");
        config.runtime_progress = RuntimeProgress::Independent;

        /**
         * Every peer shares a single connection owner.
         */
        config.options.num_event_loop = 1;

        if (!use_defaults) {
            config.options.socket_send_buffer = kSendBuffer;
            config.options.max_inbound_bytes = kPressureBytes;
            config.options.max_outbound_bytes = kPressureBytes;
            config.options.max_pending_events = 4;
        }
        runner = std::thread([this, config] { run_error = engine.Run(config); });
        Check(
            Await([&] { return engine.Phase() == EnginePhase::Running || engine.Phase() == EnginePhase::Stopped; })
                && engine.Phase() == EnginePhase::Running,
            "Engine startup");
        std::vector<Address> addresses;
        Check(!engine.LocalAddresses(addresses) && addresses.size() == 1, "actual loopback listener");
        address = addresses.front();
    }

    Link Connect(bool slow = false)
    {
        std::error_code error;
        Link link{NativeSocket::Open(AddressFamily::IPv4, SocketType::Stream, error), {}};
        Check(!error, "peer open");
        if (slow)
            Check(!link.peer.SetReadBuffer(kSlowReceiveBuffer), "slow peer SO_RCVBUF before connect");
        error = link.peer.Connect(address);
        Check(!error || error == std::errc::operation_in_progress, "peer connect");
        pollfd descriptor{static_cast<int>(link.peer.Handle()), POLLOUT, 0};
        Check(::poll(&descriptor, 1, 2000) > 0 && !link.peer.PendingError(), "peer connect completion");
        Check(
            Await([&] {
                std::lock_guard lock(observer->mutex);
                link.conn = std::move(observer->accepted);
                return bool(link.conn);
            }),
            "Engine accept delivery");
        return link;
    }

    void ReadRequest(Link& link, const std::string& request, Clock::time_point deadline)
    {
        Check(link.peer.Send(request.data(), request.size()).bytes == request.size(), "peer request send");
        Buffer input;
        Check(
            Await(
                [&] {
                    if (link.conn->ReadableBytes() < request.size())
                        return false;
                    const auto error = link.conn->TryRead(input);
                    Check(!error || error == NetErrc::Busy, "Engine request read");
                    return !error;
                },
                deadline),
            "Engine request deadline");
        Check(input.CopyTo() == request, "Engine received wrong request");
    }

    void Roundtrip(Link& link, std::size_t size, char value, Clock::time_point limit = Clock::time_point::max())
    {
        const std::string request(size, value);
        ReadRequest(link, request, std::min(limit, Clock::now() + kWait));

        /*
         * Publish the one in-flight expectation before admission, without holding the lock during AsyncWrite.
         */
        unsigned before;
        {
            std::lock_guard lock(observer->mutex);
            Check(
                !observer->expected_healthy_conn && !observer->bad_healthy_writes.load(),
                "unexpected healthy terminal");
            before = observer->healthy_writes.load();
            observer->expected_healthy_conn = link.conn;
            observer->expected_healthy_size = request.size();
        }
        Check(!link.conn->AsyncWrite(request), "healthy write admission");
        ReadWire(link.peer, request, std::min(limit, Clock::now() + kWait));
        Check(
            Await([&] { return observer->healthy_writes.load() > before; }, std::min(limit, Clock::now() + kWait)),
            "healthy write terminal deadline");
        {
            std::lock_guard lock(observer->mutex);
            Check(
                !observer->expected_healthy_conn && observer->healthy_writes.load() == before + 1
                    && !observer->bad_healthy_writes.load(),
                "healthy write terminal does not match the pending connection, byte count, or operation order");
        }
        healthy_bytes += size;
        last_progress = Clock::now();
    }

    void Mix(Link& steady, unsigned ticks)
    {
        Report("begin");
        for (unsigned tick = 0; tick < ticks; ++tick) {
            const auto next = Clock::now() + kTick;
            const auto value = static_cast<char>('a' + (persistent % 26));
            Link short_lived;
            if (tick % 2 == 0)
                short_lived = Connect();
            Roundtrip(steady, tick % 2 == 0 ? kSmall : kLarge, value);
            ++persistent;
            if (short_lived.conn) {
                Roundtrip(short_lived, tick % 4 == 0 ? kLarge : kSmall, value + 1);
                ++churn;
                Check(!short_lived.peer.Close(), "churn peer close");

                /**
                 * Peer EOF ends reads, not the owning Connection's lifetime.
                 */
                Check(Await([&] { return short_lived.conn->ReadEof(); }), "churn peer EOF");
                Check(!short_lived.conn->Closed(), "churn peer EOF closed the connection");
                Check(!short_lived.conn->Close(), "churn owner close request");
                Check(Await([&] { return ConnectionTestAccess::OwnerReclaimed(*short_lived.conn); }), "churn reclaim");
                ++churn_reclaimed;
            }
            if (tick % 5 == 4)
                Report("progress");

            /**
             * No catch-up bursts, and missing the bounded mixed cadence is a failure.
             */
            Check(Clock::now() < next, "mixed slot overrun");
            std::this_thread::sleep_until(next);
        }
    }

    std::uint64_t Saturate(Link& slow, const std::string& payload, unsigned completed)
    {
        const auto before = g_kernel_eagain.load();
        Check(!slow.conn->AsyncWrite(payload), "slow write admission");
        Check(Await([&] { return g_kernel_eagain.load() > before; }), "slow lane never hit kernel EAGAIN");
        const auto head = ConnectionTestAccess::FrontWriteProgress(*slow.conn);
        Check(
            head && head->first && head->second < payload.size() && observer->SlowWrites() == completed,
            "no outstanding slow write after EAGAIN");
        Check(slow.conn->AsyncWrite(payload) == std::errc::no_buffer_space, "slow queue did not reject another frame");
        ++pressure_rejects;
        return head->first;
    }

    DriverRefs ObserveDrivers()
    {
        const auto drivers = EngineTestAccess::ObserveBoundDrivers(engine);
        Check(
            drivers.size() == 2
                && std::none_of(drivers.begin(), drivers.end(), [](const auto& d) { return d.expired(); }),
            "missing live Engine drivers");
        return drivers;
    }

    Link ConnectSteady()
    {
        auto steady = Connect();
        std::lock_guard lock(observer->mutex);
        observer->steady_id = steady.conn->Id();
        return steady;
    }

    void CloseLoaded(
        const Link& slow,
        const Link& steady,
        const bbt_net_test::SocketIdentity& socket,
        const DriverRefs& drivers)
    {
        Check(!engine.Close(), "Engine Close request");
        runner.join();
        if (run_error)
            std::cerr << "Engine Run: " << run_error << ' ' << run_error.message() << std::endl;
        Check(!run_error && engine.Phase() == EnginePhase::Stopped, "Engine Run/Stopped receipt");
        Check(
            slow.conn->Closed() && slow.conn->CloseReason() == kCanceled
                && slow.conn->AsyncWrite("closed") == NetErrc::Closed,
            "connection terminal after loaded close");
        Check(
            ConnectionTestAccess::OwnerReclaimed(*slow.conn) && socket.IsClosed()
                && ConnectionTestAccess::OwnerReclaimed(*steady.conn) && engine.CountConnections() == 0,
            "owner connection/FD reclaim");
        Check(
            std::all_of(drivers.begin(), drivers.end(), [](const auto& d) { return d.expired(); }),
            "Engine driver reclaim");
        Check(!engine.HandlerErrorCount(), "unexpected callback exception");
    }

    void Run()
    {
        Start();
        const auto drivers = ObserveDrivers();
        auto slow = Connect(true);

        /**
         * Capture while there is still exactly one accepted connection.
         */
        g_slow_fd.store(EngineTestAccess::FirstConnectionFd(engine));
        const bbt_net_test::SocketIdentity socket(g_slow_fd.load());
        Check(socket.IsOpen(), "slow socket identity");
        auto steady = ConnectSteady();
        phase = "normal";
        const auto mixed_started = Clock::now();
        Mix(steady, 10);

        phase = "pressured";
        Report("filling slow lane");
        const std::string payload(kPressureBytes, 'p');
        const auto first = Saturate(slow, payload, 0);
        Mix(steady, 30);
        const auto mixed_elapsed = Clock::now() - mixed_started;
        std::cerr << "mixed TCP fast_window_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(mixed_elapsed).count() << std::endl;
        Check(mixed_elapsed <= kMaxFastWindow, "mixed window exceeded 10s");
        const auto held = ConnectionTestAccess::FrontWriteProgress(*slow.conn);
        Check(
            held && held->first == first && observer->SlowWrites() == 0,
            "pressure did not persist through healthy work");
        Check(persistent == 40 && churn == 20 && churn_reclaimed == churn, "mixed window operand counts");

        phase = "recovery";
        Report("begin");
        ReadWire(slow.peer, payload);
        slow_wire_bytes += payload.size();
        Check(Await([&] { return observer->SlowWrites() == 1; }), "slow backlog did not settle on drain");
        const std::string replay(kPressureBytes, 'r');
        Check(!slow.conn->AsyncWrite(replay), "same lane did not readmit after drain");
        ReadWire(slow.peer, replay);
        slow_wire_bytes += replay.size();
        Check(Await([&] { return observer->SlowWrites() == 2; }), "replayed slow write did not settle");
        last_progress = Clock::now();
        Mix(steady, 4);

        phase = "loaded_close";
        Report("refilling slow lane");
        const auto pending = Saturate(slow, payload, 2);
        Report("before close");
        CloseLoaded(slow, steady, socket, drivers);
        Check(
            observer->accepts.load() == 2 + churn && observer->healthy_writes.load() == persistent + churn
                && !observer->bad_healthy_writes.load(),
            "final accept/healthy terminal counts");
        Check(
            observer->slow_writes == 3 && observer->slow_closes == 1 && observer->slow_writes_at_close == 3
                && observer->slow_close_reason == kCanceled,
            "slow terminal/close order or count");
        const auto& results = observer->slow_results;
        Check(
            results[0].operation == first && results[1].operation && results[1].operation != first
                && results[0].sent == payload.size() && !results[0].error && results[1].sent == payload.size()
                && !results[1].error,
            "slow recovered terminal results");
        Check(
            results[2].operation == pending && pending != first && pending != results[1].operation
                && results[2].sent < payload.size() && results[2].error == kCanceled,
            "in-flight write did not cancel");
        Check(!steady.peer.Close() && !slow.peer.Close(), "remaining native peers close");
        last_progress = Clock::now();
        Report("PASS");
    }

    void CheckSlowTerminal(std::size_t sent, std::uint64_t operation = 0, std::error_code error = {})
    {
        std::lock_guard lock(observer->mutex);
        Check(observer->slow_writes == checked_slow_writes + 1, "missing or extra slow write terminal");
        const auto& result = observer->slow_results.at(checked_slow_writes);
        Check(
            result.operation > last_slow_operation && (!operation || result.operation == operation)
                && result.sent == sent && result.error == error,
            "slow write terminal ID, order, byte count or error");
        ++checked_slow_writes;
        last_slow_operation = result.operation;
        if (!error)
            slow_success_bytes += sent;
        last_progress = Clock::now();
    }

    void SlowRoundtrip(Link& slow, const std::string& request, Clock::time_point deadline)
    {
        ReadRequest(slow, request, deadline);
        Check(!slow.conn->AsyncWrite(request), "normal slow lane admission");
        ReadWire(slow.peer, request, deadline);
        slow_wire_bytes += request.size();
        Check(Await([&] { return observer->SlowWrites() > checked_slow_writes; }, deadline), "slow terminal deadline");
        CheckSlowTerminal(request.size());
        Check(Clock::now() < deadline, "normal slow lane roundtrip exceeded deadline");
    }

    struct HeldWrite {
        unsigned admitted;
        std::uint64_t operation;
    };

    static std::string StairFrame(std::size_t capacity, unsigned index)
    {
        return std::string(capacity, static_cast<char>('a' + index));
    }

    enum class FillTarget { SustainedPressure, LoadedClose };

    HeldWrite FillDefault(Link& slow, std::size_t capacity, Clock::time_point deadline, FillTarget target)
    {

        /*
         * Submit only one operation beyond the observed completions. An EAGAIN from
         * an earlier write (including the first fill) cannot witness this offer.
         */
        const auto limit = std::min<std::size_t>(kMaxStairFrames, kMaxStairFill / capacity);
        for (unsigned i = 0; i < limit && Clock::now() < deadline; ++i) {
            const auto before = g_kernel_eagain.load();
            Check(!slow.conn->AsyncWrite(StairFrame(capacity, i)), "default fill admission");
            std::uint64_t blocked = 0;
            Check(
                Await(
                    [&] {
                        if (observer->SlowWrites() > checked_slow_writes)
                            return true;
                        if (g_kernel_eagain.load() == before)
                            return false;
                        const auto head = ConnectionTestAccess::FrontWriteProgress(*slow.conn);
                        if (!head)
                            return false;
                        Check(head->first > last_slow_operation && head->second < capacity, "invalid held write");
                        blocked = head->first;
                        return true;
                    },
                    deadline),
                "default fill: neither a completion nor fresh EAGAIN with a live head");
            if (blocked && observer->SlowWrites() == checked_slow_writes) {
                Check(Clock::now() < deadline, "default fill exceeded deadline");
                if (target == FillTarget::LoadedClose
                    || bbt_net_test::QualifyStaircaseHold(
                        [] { return g_slow_sent.load(); }, slow_success_bytes + capacity, deadline)) {
                    std::cerr << "mixed TCP " << phase << " admitted=" << i + 1 << " held_operation=" << blocked
                              << " fresh_eagain=" << g_kernel_eagain.load() - before << std::endl;
                    return {i + 1, blocked};
                }
                std::cerr << "mixed TCP transient_block_resolved operation=" << blocked << std::endl;
                Check(
                    Await([&] { return observer->SlowWrites() > checked_slow_writes; }, deadline)
                        && Clock::now() < deadline,
                    "transient default fill write did not settle before the deadline");
            }
            CheckSlowTerminal(capacity, blocked);
        }
        throw std::runtime_error("no real held write within the default fill byte/time ceiling");
    }

    std::size_t HeldPrefix(Link& slow, std::size_t capacity, HeldWrite held)
    {
        const auto head = ConnectionTestAccess::FrontWriteProgress(*slow.conn);
        Check(
            head && head->first == held.operation && head->second < capacity
                && observer->SlowWrites() == checked_slow_writes,
            "the same default-capacity write is no longer held");
        return head->second;
    }

    void RejectWhileHeld(Link& slow, std::size_t capacity, HeldWrite held)
    {
        (void)HeldPrefix(slow, capacity, held);

        /**
         * The same size was admitted on an empty queue; the sole in-flight op
         * still leaves room under the default event quota, but not the byte cap.
         */
        Check(
            slow.conn->AsyncWrite(std::string(capacity, '!')) == std::errc::no_buffer_space,
            "held bytes did not reject a valid default-sized offer");
        (void)HeldPrefix(slow, capacity, held);
        ++pressure_rejects;
    }

    void RunStaircase()
    {
        staircase_tap.emplace();
        const Options defaults;
        Check(
            defaults.max_outbound_bytes >= static_cast<std::int64_t>(kSmall)
                && defaults.max_outbound_bytes <= static_cast<std::int64_t>(kMaxStairFill)
                && defaults.max_pending_events > 1,
            "default options cannot witness byte capacity with a single outstanding operation");
        const auto capacity = static_cast<std::size_t>(defaults.max_outbound_bytes);
        std::cerr << "mixed TCP default_outbound_capacity=" << capacity << " fill_ceiling_bytes=" << kMaxStairFill
                  << " ramp_rejection_offer_ceiling_bytes=" << kRampRejectionOffers * capacity
                  << " close_rejection_offer_ceiling_bytes=" << kCloseRejectionOffers * capacity << std::endl;
        Start(true);
        const auto drivers = ObserveDrivers();
        auto slow = Connect();
        Check(engine.CountConnections() == 1, "expected only the selected slow connection");
        const int fd = EngineTestAccess::FirstConnectionFd(engine);
        staircase_tap->Select(fd);
        const bbt_net_test::SocketIdentity socket(fd), peer(slow.peer.Handle());
        Check(socket.IsOpen() && peer.IsOpen(), "selected slow socket identities");
        auto steady = ConnectSteady();

        phase = "normal";
        Check(slow.conn->WriteAcceptance() == AcceptanceState::Open, "slow lane not open before first write offer");
        Check(
            slow.conn->AsyncWrite(std::string(capacity + 1, '!')) == std::errc::no_buffer_space,
            "empty slow lane did not reject default outbound capacity plus one byte");
        const std::string normal(kSmall, 'n');
        SlowRoundtrip(slow, normal, Clock::now() + kWait);

        phase = "ramp";
        const auto held = FillDefault(slow, capacity, Clock::now() + kWait, FillTarget::SustainedPressure);
        phase = "saturated";
        RejectWhileHeld(slow, capacity, held);
        phase = "overload";

        /**
         * The slow peer has not read since the baseline; both lanes have one owner.
         */
        const auto pressure = bbt_net_test::PaceStaircase([&](unsigned tick, Clock::time_point deadline) {
            RejectWhileHeld(slow, capacity, held);
            Roundtrip(steady, kSmall, static_cast<char>('a' + tick), deadline);
            (void)HeldPrefix(slow, capacity, held);
            ++persistent;
        });
        Check(persistent == kStaircaseTicks && pressure_rejects == kRampRejectionOffers, "paced overload pair counts");
        std::cerr << "mixed TCP generation=" << generation << " pressure_ticks=" << persistent
                  << " held_pressure_ms=" << pressure.count() << std::endl;
        Report("overload complete");

        phase = "reduce_and_drain";
        const auto recovery_start = Clock::now();
        const auto recovery_deadline = recovery_start + kStairRecovery;
        for (unsigned i = 0; i < held.admitted; ++i) {
            ReadWire(slow.peer, StairFrame(capacity, i), recovery_deadline);
            slow_wire_bytes += capacity;
        }
        Check(
            Await([&] { return observer->SlowWrites() > checked_slow_writes; }, recovery_deadline),
            "held write terminal after drain");
        CheckSlowTerminal(capacity, held.operation);
        phase = "recovery";
        SlowRoundtrip(slow, normal, recovery_deadline);
        std::cerr << "mixed TCP recovery_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - recovery_start).count()
                  << std::endl;

        phase = "loaded_close";
        const auto close_deadline = Clock::now() + kWait;
        const auto pending = FillDefault(slow, capacity, close_deadline, FillTarget::LoadedClose);
        RejectWhileHeld(slow, capacity, pending);
        const auto prefix_before_close = HeldPrefix(slow, capacity, pending);
        Check(socket.IsOpen() && peer.IsOpen() && Clock::now() < close_deadline, "loaded close precondition");
        CloseLoaded(slow, steady, socket, drivers);

        /*
         * The owner may send more before sealing. Compare the terminal prefix with
         * the real syscall bytes through owner shutdown, not a pre-close estimate.
         */
        const auto sent = g_slow_sent.load();
        Check(sent >= slow_success_bytes, "slow syscall bytes below successful write bytes");
        const auto canceled_prefix = sent - slow_success_bytes;
        Check(canceled_prefix >= prefix_before_close && canceled_prefix < capacity, "invalid loaded-close prefix");
        CheckSlowTerminal(canceled_prefix, pending.operation, kCanceled);
        std::cerr << "mixed TCP canceled_operation=" << pending.operation << " sent_prefix=" << canceled_prefix
                  << std::endl;
        Check(
            checked_slow_writes == 2 + held.admitted + pending.admitted && observer->slow_closes == 1
                && observer->slow_writes_at_close == checked_slow_writes && observer->slow_close_reason == kCanceled,
            "default slow terminal/close order or count");
        Check(
            observer->accepts.load() == 2 && observer->healthy_writes.load() == kStaircaseTicks
                && !observer->bad_healthy_writes.load()
                && pressure_rejects == kRampRejectionOffers + kCloseRejectionOffers,
            "default healthy terminal or capacity rejection counts");
        Check(peer.IsOpen(), "slow native peer not open at owner reclaim");
        Check(!steady.peer.Close() && !slow.peer.Close(), "remaining native peers close");
        Report("PASS slow_reader_staircase");
    }
};

int Run(bool staircase)
{
    std::cerr
        << (staircase ? "mixed TCP starting: slow_reader_staircase with default capacities"
                      : "mixed TCP starting: 2s normal, 6s slow-reader pressure, 200ms slots, at most three peers")
        << std::endl;
    g_bbt_coroutine_config->m_cfg_static_thread_num = 2;
    g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
    g_bbt_coroutine_config->m_cfg_stack_size = 128 * 1024;
    g_scheduler->Start();
    if (staircase) {
        try {
            bbt_net_test::RunStaircaseGenerations("mixed TCP slow_reader_staircase", [](unsigned generation) {
                Fixture fixture;
                fixture.generation = generation;
                try {
                    fixture.RunStaircase();
                } catch (const std::exception& error) {
                    fixture.Report(error.what());
                    throw;
                }
            });
            return 0;
        } catch (const std::exception& error) {
            std::cerr << "mixed TCP slow_reader_staircase FAIL: " << error.what() << std::endl;
            return 1;
        }
    }
    Fixture fixture;
    try {
        fixture.Run();
        return 0;
    } catch (const std::exception& error) {
        fixture.Report(error.what());
        return 1;
    }
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    if (argc != 1 && (argc != 2 || std::string_view(argv[1]) != "slow_reader_staircase")) {
        std::cerr << "usage: " << argv[0] << " [slow_reader_staircase]\n";
        return 1;
    }
    return bbt_net_test::RunTestProcessExit([&] { return Run(argc == 2); });
}
