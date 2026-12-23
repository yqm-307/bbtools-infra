#include "ProcessRuntimeTestMain.hpp"
#include "SendBudgetGate.hpp"
#include "SocketIdentity.hpp"

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>

#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <poll.h>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

using namespace bbt::infra::net;
using namespace std::chrono_literals;
constexpr std::size_t kMaxOps = 24;
constexpr std::size_t kMaxPayload = 16;
constexpr auto kWait = 2s;
const auto kFirst = std::make_error_code(std::errc::operation_canceled);
const auto kSecond = std::make_error_code(std::errc::permission_denied);

struct ModelFailure {
    const char* id;
};

struct FixtureFailure {
    const char* id;
};

void Expect(bool ok, const char* id)
{
    if (!ok)
        throw ModelFailure{id};
}

void RequireFixture(bool ok, const char* id)
{
    if (!ok)
        throw FixtureFailure{id};
}

template <class Ready> bool Await(Ready ready)
{
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    do {
        if (ready())
            return true;
        std::this_thread::sleep_for(1ms);
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}

/**
 * Only test intent lives in the model: admitted writes, published byte obligations,
 * and the first close request. No scheduling, product fields, or error observations.
 */
struct Model {
    std::string unread;
    std::size_t writes = 0;
    bool stalled = false;
    bool closing = false;
    bool stopped = false;

    bool Advance(std::string_view op)
    {
        if (stopped)
            return false;
        const auto colon = op.find(':');
        if (colon != std::string_view::npos) {
            const auto name = op.substr(0, colon);
            const auto data = op.substr(colon + 1);
            if (closing || data.empty() || data.size() > kMaxPayload
                || data.find_first_not_of("abcdefghijklmnopqrstuvwxyz") != std::string_view::npos)
                return false;
            if (name != "stage" && name != "write" && name != "stall")
                return false;
            if (name == "stage") {
                unread += data;
                return true;
            }
            if (stalled || (name != "write" && !(name == "stall" && data.size() >= 2)))
                return false;
            stalled = name == "stall";
            ++writes;
            return true;
        }
        if (op == "close" && !closing) {
            closing = true;
            return true;
        }
        if (op == "read" && !unread.empty()) {
            unread.clear();
            return true;
        }
        if (op == "reclose")
            return closing;
        if ((op == "terminal" || op == "stop") && closing && unread.empty()) {
            stopped = op == "stop";
            return true;
        }
        return false;
    }
};

std::vector<std::string> Generate(std::uint64_t seed)
{

    /* mt19937 output and explicit modulo, not implementation-specific distributions. */
    std::seed_seq words{static_cast<std::uint32_t>(seed), static_cast<std::uint32_t>(seed >> 32)};

    std::mt19937 rng(words);
    const auto payload = [&] {
        std::string result(2 + rng() % 8, 'a');
        for (auto& c : result)
            c += rng() % 26;
        return result;
    };
    std::vector<std::string> ops;
    const auto rounds = 1 + rng() % 3;
    for (unsigned i = 0; i < rounds; ++i) {
        ops.push_back("stage:" + payload());
        if (rng() % 2)
            ops.push_back("read");
        ops.push_back("write:" + payload());
    }
    ops.push_back("stall:" + payload());
    ops.push_back("stage:" + payload());
    ops.push_back("close");
    if (rng() % 2)
        ops.push_back("reclose");
    ops.push_back("read");
    ops.insert(ops.end(), {"terminal", "reclose", "stop"});
    return ops;
}

struct Observer : RawHandler {
    std::mutex mutex;
    std::shared_ptr<Connection> accepted;
    std::array<WriteResult, kMaxOps> results{};
    std::size_t writes = 0;
    std::size_t closes = 0;
    std::size_t writes_at_close = 0;
    std::error_code reason;

    void OnAccept(std::shared_ptr<Connection> connection) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        accepted = std::move(connection);
    }

    void OnWrite(std::shared_ptr<Connection>, WriteResult result) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        if (writes < results.size())
            results[writes] = result;
        ++writes;
    }

    void OnClose(std::shared_ptr<Connection>, std::error_code error) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        ++closes;
        writes_at_close = writes;
        reason = error;
    }
};

struct Link {
    enum class WritePath { Complete, Partial };

    std::shared_ptr<Observer> observer = std::make_shared<Observer>();
    Engine engine{observer};
    NativeSocket peer;
    std::shared_ptr<Connection> conn;
    bbt_net_test::SocketIdentity socket;
    std::unique_ptr<WireGate> gate;
    std::error_code run_error;
    std::thread runner;
    int fd = -1;

    void Connect()
    {
        std::error_code error;
        EngineConfig config;
        config.listen_addresses = {Address::Ip("127.0.0.1", 0, error)};
        RequireFixture(!error, "loopback_address");
        config.runtime_progress = RuntimeProgress::Independent;
        config.options.num_event_loop = 1;
        runner = std::thread([this, config] { run_error = engine.Run(config); });
        const bool started = Await([&] {
            const auto phase = engine.Phase();
            return phase == EnginePhase::Running || phase == EnginePhase::Stopped;
        });
        RequireFixture(started && engine.Phase() == EnginePhase::Running, "engine_start");
        std::vector<Address> addresses;
        RequireFixture(!engine.LocalAddresses(addresses) && addresses.size() == 1, "loopback_listen");
        peer = NativeSocket::Open(AddressFamily::IPv4, SocketType::Stream, error);
        RequireFixture(!error, "peer_socket");
        error = peer.Connect(addresses.front());
        RequireFixture(!error || error.value() == EINPROGRESS || error.value() == EWOULDBLOCK, "peer_connect");
        pollfd descriptor{static_cast<int>(peer.Handle()), POLLOUT, 0};
        RequireFixture(
            ::poll(&descriptor, 1, static_cast<int>(kWait.count()) * 1000) > 0 && !peer.PendingError(),
            "peer_connect_completion");
        Expect(
            Await([&] {
                std::lock_guard<std::mutex> lock(observer->mutex);
                conn = observer->accepted;
                return static_cast<bool>(conn);
            }),
            "accept_delivery");
        fd = EngineTestAccess::FirstConnectionFd(engine);
        socket = bbt_net_test::SocketIdentity(fd);
        RequireFixture(socket.IsOpen(), "owner_socket_identity");
    }

    void Join()
    {
        if (runner.joinable()) {
            (void)engine.Close();

            /**
             * Run() still references this Link. Keep ownership until it exits;
             * bound direct replay externally with `timeout --kill-after=2s 5s`.
             */
            runner.join();
        }
    }

    ~Link() { Join(); }

    void Stage(std::string_view data, std::size_t expected_bytes)
    {
        const auto sent = ::send(peer.Handle(), data.data(), data.size(), MSG_NOSIGNAL);
        RequireFixture(sent == static_cast<ssize_t>(data.size()), "peer_send");
        Expect(Await([&] { return conn->ReadableBytes() >= expected_bytes; }), "published_read_progress");
        Expect(conn->ReadableBytes() == expected_bytes, "published_read_size");
    }

    void ReadPublished(const Model& model)
    {
        Buffer out;
        std::error_code error;
        Expect(
            Await([&] {
                error = conn->TryRead(out);
                return error != NetErrc::Busy;
            }),
            "read_busy_progress");
        Expect(!error && out.CopyTo() == model.unread, "published_read_fifo");
        Expect(conn->ReadableBytes() == 0, "published_read_not_consumed");
        if (model.closing)
            AwaitClosed();
    }

    void ReadWire(std::string_view expected)
    {
        std::string bytes;
        Expect(
            Await([&] {
                char chunk[kMaxPayload];
                const auto got = ::recv(peer.Handle(), chunk, sizeof(chunk), MSG_DONTWAIT);
                if (got > 0)
                    bytes.append(chunk, static_cast<std::size_t>(got));
                return bytes.size() >= expected.size() || got == 0
                       || (got < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR);
            }),
            "wire_write_progress");
        Expect(bytes == expected, "wire_write_bytes");
    }

    void CheckWrite(std::size_t index, std::size_t sent, std::error_code error, WritePath path)
    {
        std::lock_guard<std::mutex> lock(observer->mutex);
        const auto& result = observer->results[index];
        Expect(result.operation != 0, "write_missing_identity");
        for (std::size_t i = 0; i < index; ++i)
            Expect(observer->results[i].operation != result.operation, "write_duplicate_identity");
        const bool partial = path == WritePath::Partial;
        Expect(result.sent == sent, partial ? "partial_write_terminal_sent" : "complete_write_terminal_sent");
        Expect(result.error == error, partial ? "partial_write_terminal_error" : "complete_write_terminal_error");
    }

    void Write(std::string_view data, const Model& model, bool stall)
    {
        if (stall)
            gate = std::make_unique<WireGate>(fd, 1);
        Expect(!conn->AsyncWrite(std::string(data)), "open_write_admission");
        ReadWire(stall ? data.substr(0, 1) : data);

        /**
         * One real byte on the wire, then the fd-scoped seam forces EAGAIN.
         */
        if (stall) {
            Expect(Await([] { return g_send_calls.load() >= 2; }), "stalled_write_gate_not_reached");
            Expect(g_wire_bytes.load() == 1, "stalled_write_gate_bytes");
            std::lock_guard<std::mutex> lock(observer->mutex);
            Expect(observer->writes == model.writes, "stalled_write_settled_before_close");
        } else {
            Expect(
                Await([&] {
                    std::lock_guard<std::mutex> lock(observer->mutex);
                    return observer->writes > model.writes;
                }),
                "write_terminal_progress");
            CheckWrite(model.writes, data.size(), {}, WritePath::Complete);
        }
    }

    void Close(std::error_code reason)
    {
        Expect(!conn->Close(reason), "close_request");
        Expect(conn->CloseReason() == kFirst, "close_first_reason");
        Expect(conn->AsyncWrite("rejected") == NetErrc::Closed, "close_rejects_write");
    }

    void AwaitClosed()
    {
        Expect(Await([&] { return conn->Closed(); }), "close_terminal_progress");
    }

    void Terminal()
    {
        AwaitClosed();
        const auto status = TcpConnectionHandle(conn).Status();
        Expect(
            status.valid && status.closed && status.write == AcceptanceState::Closed && status.close_reason == kFirst,
            "close_terminal_status");
        Buffer out;
        std::error_code error;
        Expect(
            Await([&] {
                error = conn->TryRead(out);
                return error != NetErrc::Busy;
            }),
            "terminal_read_busy_progress");
        Expect(error == NetErrc::Eof && out.Empty(), "read_terminal_eof");
    }

    void Stop(const Model& model)
    {
        Join();
        Expect(!run_error && engine.Phase() == EnginePhase::Stopped, "engine_physical_stop");
        Expect(ConnectionTestAccess::OwnerReclaimed(*conn) && socket.IsClosed(), "connection_physical_release");
        {
            std::lock_guard<std::mutex> lock(observer->mutex);
            Expect(observer->writes == model.writes, "write_terminal_count");
            Expect(observer->closes == 1 && observer->reason == kFirst, "close_terminal_count_or_reason");
            Expect(observer->writes_at_close == model.writes, "write_terminal_before_close_callback");
        }
        if (model.stalled)
            CheckWrite(model.writes - 1, 1, kFirst, WritePath::Partial);
        Expect(
            Await([&] {
                char extra;
                const auto got = ::recv(peer.Handle(), &extra, 1, MSG_DONTWAIT);
                if (got == 0)
                    return true;
                Expect(got < 0, "wire_extra_bytes");
                const int error = errno;
                Expect(error == EAGAIN || error == EWOULDBLOCK || error == EINTR, "wire_eof_recv_error");
                return false;
            }),
            "wire_eof_progress");
    }
};

int Execute(const std::vector<std::string>& ops)
{
    std::cout << "STATEFUL_TRACE";
    for (const auto& op : ops)
        std::cout << ' ' << op;
    std::cout << std::endl;

    /**
     * Listening engine needs one driver for the listener and one for the connection.
     */
    g_bbt_coroutine_config->m_cfg_static_thread_num = 2;
    g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
    g_bbt_coroutine_config->m_cfg_stack_size = 128 * 1024;
    g_scheduler->Start();
    Link link;
    try {
        link.Connect();
        Model model;
        std::size_t completed = 0;
        for (const auto& op : ops) {
            const std::string_view token = op;
            const Model before = model;
            Expect(model.Advance(token), "model_transition");
            const auto colon = token.find(':');
            const auto name = token.substr(0, colon);
            if (name == "stage")
                link.Stage(token.substr(colon + 1), before.unread.size() + token.substr(colon + 1).size());
            else if (name == "write" || name == "stall")
                link.Write(token.substr(colon + 1), before, name == "stall");
            else if (name == "read")
                link.ReadPublished(before);
            else if (name == "close" || name == "reclose")
                link.Close(name == "close" ? kFirst : kSecond);
            else if (name == "terminal")
                link.Terminal();
            else if (name == "stop")
                link.Stop(model);
            std::cout << "STATEFUL_STEP " << ++completed << ' ' << op << std::endl;
        }
        return 0;
    } catch (const ModelFailure& failure) {
        std::cerr << "STATEFUL_FAILURE " << failure.id << std::endl;
        return 1;
    } catch (const FixtureFailure& failure) {
        std::cerr << "stateful fixture: " << failure.id << std::endl;
        return 3;
    }
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    std::vector<std::string> ops;
    if (argc != 3)
        return 2;
    const std::string_view mode = argv[1];
    const std::string_view input = argv[2];
    if (mode == "--seed") {
        std::uint64_t seed{};
        const auto end = input.data() + input.size();
        const auto [ptr, error] = std::from_chars(input.data(), end, seed);
        if (error != std::errc{} || ptr != end)
            return 2;
        ops = Generate(seed);
    } else if (mode == "--replay") {
        if (input.size() > kMaxOps * (6 + kMaxPayload + 1))
            return 2;
        std::istringstream stream{std::string(input)};
        for (std::string op; stream >> op;) {
            if (ops.size() == kMaxOps)
                return 2;
            ops.push_back(std::move(op));
        }
    } else {
        return 2;
    }
    Model validation;
    if (ops.empty())
        return 2;

    /**
     * Shrinking may replay a legal prefix; it need not reach the full scenario's stop.
     */
    for (const auto& op : ops) {
        if (!validation.Advance(op))
            return 2;
    }
    return bbt_net_test::RunTestProcessExit([&] { return Execute(ops); });
}
