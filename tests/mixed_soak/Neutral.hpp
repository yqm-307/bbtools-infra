#pragma once

#include "Support.hpp"
#include "../net/LoopbackSocketProbe.hpp"
#include "../net/ObserveSendmsg.hpp"
#include <bbt/infra/config/MemorySource.hpp>
#include <bbt/infra/config/Watch.hpp>
#include <bbt/infra/net/TlsAcceptor.hpp>
#include <bbt/infra/net/TlsSource.hpp>
#include <bbt/infra/redis/RedisSession.hpp>
#include <array>
#include <fstream>
#include <mutex>

inline std::atomic<int> observed_fd{-1};
inline std::atomic<std::size_t> observed_bytes{0}, observed_eagain{0};

extern "C" ssize_t __real_sendmsg(int, const msghdr*, int);

extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr* msg, int flags)
{
    return bbt_net_test::ObserveSendmsg(__real_sendmsg, fd, msg, flags, observed_fd, [](ssize_t sent, bool full) {
        if (full)
            ++observed_eagain;
        else if (sent > 0)
            observed_bytes += static_cast<std::size_t>(sent);
    });
}

class Neutral {
public:
    explicit Neutral(const Args& args) :
        args_(args),
        log_(args.evidence / "operations.tsv")
    {
        Check(log_.good(), "neutral_evidence_open");
    }

    void Setup()
    {
        tcp_accept_ = tcp_.Acceptor();
        auto pem = (args_.evidence / "loopback.pem").string();
        auto key = (args_.evidence / "loopback.key").string();
        tls_accept_ = std::make_shared<net::TlsAcceptor>(tls_.Acceptor(), net::TlsServerOptions{pem, key});
        tls_source_ = std::make_shared<net::TlsSource>(tls_.source, net::TlsClientOptions{"127.0.0.1", pem});
        tcp_.Start(true, 4096);
        tls_.Start(true);
        web_ = Take(
            http::Server::Create(
                web_host_.Acceptor(),
                [this](IncomingCallContext, http::IncomingRequest req) {
                    if (args_.negative && req.target == "/1" && !req.body.empty())
                        req.body.back() ^= 1;
                    return result<http::Response>::ok({200, {}, std::move(req.body)});
                },
                {}),
            "neutral_http_server");
        web_host_.Start(true);
        Take(web_->Start(), "neutral_http_start");
        http_long_ = HttpClient(web_host_, web_host_.Port());
        http_short_ = HttpClient(web_host_, web_host_.Port(), true);
        rpc_client_ = RpcClient(web_host_, "neutral-caller");
        rpc_owner_ = RpcClient(rpc_host_, "neutral-receiver");
        rpc_server_ = RpcServer(rpc_host_, rpc_owner_);
        Take(
            rpc_server_->RegisterRpc(
                "mixed/bytes",
                [](rpc::Request req) {
                    const auto& bytes = req.Payload();
                    return Reply(req, std::string(bytes.begin(), bytes.end()));
                }),
            "neutral_rpc_route");
        rpc_host_.Start(true);
        Take(rpc_server_->Start(), "neutral_rpc_start");
        endpoint_ = "tcp://127.0.0.1:" + std::to_string(Take(rpc_server_->LocalAddress(), "neutral_rpc_port").Port());
        redis_ = Redis(web_host_, args_.redis_port, 1, 0);
        db_ = Mongo(args_.mongo_port);
        coll_ = Take(Take(db_->GetDatabase("mixed_neutral"), "neutral_db")->GetCollection("sequence"), "neutral_coll");
        source_ = std::make_shared<config::MemorySource>("neutral", "sequence");
        watcher_ = Take(
            config::Watcher::Create(
                source_,
                [this](const config::WatchEvent& e) {
                    std::lock_guard lock(config_mu_);
                    if (e.kind
                            != (e.snapshot.version == 0 ? config::WatchEventKind::Initial
                                                        : config::WatchEventKind::Updated)
                        || e.snapshot.version != config_events_)
                        config_bad_ = true;
                    ++config_events_;
                    observed_config_ = e.snapshot;
                },
                {5ms, true}),
            "neutral_watch");
    }

    bbt_co_async int Run()
    {
        Take(bbt_co_await redis_->Connect(Until()), "neutral_redis_connect");
        bbt_co_await Await(
            [&] {
                std::lock_guard lock(config_mu_);
                return config_events_ == 1;
            },
            "neutral_watch_initial");
        tcp_link_ = bbt_co_await Dial(*tcp_.source, *tcp_accept_, tcp_.Port());
        tls_link_ = bbt_co_await Dial(*tls_source_, *tls_accept_, tls_.Port());
        start_ = Clock::now();
        end_ = start_ + std::chrono::seconds(args_.seconds);
        windows_.resize((args_.seconds + 4) / 5);
        std::cout << "WINDOW_BEGIN neutral seconds=" << args_.seconds << '\n';
        while (Clock::now() < end_) {
            if (sequence_ % 128 == 0) {
                bbt_co_await Pressure(false);
            } else {
                bbt_co_await Round();
            }
            if (Clock::now() < end_)
                bbt_co_await Pause(20ms);
        }
        for (std::size_t bin = 0; bin < windows_.size(); ++bin) {
            std::cout << "WINDOW neutral bin=" << bin;
            for (std::size_t i = 0; i < totals_.size(); ++i)
                std::cout << ' ' << names_[i] << '=' << windows_[bin][i];
            std::cout << '\n';
            for (auto count : windows_[bin])
                Check(count > 0, "neutral_window_starvation");
        }
        std::cout << "WINDOW_END neutral elapsed_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start_).count() << '\n';
        bbt_co_await Pressure(true);
        Check(pressure_hits_ > 0 && reconnects_ > 0 && sequence_ > 1 && rejected_ > 0, "neutral_path_coverage");
        Check(
            Take(bbt_co_await coll_->CountDocuments(Doc("{}"), Until()), "neutral_mongo_count") == sequence_,
            "neutral_mongo_no_extra_records");
        for (std::size_t i = 0; i < totals_.size(); ++i) {
            const auto mismatch = i == 2 ? mismatches_ : 0;
            Check(totals_[i] + mismatch == sequence_, "neutral_operation_settlement");
            std::cout << "TOTAL " << names_[i] << " admitted=" << sequence_ << " submitted=" << sequence_
                      << " success=" << totals_[i] << " mismatch=" << mismatch << '\n';
        }
        std::cout << "FAULT_TOTAL tcp_timeouts=" << pressure_hits_ << " redis_rejected=" << rejected_
                  << " short_and_reconnect_rounds=" << reconnects_ << '\n';
        log_.flush();
        Check(log_.good(), "neutral_evidence_write");
        if (args_.negative) {
            Check(mismatches_ == 1, "neutral_negative_did_not_fire");
            std::cout << "ASSERT neutral_http_payload seq=1 delta=last_byte_xor_1\n";
            return 17;
        }
        return 0;
    }

    bbt_co_async void Shutdown()
    {
        tcp_link_.Close();
        tls_link_.Close();
        Take(watcher_->Shutdown(Until().deadline), "neutral_watch_shutdown");
        auto weak = std::weak_ptr(source_);
        watcher_.reset();
        source_.reset();
        bbt_co_await Await([&] { return weak.expired(); }, "neutral_config_source_reclaimed");
        if (sequence_ > 0) {
            std::lock_guard lock(config_mu_);
            Check(!config_bad_ && config_events_ == sequence_ + 1, "neutral_config_exhaustive");
        }
        Take(http_long_->Shutdown(Until().deadline), "neutral_http_long_shutdown");
        Take(http_short_->Shutdown(Until().deadline), "neutral_http_short_shutdown");
        Take(web_->Shutdown(Until().deadline), "neutral_http_server_shutdown");
        Take(bbt_co_await rpc_server_->Shutdown(Until().deadline), "neutral_rpc_shutdown");
        Take(bbt_co_await rpc_client_->Shutdown(Until().deadline), "neutral_rpc_client_shutdown");
        Take(bbt_co_await rpc_owner_->Shutdown(Until().deadline), "neutral_rpc_owner_shutdown");
        Take(redis_->Shutdown(Until().deadline), "neutral_redis_shutdown");
        Take(db_->Shutdown(Until().deadline), "neutral_mongo_shutdown");
        const auto w = web_->Stats();
        const auto r = rpc_server_->Stats();
        Check(
            w.tasks == 0 && w.sessions == 0 && w.inflight == 0 && http_long_->Stats().budget == 0
                && http_short_->Stats().budget == 0 && r.active_connections == 0 && r.retiring_connections == 0
                && r.service.queued == 0 && r.service.inflight == 0,
            "neutral_responsibilities_zero");
        std::cout << "SETTLED neutral http=0 rpc=0 config_source=0 redis_shutdown=ok mongo_shutdown=ok\n";
    }

    void Finish()
    {
        tcp_.VerifyClosed();
        tls_.VerifyClosed();
        web_host_.VerifyClosed();
        rpc_host_.VerifyClosed();
    }

private:
    struct Pair {
        std::shared_ptr<net::IConnection> local, remote;

        void Close()
        {
            if (local)
                (void)local->Close();
            if (remote)
                (void)remote->Close();
            local.reset();
            remote.reset();
        }
    };

    struct Fd {
        int value{-1};
        Fd() = default;
        Fd(const Fd&) = delete;

        ~Fd()
        {
            if (value >= 0)
                ::close(value);
        }
    };

    struct Unselect {
        ~Unselect() { observed_fd = -1; }
    };

    static bbt_co_async Pair Dial(net::ISource& source, net::IAcceptor& accept, unsigned port)
    {
        std::optional<net::ConnectionResult> inbound;
        Task receiving([&] { inbound = bbt_co_await accept.Accept({Until().deadline}); });
        auto [ce, local] = bbt_co_await source.Connect(Loopback(port), {Until().deadline});
        bbt_co_await receiving.Join();
        auto [ae, remote] = *inbound;
        if (ae || ce || !local || !remote) {
            throw std::runtime_error("neutral_dial accept=" + ae.message() + " connect=" + ce.message());
        }
        return {std::move(local), std::move(remote)};
    }

    static bbt_co_async void Write(net::IConnection& conn, const std::string& value)
    {
        auto [n, err] = bbt_co_await conn.CoWrite(value, {Until().deadline});
        if (err || n != value.size())
            throw std::runtime_error("neutral_write " + err.message());
    }

    static bbt_co_async std::string Receive(net::IConnection& conn, std::size_t count)
    {
        const auto deadline = Until().deadline;
        std::string payload;
        while (payload.size() < count) {
            auto [buf, err] = bbt_co_await conn.CoRead({deadline});
            if (err)
                throw std::runtime_error("neutral_read " + err.message());
            Check(buf.Size() != 0 && buf.Size() <= count - payload.size(), "neutral_stream_length");
            const auto offset = payload.size();
            payload.resize(offset + buf.Size());
            Check(buf.ReadBytes(payload.data() + offset, payload.size() - offset), "neutral_stream_copy");
        }
        return payload;
    }

    std::string Payload(std::size_t id, std::size_t lane, bool reverse = false) const
    {
        std::uint64_t x = args_.seed ^ (0x9e3779b97f4a7c15ULL * (id + 1)) ^ (0xc6a4a7935bd1e995ULL * (lane + 1));
        std::string value = std::to_string(id) + "/" + std::to_string(lane) + (reverse ? "/b/" : "/a/");
        for (std::size_t i = 0, n = x % 1169 + 1; i < n; ++i) {
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            value.push_back(static_cast<char>((x * 2685821657736338717ULL) >> 56));
        }
        return value;
    }

    static std::string Hex(std::string_view bytes)
    {
        std::string text;
        constexpr std::string_view digits = "0123456789abcdef";
        for (unsigned char b : bytes) {
            text += digits[b >> 4];
            text += digits[b & 15];
        }
        return text;
    }

    bbt_co_async void Duplex(Pair& pair, const std::string& a, const std::string& b)
    {
        Task other([&] {
            bbt_co_await Write(*pair.remote, b);
            Check((bbt_co_await Receive(*pair.remote, a.size())) == a, "neutral_forward_bytes");
        });
        bbt_co_await Write(*pair.local, a);
        Check((bbt_co_await Receive(*pair.local, b.size())) == b, "neutral_reverse_bytes");
        bbt_co_await other.Join();
    }

    enum class Terminal { Success, InjectedMismatch, UnexpectedPayload };

    bbt_co_async Terminal Exercise(std::size_t group, std::size_t seq, const std::string& payload)
    {
        const bool short_conn = (seq % 5 == 1);
        const auto key = std::to_string(seq);
        switch (group) {
        case 0:
        case 1: {
            auto& source = group == 0 ? static_cast<net::ISource&>(*tcp_.source) : *tls_source_;
            auto& accept = group == 0 ? static_cast<net::IAcceptor&>(*tcp_accept_) : *tls_accept_;
            auto& link = group == 0 ? tcp_link_ : tls_link_;
            const auto port = group == 0 ? tcp_.Port() : tls_.Port();
            const auto reverse = Payload(seq, group, true);
            if (short_conn) {
                auto brief = bbt_co_await Dial(source, accept, port);
                bbt_co_await Duplex(brief, payload, reverse);
                brief.Close();

                /**
                 * 显式关闭旧连接并建立真实新连接，不在旧流上重试。
                 */
                link.Close();
                link = bbt_co_await Dial(source, accept, port);
            }
            bbt_co_await Duplex(link, payload, reverse);
            break;
        }
        case 2: {
            auto& client = short_conn ? http_short_ : http_long_;
            auto response = Take(
                bbt_co_await client->Post("/" + key, {payload, "application/octet-stream"}, {}, Until()),
                "neutral_http");
            Check(response.status_code == 200, "neutral_http_status");
            if (response.body == payload)
                break;
            if (args_.negative && seq == 1 && !payload.empty() && response.body.size() == payload.size()
                && response.body.compare(0, payload.size() - 1, payload, 0, payload.size() - 1) == 0
                && (static_cast<unsigned char>(response.body.back()) ^ static_cast<unsigned char>(payload.back())) == 1)
                return Terminal::InjectedMismatch;
            return Terminal::UnexpectedPayload;
        }
        case 3: {
            auto res = Take(
                bbt_co_await rpc_client_->Call(endpoint_, RpcRequest("bytes", seq + 1, payload), Until()),
                "neutral_rpc");
            const auto& bytes = res.Payload();
            Check(std::string(bytes.begin(), bytes.end()) == payload, "neutral_rpc_bytes");
            break;
        }
        case 4: {
            if (seq % 32 == 0) {
                auto lease = Take(bbt_co_await redis_->AcquireSession(Until()), "neutral_redis_acquire");
                auto refused = bbt_co_await redis_->Set(key, payload, Until());
                Check(!refused && refused.error().code == ErrorCode::Overloaded, "neutral_redis_pressure");
                Take(lease.Close(), "neutral_redis_release");
                auto absent = Take(bbt_co_await redis_->Get(key, Until()), "neutral_redis_rejected_read");
                Check(!absent, "neutral_redis_rejected_has_no_effect");
                ++rejected_;
            }
            Take(bbt_co_await redis_->Set(key, payload, Until()), "neutral_redis_set");
            Check(Take(bbt_co_await redis_->Get(key, Until()), "neutral_redis_get") == payload, "neutral_redis_bytes");
            break;
        }
        case 5: {
            auto doc = Doc("{\"_id\":\"" + key + "\",\"bytes\":\"" + Hex(payload) + "\"}");
            Take(bbt_co_await coll_->InsertOne(doc, Until()), "neutral_mongo_insert");
            auto read =
                Take(bbt_co_await coll_->FindOne(Doc("{\"_id\":\"" + key + "\"}"), Until()), "neutral_mongo_read");
            Check(read && read->Bytes() == doc.Bytes(), "neutral_mongo_bytes");
            break;
        }
        case 6: {
            const auto expected = Hex(payload);
            auto now = source_->Set(config::Value::FromMap({{"bytes", expected}}));
            Check(now.version == seq + 1, "neutral_config_version");
            bbt_co_await Await(
                [&] {
                    std::lock_guard lock(config_mu_);
                    return config_events_ > seq + 1;
                },
                "neutral_config_progress");
            std::lock_guard lock(config_mu_);
            Check(
                !config_bad_ && observed_config_.version == seq + 1 && config_events_ == seq + 2
                    && Take(observed_config_.value.GetString("bytes"), "neutral_config_value") == expected,
                "neutral_config_bytes");
            break;
        }
        }
        return Terminal::Success;
    }

    bbt_co_async void Round()
    {
        std::array<Terminal, 7> terminal{};
        std::array<std::size_t, 7> size{};
        std::array<Clock::time_point, 7> completed{};
        const auto seq = sequence_;
        std::array<std::unique_ptr<Task>, 7> tasks;
        for (std::size_t i = 0; i < tasks.size(); ++i) {
            const auto group = (i + seq + args_.seed % tasks.size()) % tasks.size();
            auto payload = Payload(seq, group);
            size[group] = payload.size();
            tasks[group] = std::make_unique<Task>([&, group, payload = std::move(payload)]() {
                terminal[group] = bbt_co_await Exercise(group, seq, payload);
                completed[group] = Clock::now();
            });
        }
        for (auto& t : tasks)
            bbt_co_await t->Join();
        bool unexpected = false;
        for (std::size_t i = 0; i < tasks.size(); ++i) {
            const bool ok = terminal[i] == Terminal::Success;
            const bool injected = terminal[i] == Terminal::InjectedMismatch;
            log_ << seq << '\t' << names_[i] << '\t' << size[i] << '\t'
                 << std::chrono::duration_cast<std::chrono::microseconds>(completed[i] - start_).count()
                 << "\tsubmitted\t"
                 << (ok         ? "success"
                     : injected ? "mismatch"
                                : "unexpected_payload")
                 << '\n';
            if (ok) {
                ++totals_[i];
                if (completed[i] < end_)
                    ++windows_[static_cast<std::size_t>((completed[i] - start_) / 5s)][i];
            } else if (injected)
                ++mismatches_;
            else
                unexpected = true;
        }
        if (seq % 5 == 1)
            ++reconnects_;
        ++sequence_;

        /**
         * 七组任务（含本轮 Config 事件）均已结算，再检查异常，避免关停吞掉本轮结果。
         */
        Check(!unexpected, "neutral_http_unexpected_payload");
    }

    static unsigned SlowListen(Fd& listener)
    {
        listener.value = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
        const int size = 4096;
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t length = sizeof(address);
        Check(
            listener.value >= 0 && ::setsockopt(listener.value, SOL_SOCKET, SO_RCVBUF, &size, sizeof(size)) == 0
                && ::bind(listener.value, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0
                && ::listen(listener.value, 1) == 0
                && ::getsockname(listener.value, reinterpret_cast<sockaddr*>(&address), &length) == 0,
            "neutral_slow_listener");
        return ntohs(address.sin_port);
    }

    static bbt_co_async std::string ReadNative(int fd, std::size_t count)
    {
        std::string bytes(count, '\0');
        std::size_t done = 0;
        bbt_co_await Await(
            [&] {
                if (done == count)
                    return true;
                const auto n = ::recv(fd, bytes.data() + done, count - done, MSG_DONTWAIT);
                if (n > 0)
                    done += static_cast<std::size_t>(n);
                else
                    Check(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR), "neutral_slow_recv");
                return done == count;
            },
            "neutral_slow_drain");
        return bytes;
    }

    bbt_co_async void Pressure(bool stop)
    {
        Fd listener, slow;
        const auto port = SlowListen(listener);
        auto [error, writer] = bbt_co_await tcp_.source->Connect(Loopback(port), {Until().deadline});
        Check(!error && bool(writer), "neutral_slow_connect");
        slow.value = ::accept4(listener.value, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
        Check(slow.value >= 0, "neutral_slow_accept");
        bbt_net_test::SocketIdentity selected;
        Check(bbt_net_test::CaptureEstablishedLoopbackClientSocket(port, selected), "neutral_slow_socket_identity");
        const auto capacity = static_cast<std::size_t>(net::Options{}.max_outbound_bytes);
        std::string bytes;
        const auto pattern = Payload(sequence_, 7);
        while (bytes.size() < capacity)
            bytes += pattern;
        bytes.resize(capacity);
        observed_bytes = 0;
        observed_eagain = 0;
        const auto fds = bbt_net_test::EstablishedLoopbackClientFds(port);
        Check(fds.size() == 1, "neutral_slow_socket_selection");
        observed_fd = fds.front();
        Unselect unselect;
        std::size_t prefix = 0;
        std::error_code final;
        std::atomic_bool settled{false};
        Task write([&] {
            std::tie(prefix, final) = bbt_co_await writer->CoWrite(bytes, {Until(stop ? 2s : 300ms).deadline});
            settled = true;
        });
        bbt_co_await Await(
            [&] { return observed_eagain.load() != 0 || settled.load(); }, "neutral_tcp_pressure_deadline");
        Check(observed_eagain > 0 && !settled && selected.IsOpen(), "neutral_tcp_pressure_not_hit");
        Check(
            writer->AsyncWrite(std::string(capacity, '!')) == std::errc::no_buffer_space,
            "neutral_tcp_pressure_rejected");
        if (stop) {
            Check(!settled && observed_bytes < capacity, "neutral_stop_inflight");
            Check(!writer->Close(), "neutral_stop_close");
        } else {
            const auto before = totals_;
            bbt_co_await Round();
            for (std::size_t i = 0; i < totals_.size(); ++i) {
                Check(totals_[i] > before[i], "neutral_health_during_pressure");
            }
            Check(!settled && observed_bytes < capacity, "neutral_pressure_persisted_through_health");
        }
        bbt_co_await write.Join();
        const auto sent = observed_bytes.load();
        Check(prefix == sent && prefix > 0 && prefix < capacity, "neutral_prefix_settlement");
        Check(final == (stop ? std::errc::operation_canceled : std::errc::timed_out), "neutral_tcp_write_terminal");
        if (stop) {
            std::cout << "STOP neutral tcp_inflight=1 cancelled_prefix=" << prefix << " real_eagain=" << observed_eagain
                      << '\n';
        } else {
            Check(
                (bbt_co_await ReadNative(slow.value, prefix)) == bytes.substr(0, prefix), "neutral_slow_prefix_bytes");
            const auto tail = Payload(sequence_, 8);
            bbt_co_await Write(*writer, tail);
            Check((bbt_co_await ReadNative(slow.value, tail.size())) == tail, "neutral_pressure_recovered_bytes");
            ++pressure_hits_;
            std::cout << "FAULT neutral seq=" << sequence_ << " tcp_eagain=" << observed_eagain
                      << " timed_out_prefix=" << prefix << " health_during=1 recovered_bytes=" << tail.size() << '\n';
            (void)writer->Close();
        }
        bbt_co_await Await([&] { return selected.IsClosed(); }, "neutral_slow_socket_reclaimed");
    }

    const Args& args_;
    std::ofstream log_;
    const std::array<const char*, 7> names_{"tcp", "tls", "http", "rpc", "redis", "mongo", "config"};
    std::array<std::size_t, 7> totals_{};
    std::vector<std::array<std::size_t, 7>> windows_;
    Clock::time_point start_, end_;
    std::size_t sequence_{0}, pressure_hits_{0}, rejected_{0}, reconnects_{0}, mismatches_{0};
    EngineHost tcp_, tls_, web_host_, rpc_host_;
    std::shared_ptr<net::IAcceptor> tcp_accept_, tls_accept_;
    std::shared_ptr<net::TlsSource> tls_source_;
    Pair tcp_link_, tls_link_;
    std::shared_ptr<http::Client> http_long_, http_short_;
    std::shared_ptr<http::Server> web_;
    std::shared_ptr<rpc::CoRpcClient> rpc_client_, rpc_owner_;
    std::shared_ptr<rpc::CoRpcServer> rpc_server_;
    std::string endpoint_;
    std::shared_ptr<redis::CoRedisPool> redis_;
    std::shared_ptr<mongo::MongoClient> db_;
    std::shared_ptr<mongo::Collection> coll_;
    std::shared_ptr<config::MemorySource> source_;
    std::mutex config_mu_;
    bool config_bad_{false};
    std::size_t config_events_{0};
    config::Snapshot observed_config_;
    config::Watcher::SPtr watcher_;
};
