/* Included inside the Redis contract fixture's anonymous namespace. */
constexpr std::string_view kTlsName{"redis-loopback.test"};
constexpr std::string_view kTlsPing{"*1\r\n$4\r\nPING\r\n"};

std::string TlsFile(std::string_view name)
{
    const char* root = std::getenv("BBT_REDIS_TLS_FIXTURE");
    CHECK(root);
    return std::string(root) + "/" + std::string(name);
}

redis::RedisHandshake TlsHandshake()
{
    redis::RedisHandshake config;
    config.tls.emplace();
    config.tls->peer_name = kTlsName;
    config.tls->ca_file = TlsFile("ca.pem");
    return config;
}

using TlsContext = std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)>;
using TlsPeer = std::unique_ptr<SSL, decltype(&SSL_free)>;

TlsContext MakeTlsContext(bool require_client, int version)
{
    TlsContext ctx(SSL_CTX_new(TLS_server_method()), &SSL_CTX_free);
    CHECK(ctx);
    CHECK(SSL_CTX_set_min_proto_version(ctx.get(), version) == 1);
    CHECK(SSL_CTX_set_max_proto_version(ctx.get(), version) == 1);
    CHECK(SSL_CTX_set_num_tickets(ctx.get(), 0) == 1);
    CHECK(SSL_CTX_use_certificate_chain_file(ctx.get(), TlsFile("server.pem").c_str()) == 1);
    CHECK(SSL_CTX_use_PrivateKey_file(ctx.get(), TlsFile("server.key").c_str(), SSL_FILETYPE_PEM) == 1);
    if (require_client) {
        CHECK(SSL_CTX_load_verify_locations(ctx.get(), TlsFile("ca.pem").c_str(), nullptr) == 1);
        SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
    }
    return ctx;
}

TlsPeer AttachTlsPeer(SSL_CTX* ctx, int fd)
{
    TlsPeer peer(SSL_new(ctx), &SSL_free);
    CHECK(peer && SSL_set_fd(peer.get(), fd) == 1);
    return peer;
}

std::string ReadTlsBytes(SSL* ssl, std::size_t size)
{
    std::string data(size, '\0');
    std::size_t offset = 0;
    while (offset < size) {
        std::size_t got = 0;
        CHECK(SSL_read_ex(ssl, data.data() + offset, size - offset, &got) == 1 && got > 0);
        offset += got;
    }
    return data;
}

void SendTlsBytes(SSL* ssl, std::string_view data)
{
    std::size_t wrote = 0;
    CHECK(SSL_write_ex(ssl, data.data(), data.size(), &wrote) == 1 && wrote == data.size());
}

void ExpectTlsEnd(SSL* ssl)
{
    char byte;
    const int received = SSL_read(ssl, &byte, 1);
    CHECK(received <= 0 && SSL_get_error(ssl, received) != SSL_ERROR_WANT_READ);
}

void CloseTlsClient(Host& host, const std::shared_ptr<Client>& client)
{
    CHECK(client->Close());
    CHECK(client->IsClosed());

    /**
     * Redis Close is logical only; the engine's Run() return is the sole physical
     * reclamation point, so socket/connection counting stays in host.Finish().
     */
    CHECK(host.engine->Phase() == net::EnginePhase::Running);
}

void CheckTlsError(const Error& error, RequestPhase phase, std::size_t sent)
{
    CHECK(error.request_phase == phase && error.transferred_bytes == sent);
    for (const auto& field : {error.message, error.domain_code, error.backend_category}) {
        CHECK(field.find("fixture-identity") == std::string::npos);
        CHECK(field.find(TlsFile("")) == std::string::npos);
        CHECK(field.find("auth-secret-marker") == std::string::npos);
    }
    for (const auto& entry : error.details) {
        CHECK(entry.second.find("auth-secret-marker") == std::string::npos);
        CHECK(entry.second.find(TlsFile("")) == std::string::npos);
    }
}

void TlsIdentity(std::string_view mode)
{
    const bool ip = mode == "ip_san";
    const bool mutual = mode == "client_auth" || mode == "client_untrusted" || mode == "client_missing";
    const bool ok = ip || mode == "client_auth" || mode == "valid_sni";
    auto ctx = MakeTlsContext(mutual, mutual && mode != "client_missing" ? TLS1_2_VERSION : TLS1_3_VERSION);
    Peer peer([&](int fd) {
        auto ssl = AttachTlsPeer(ctx.get(), fd);
        const int accepted = SSL_accept(ssl.get());
        if (!ok) {
            CHECK(accepted != 1);
            return;
        }
        CHECK(accepted == 1);
        const char* sni = SSL_get_servername(ssl.get(), TLSEXT_NAMETYPE_host_name);
        if (ip) {
            CHECK(sni == nullptr);
        } else {
            CHECK(sni && sni == kTlsName);
        }
        if (mutual) {
            std::unique_ptr<X509, decltype(&X509_free)> certificate(SSL_get_peer_certificate(ssl.get()), &X509_free);
            CHECK(certificate && SSL_get_verify_result(ssl.get()) == X509_V_OK);
        }
        CHECK(ReadTlsBytes(ssl.get(), kTlsPing.size()) == kTlsPing);
        SendTlsBytes(ssl.get(), "+PO");
        SendTlsBytes(ssl.get(), "NG\r\n");
        ExpectTlsEnd(ssl.get());
    });
    Host host;
    auto config = TlsHandshake();
    if (ip) {
        config.tls->peer_name.clear();
    } else if (mode == "bad_ca") {
        config.tls->ca_file = TlsFile("unrelated.pem");
    } else if (mode == "bad_hostname") {
        config.tls->peer_name = "wrong-loopback.test";
    } else if (mode == "client_auth" || mode == "client_untrusted") {
        const std::string identity = mode == "client_auth" ? "client" : "untrusted";
        config.tls->certificate_file = TlsFile(identity + ".pem");
        config.tls->private_key_file = TlsFile(identity + ".key");
    }
    if (!ok) {
        config.password = "auth-secret-marker";
        config.protocol = redis::RedisProtocol::Resp3;
        config.database = 1;
    }
    auto made = Client::Create(host.source, peer.address, std::move(config));
    CHECK(made);
    auto client = std::move(made.value());
    auto connected = host.Call([&] { return bbt_co_await client->Connect(Until()); });
    if (ok) {
        CHECK(connected);
        CHECK(host.Call([&] { return bbt_co_await client->Ping(Until()); }));
    } else {
        ExpectCode(connected, ErrorCode::TransportError);
        CheckTlsError(connected.error(), RequestPhase::NotStarted, 0);
        ExpectCode(host.Call([&] { return bbt_co_await client->Ping(Until()); }), ErrorCode::TransportError);
    }
    CloseTlsClient(host, client);
    peer.Join();
    host.Finish();
}

void TlsInvalidConfig()
{
    Host host;
    for (const auto* key : {"", "server.key", "encrypted.key", "missing-private-key-marker"}) {
        auto config = TlsHandshake();
        config.tls->certificate_file = TlsFile("client.pem");
        if (*key) {
            config.tls->private_key_file = TlsFile(key);
        }
        auto client = Client::Create(host.source, Loopback(1), config);
        CHECK(client);
        auto connected = host.Call([&] { return bbt_co_await client.value()->Connect(Until()); });
        ExpectCode(connected, ErrorCode::InvalidArgument);
        CheckTlsError(connected.error(), RequestPhase::NotStarted, 0);
        CloseTlsClient(host, client.value());
    }
    host.Finish();
}

void TlsHandshakeExit(std::string_view mode)
{
    std::atomic<bool> hello{false};
    Peer peer([&](int fd) {
        unsigned char header[5];
        CHECK(::recv(fd, header, sizeof(header), MSG_WAITALL) == sizeof(header));
        CHECK(header[0] == 22 && header[1] == 3);
        std::string record((header[3] << 8) | header[4], '\0');
        CHECK(::recv(fd, record.data(), record.size(), MSG_WAITALL) == static_cast<ssize_t>(record.size()));
        CHECK(!record.empty() && record.front() == 1);
        hello.store(true);
        char next;
        CHECK(::recv(fd, &next, 1, 0) == 0);
    });
    Host host;
    auto config = TlsHandshake();
    config.password = "auth-secret-marker";
    auto client = Client::Create(host.source, peer.address, std::move(config));
    CHECK(client);
    std::atomic<bbt::coroutine::detail::Coroutine*> task{nullptr};
    const auto options = mode == "timeout" ? Until(180ms) : Until();
    auto pending = host.Submit([&] {
        task.store(g_bbt_tls_coroutine_co);
        return bbt_co_await client.value()->Connect(options);
    });
    CHECK(WaitUntil([&] { return hello.load(); }));
    CHECK(pending.wait_for(0ms) == std::future_status::timeout);
    if (mode == "cancel") {
        task.load()->RequestCancel();
    } else if (mode == "close") {
        CHECK(client.value()->Close());
    }
    const auto connected = Get(pending);
    ExpectCode(
        connected,
        mode == "cancel"    ? ErrorCode::Cancelled
        : mode == "timeout" ? ErrorCode::TimedOut
                            : ErrorCode::Closed);
    CheckTlsError(connected.error(), RequestPhase::NotStarted, 0);
    if (mode == "close") {
        CHECK(client.value()->IsClosed());
    }
    CloseTlsClient(host, client.value());
    peer.Join();
    host.Finish();
}

void TlsPoolRepair()
{
    auto ctx = MakeTlsContext(false, TLS1_3_VERSION);
    unsigned sockets = 0;
    Peer peer(
        [&](int fd) {
            auto ssl = AttachTlsPeer(ctx.get(), fd);
            CHECK(SSL_accept(ssl.get()) == 1);
            CHECK(ReadTlsBytes(ssl.get(), kTlsPing.size()) == kTlsPing);
            if (++sockets == 1) {
                return;
            }
            SendTlsBytes(ssl.get(), "+PONG\r\n");
            ExpectTlsEnd(ssl.get());
        },
        2);
    Host host;
    auto pool = redis::CoRedisPool::Create(host.source, peer.address, {1, 0, TlsHandshake()});
    CHECK(pool);
    CHECK(host.Call([&] { return bbt_co_await pool.value()->Connect(Until()); }));
    const auto lost = host.Call([&] { return bbt_co_await pool.value()->Ping(Until()); });
    ExpectCode(lost, ErrorCode::OutcomeUnknown);
    CheckUnknown(lost.error(), "TransportError", kTlsPing.size());
    ExpectCode(host.Call([&] { return bbt_co_await pool.value()->Ping(Until()); }), ErrorCode::Overloaded);
    CHECK(host.Call([&] { return bbt_co_await pool.value()->Connect(Until()); }));
    CHECK(host.Call([&] { return bbt_co_await pool.value()->Ping(Until()); }));
    CHECK(pool.value()->Close());
    CHECK(pool.value()->IsClosed());
    CHECK(host.engine->Phase() == net::EnginePhase::Running);
    peer.Join();
    host.Finish();
}

void TlsAuthRedaction()
{
    auto ctx = MakeTlsContext(false, TLS1_3_VERSION);
    const std::string auth = "*2\r\n$4\r\nAUTH\r\n$18\r\nauth-secret-marker\r\n";
    Peer peer([&](int fd) {
        auto ssl = AttachTlsPeer(ctx.get(), fd);
        CHECK(SSL_accept(ssl.get()) == 1);
        CHECK(ReadTlsBytes(ssl.get(), auth.size()) == auth);
        SendTlsBytes(ssl.get(), "-auth-secret-marker reflected\r\n");
        ExpectTlsEnd(ssl.get());
    });
    Host host;
    auto config = TlsHandshake();
    config.password = "auth-secret-marker";
    auto client = Client::Create(host.source, peer.address, std::move(config));
    CHECK(client);
    auto connected = host.Call([&] { return bbt_co_await client.value()->Connect(Until()); });
    ExpectCode(connected, ErrorCode::RemoteError);
    CheckTlsError(connected.error(), RequestPhase::ReplyTerminal, auth.size());
    CloseTlsClient(host, client.value());
    peer.Join();
    host.Finish();
}

void TlsPartialWrite()
{
    constexpr std::size_t record = 16 * 1024;
    auto ctx = MakeTlsContext(false, TLS1_3_VERSION);
    std::atomic<bool> first_record{false};
    std::atomic<bool> settled{false};
    std::size_t authenticated_bytes = 0;
    Peer peer([&](int fd) {
        auto ssl = AttachTlsPeer(ctx.get(), fd);
        CHECK(SSL_accept(ssl.get()) == 1);
        const auto first = ReadTlsBytes(ssl.get(), record);
        CHECK(first.compare(0, 13, "*3\r\n$3\r\nSET\r\n") == 0);
        first_record.store(true);
        CHECK(WaitUntil([&] { return settled.load(); }));
        authenticated_bytes = first.size();
        char bytes[record];
        for (;;) {
            const int got = SSL_read(ssl.get(), bytes, sizeof(bytes));
            if (got <= 0) {
                CHECK(SSL_get_error(ssl.get(), got) != SSL_ERROR_WANT_READ);
                break;
            }
            CHECK(static_cast<std::size_t>(got) == record);
            authenticated_bytes += static_cast<std::size_t>(got);
        }
    });
    net::Options options;
    options.socket_send_buffer = 16 * 1024;
    Host host({}, options);
    auto client = Client::Create(host.source, peer.address, TlsHandshake());
    CHECK(client);
    CHECK(host.Call([&] { return bbt_co_await client.value()->Connect(Until()); }));
    const std::string value(8 * 1024 * 1024, 'x');
    auto pending = host.Submit([&] { return bbt_co_await client.value()->Set("key", value, Until(350ms)); });
    CHECK(WaitUntil([&] { return first_record.load(); }));
    const auto result = Get(pending);
    settled.store(true);
    ExpectCode(result, ErrorCode::TimedOut);
    const auto sent = result.error().transferred_bytes;
    CHECK(sent >= record && sent < value.size() && sent % record == 0);
    CheckTlsError(result.error(), RequestPhase::Writing, sent);
    CloseTlsClient(host, client.value());
    peer.Join();
    CHECK(authenticated_bytes == sent);
    host.Finish();
}

void TlsLive()
{
    Host host;
    auto config = TlsHandshake();
    config.tls->certificate_file = TlsFile("client.pem");
    config.tls->private_key_file = TlsFile("client.key");
    config.protocol = redis::RedisProtocol::Resp3;
    config.database = 2;
    auto client = Client::Create(host.source, Loopback(RequiredPort("BBT_REDIS_TLS_PORT")), std::move(config));
    CHECK(client && host.Call([&] { return bbt_co_await client.value()->Connect(Until()); }));
    auto acquired = host.Call([&] { return bbt_co_await client.value()->AcquireSession(Until()); });
    CHECK(acquired);
    auto pipeline = acquired.value().BeginPipeline();
    CHECK(pipeline);
    std::string payload(36 * 1024, 'x');
    payload[16 * 1024] = '\0';
    CHECK(pipeline.value().Append({"ECHO", payload}));
    CHECK(pipeline.value().Append({"PING"}));
    const std::string echo_frame_header =
        std::string("*2\r\n$4\r\nECHO\r\n$") + std::to_string(payload.size()) + "\r\n";

    /*
     * transferred_bytes 按本项 RESP2 编码结算（docs/guides/redis-net.md）：ECHO 帧由
     * "*2\r\n$4\r\nECHO\r\n$<n>\r\n"、payload 与尾随 "\r\n" 组成，PING 帧即 kTlsPing。
     */
    const std::size_t echo_encoded = echo_frame_header.size() + payload.size() + 2;

    auto result = host.Call([&] { return bbt_co_await pipeline.value().Execute(Until()); });
    CHECK(result && result.value().items.size() == 2);
    const auto& items = result.value().items;
    CHECK(items[0].reply && items[0].reply->GetText() == payload);
    CHECK(items[1].reply && items[1].reply->GetText() == "PONG");
    CHECK(items[0].phase == RequestPhase::ReplyTerminal && items[1].phase == RequestPhase::ReplyTerminal);
    CHECK(items[0].transferred_bytes == echo_encoded);
    CHECK(items[1].transferred_bytes == kTlsPing.size());
    CHECK(acquired.value().Close());
    CloseTlsClient(host, client.value());
    host.Finish();
}

struct KeyUpdateTrace {
    unsigned sent_request{0};
    unsigned received_response{0};

    static void Observe(int sent, int, int type, const void* data, std::size_t size, SSL*, void* arg)
    {
        if (type != SSL3_RT_HANDSHAKE || size != 5) {
            return;
        }
        const auto* bytes = static_cast<const unsigned char*>(data);
        if (bytes[0] != SSL3_MT_KEY_UPDATE) {
            return;
        }
        auto& trace = *static_cast<KeyUpdateTrace*>(arg);
        if (sent && bytes[4] == SSL_KEY_UPDATE_REQUESTED) {
            ++trace.sent_request;
        } else if (!sent && bytes[4] == SSL_KEY_UPDATE_NOT_REQUESTED) {
            ++trace.received_response;
        }
    }
};

void TlsKeyUpdate()
{
    auto ctx = MakeTlsContext(false, TLS1_3_VERSION);
    Peer peer([&](int fd) {
        KeyUpdateTrace trace;
        auto ssl = AttachTlsPeer(ctx.get(), fd);
        SSL_set_msg_callback(ssl.get(), KeyUpdateTrace::Observe);
        SSL_set_msg_callback_arg(ssl.get(), &trace);
        CHECK(SSL_accept(ssl.get()) == 1 && SSL_version(ssl.get()) == TLS1_3_VERSION);
        CHECK(ReadTlsBytes(ssl.get(), kTlsPing.size()) == kTlsPing);

        /**
         * Send the post-handshake record while Redis is waiting for the first reply.
         */
        CHECK(SSL_key_update(ssl.get(), SSL_KEY_UPDATE_REQUESTED) == 1);
        CHECK(SSL_do_handshake(ssl.get()) == 1 && trace.sent_request == 1);
        SendTlsBytes(ssl.get(), "+PONG\r\n");

        /**
         * The client must answer the update before its next application record.
         */
        CHECK(ReadTlsBytes(ssl.get(), kTlsPing.size()) == kTlsPing);
        CHECK(trace.received_response == 1);
        SendTlsBytes(ssl.get(), "+PONG\r\n");
        ExpectTlsEnd(ssl.get());
    });

    Host host;
    auto made = Client::Create(host.source, peer.address, TlsHandshake());
    CHECK(made);
    auto client = std::move(made).value();
    host.Connect(client);
    for (const auto* stage : {"reply after peer KeyUpdate", "next command on updated TLS stream"}) {
        const auto ping = host.Call([&] { return bbt_co_await client->Ping(Until()); });
        if (!ping) {
            throw std::runtime_error(std::string(stage) + ": " + ping.error().message);
        }
    }
    CloseTlsClient(host, client);
    peer.Join();
    host.Finish();
}

void TlsCase(std::string_view mode)
{
    std::signal(SIGPIPE, SIG_IGN);
    if (mode == "timeout" || mode == "cancel" || mode == "close") {
        TlsHandshakeExit(mode);
    } else if (mode == "pool_repair") {
        TlsPoolRepair();
    } else if (mode == "redaction") {
        TlsAuthRedaction();
    } else if (mode == "partial_write") {
        TlsPartialWrite();
    } else if (mode == "key_update") {
        TlsKeyUpdate();
    } else if (mode == "live") {
        TlsLive();
    } else if (mode == "invalid_config") {
        TlsInvalidConfig();
    } else {
        TlsIdentity(mode);
    }
}
