/**
 * infra.consul：Consul HTTP adapter 的定向验收。
 * 覆盖两类证据，全部经真实网络栈（不 mock HTTP、不 mock JSON）：
 * 1) 参数/协议/关闭错误面：被拒绝的 agent 地址与注册字段、HTTP 非 2xx、非法
 * JSON、缺失或非法 X-Consul-Index、非法实例端口、critical 实例过滤、
 * 域外零接纳和封口后拒绝新操作——用自有 loopback 对端返回固定字节（对端只产生协议
 * 字节，不替代 Consul 语义）；
 * 2) 真后端闭环：以官方固定版 Consul（BBT_TEST_CONSUL_BIN，SHA256 已核）在
 * 本进程租用的动态端口上 -dev 启动，走真实注册/健康查询/阻塞查询 index/
 * 注销/空视图，并在 agent 停止后验证不可达在有限期限内失败。
 * 只管理本进程启动的 Consul 与本次租用的 loopback socket；结束/失败均经析构
 * 收口（SIGTERM → 有界等待 → SIGKILL 只作用于自己的子进程），不 pkill。
 */
#include "../http/TestSupport.hpp"
#include "../net/ProcessRuntimeTestMain.hpp"

#include <bbt/infra/consul/Client.hpp>
#include <bbt/infra/consul/detail/ClientState.hpp>
#include <bbt/infra/consul/detail/ClientTestAccess.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/net/Engine.hpp>

#ifdef BBT_CONSUL_TEST_WITH_MCP
#include <bbt/infra/mcp/JsonValue.hpp>
#endif

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

extern char** environ;

/**
 * 复用 http_net 的 Host/CHECK/Watchdog 夹具。
 */
using namespace http_net_test; // NOLINT
namespace consul = bbt::infra::consul;
namespace http = bbt::infra::http;

bbt_co_domain_only std::unique_lock<std::mutex> consul::ClientTestAccess::LockOperationAdmission(const Client& client)
{
    return std::unique_lock<std::mutex>(client.m_state->mutex);
}

namespace {

using std::chrono::milliseconds;
using namespace std::chrono_literals;

/**
 * 本套件含真实 Consul 启停与阻塞查询，固定 20s 的 http_net watchdog 不够，
 * 这里用同一个「超时仍判失败」的出口，但给出与 ctest TIMEOUT 一致的界。
 */
class BoundedWatchdog {
public:
    explicit BoundedWatchdog(std::chrono::milliseconds budget) :
        m_thread([this, budget] {
            std::unique_lock<std::mutex> lock(m_mutex);
            if (!m_cv.wait_for(lock, budget, [this] { return m_done; })) {
                std::cerr << "FAIL watchdog: bounded test did not finish\n" << std::flush;
                std::_Exit(3);
            }
        })
    {
    }

    ~BoundedWatchdog()
    {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_done = true;
        }
        m_cv.notify_one();
        m_thread.join();
    }

private:
    mutable std::mutex m_mutex;
    std::condition_variable m_cv;
    bool m_done{false};
    std::thread m_thread;
};

/**
 * 协程内休眠：用 CoWaiter 的到期唤醒让出 worker，而不是阻塞调度线程。
 */
void CoSleep(milliseconds duration)
{
    auto waiter = bbt::co::sync::CoWaiter::Create();
    CHECK(waiter);
    const auto status = waiter->WaitWithCallback({std::chrono::steady_clock::now() + duration}, [] { return true; });
    CHECK(status == bbt::co::WaitStatus::TimedOut);
}

/**
 * 关闭契约的观测时间戳：同一进程内单调可比，只用于比较「谁先返回」。
 */
long long NowMs()
{
    return std::chrono::duration_cast<milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

/**
 * 在本进程 Host 的调度器上执行一次 await，可选记录墙钟耗时（阻塞查询证据）。
 */
template <class F> auto Await(Host& host, F fn, long long* elapsed_ms = nullptr) -> decltype(fn())
{
    const auto start = std::chrono::steady_clock::now();
    auto future = host.Submit(std::move(fn));
    auto value = Get(future);
    if (elapsed_ms != nullptr) {
        *elapsed_ms = std::chrono::duration_cast<milliseconds>(std::chrono::steady_clock::now() - start).count();
    }
    return value;
}

int FreeTcpPort()
{
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    CHECK(fd >= 0);
    sockaddr_in local{};
    local.sin_family = AF_INET;
    local.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    local.sin_port = 0;
    CHECK(::bind(fd, reinterpret_cast<sockaddr*>(&local), sizeof(local)) == 0);
    socklen_t size = sizeof(local);
    CHECK(::getsockname(fd, reinterpret_cast<sockaddr*>(&local), &size) == 0);
    const int port = ntohs(local.sin_port);
    ::close(fd);
    return port;
}

/**
 * 真实 listener：Consul 的 TCP check 只有真端口才通过，测试据此区分健康实例。
 */
class ListenSocket {
public:
    ListenSocket()
    {
        m_fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        CHECK(m_fd >= 0);
        int one = 1;
        CHECK(::setsockopt(m_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) == 0);
        sockaddr_in local{};
        local.sin_family = AF_INET;
        local.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        CHECK(::bind(m_fd, reinterpret_cast<sockaddr*>(&local), sizeof(local)) == 0);
        CHECK(::listen(m_fd, 16) == 0);
        socklen_t size = sizeof(local);
        CHECK(::getsockname(m_fd, reinterpret_cast<sockaddr*>(&local), &size) == 0);
        m_port = ntohs(local.sin_port);
    }

    ~ListenSocket()
    {
        if (m_fd >= 0) {
            ::close(m_fd);
        }
    }

    ListenSocket(const ListenSocket&) = delete;
    ListenSocket& operator=(const ListenSocket&) = delete;

    std::uint16_t port() const noexcept { return m_port; }

private:
    int m_fd{-1};
    std::uint16_t m_port{0};
};

std::string RawResponse(
    int status,
    const std::string& reason,
    std::string body,
    std::vector<std::pair<std::string, std::string>> headers = {})
{
    std::string out = "HTTP/1.1 " + std::to_string(status) + " " + reason + "\r\n";
    out += "Content-Length: " + std::to_string(body.size()) + "\r\n";
    out += "Content-Type: application/json\r\n";
    out += "Connection: close\r\n";
    for (const auto& header : headers) {
        out += header.first + ": " + header.second + "\r\n";
    }
    out += "\r\n";
    out += body;
    return out;
}

/**
 * 固定应答的 loopback HTTP/1.1 对端：只产生协议字节（状态码/头/体），用来验证
 * adapter 对非 2xx、坏 JSON、缺 index 的映射；不参与任何 Consul 语义判断。
 */
class CannedPeer {
public:
    struct Recorded {
        std::string method;
        std::string target;
        std::string body;
    };

    explicit CannedPeer(std::string response, bool hold = false) :
        m_response(std::move(response)),
        m_hold(hold)
    {
        m_listener = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        CHECK(m_listener >= 0);
        int one = 1;
        CHECK(::setsockopt(m_listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) == 0);
        sockaddr_in local{};
        local.sin_family = AF_INET;
        local.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        CHECK(::bind(m_listener, reinterpret_cast<sockaddr*>(&local), sizeof(local)) == 0);
        CHECK(::listen(m_listener, 8) == 0);
        socklen_t size = sizeof(local);
        CHECK(::getsockname(m_listener, reinterpret_cast<sockaddr*>(&local), &size) == 0);
        m_port = ntohs(local.sin_port);
        m_thread = std::thread([this] { Loop(); });
    }

    ~CannedPeer() { Stop(); }

    CannedPeer(const CannedPeer&) = delete;
    CannedPeer& operator=(const CannedPeer&) = delete;

    std::string base_url() const { return "http://127.0.0.1:" + std::to_string(m_port); }

    std::vector<Recorded> requests() const
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_requests;
    }

    /**
     * hold 模式下：请求已被对端完整读出（在飞阶段成立）才返回 true。这是
     * 「先证明真实操作进入目标阶段，再触发关闭」的观测点，不是 sleep 猜时序。
     */
    bool WaitFirstRequest(milliseconds timeout = 5s)
    {
        return WaitUntil(
            [this] {
                std::lock_guard<std::mutex> lock(m_mutex);
                return m_received;
            },
            timeout);
    }

    /**
     * 放行被 hold 的响应；之后的回包时刻由 response_sent_at() 观测。
     */
    void Release()
    {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_released = true;
        }
        m_cv.notify_all();
    }

    long long response_sent_at() const
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_response_sent_at;
    }

    void RequestStop() noexcept
    {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            if (m_stopped) {
                return;
            }
            m_stopped = true;

            /**
             * hold 中的对端线程必须先被放行才能 join
             */
            m_released = true;
            if (m_conn >= 0) {
                ::shutdown(m_conn, SHUT_RDWR);
            }
        }
        m_cv.notify_all();
        ::shutdown(m_listener, SHUT_RDWR);
    }

    bbt_co_native_only void Stop() noexcept
    {
        RequestStop();
        if (m_thread.joinable()) {
            m_thread.join();
        }
        if (m_listener >= 0) {
            ::close(m_listener);
            m_listener = -1;
        }
    }

private:
    void Loop()
    {
        while (true) {
            {
                std::lock_guard<std::mutex> lock(m_mutex);
                if (m_stopped) {
                    return;
                }
            }
            pollfd pfd{m_listener, POLLIN, 0};
            if (::poll(&pfd, 1, 50) != 1) {
                continue;
            }
            const int fd = ::accept4(m_listener, nullptr, nullptr, SOCK_CLOEXEC);
            if (fd < 0) {
                continue;
            }
            {
                std::lock_guard<std::mutex> lock(m_mutex);
                m_conn = fd;
                if (m_stopped) {
                    ::close(fd);
                    m_conn = -1;
                    return;
                }
            }
            Serve(fd);
            {
                std::lock_guard<std::mutex> lock(m_mutex);
                if (m_conn == fd) {
                    m_conn = -1;
                }
            }
            ::close(fd);
        }
    }

    void Serve(int fd)
    {
        std::string buffer;
        char chunk[2048];
        while (buffer.find("\r\n\r\n") == std::string::npos) {
            const auto n = ::recv(fd, chunk, sizeof(chunk), 0);
            if (n <= 0) {
                return;
            }
            buffer.append(chunk, static_cast<std::size_t>(n));
            if (buffer.size() > 64 * 1024) {
                return;
            }
        }
        const auto head_end = buffer.find("\r\n\r\n");
        Recorded request;
        const std::string head = buffer.substr(0, head_end);
        const auto line_end = head.find("\r\n");
        const std::string request_line = head.substr(0, line_end);
        const auto sp1 = request_line.find(' ');
        const auto sp2 = request_line.find(' ', sp1 == std::string::npos ? 0 : sp1 + 1);
        if (sp1 == std::string::npos || sp2 == std::string::npos) {
            return;
        }
        request.method = request_line.substr(0, sp1);
        request.target = request_line.substr(sp1 + 1, sp2 - sp1 - 1);

        std::size_t content_length = 0;
        std::size_t pos = line_end == std::string::npos ? head.size() : line_end + 2;
        while (pos < head.size()) {
            const auto eol = head.find("\r\n", pos);
            const std::string line = head.substr(pos, eol == std::string::npos ? head.size() - pos : eol - pos);
            const auto colon = line.find(':');
            if (colon != std::string::npos) {
                std::string name = line.substr(0, colon);
                for (auto& c : name) {
                    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
                }
                if (name == "content-length") {
                    content_length = static_cast<std::size_t>(std::atoll(line.c_str() + colon + 1));
                }
            }
            if (eol == std::string::npos) {
                break;
            }
            pos = eol + 2;
        }
        std::string rest = buffer.substr(head_end + 4);
        while (rest.size() < content_length) {
            const auto n = ::recv(fd, chunk, sizeof(chunk), 0);
            if (n <= 0) {
                return;
            }
            rest.append(chunk, static_cast<std::size_t>(n));
        }
        request.body = rest.substr(0, content_length);
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_requests.push_back(request);
            m_received = true;
        }
        m_cv.notify_all();
        if (m_hold) {
            std::unique_lock<std::mutex> lock(m_mutex);
            m_cv.wait(lock, [this] { return m_released || m_stopped; });
            if (m_stopped) {
                return;
            }
        }
        std::string response;
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_response_sent_at = NowMs();
            response = m_response;
        }
        std::size_t offset = 0;
        while (offset < response.size()) {
            const auto n = ::send(fd, response.data() + offset, response.size() - offset, MSG_NOSIGNAL);
            if (n <= 0) {
                return;
            }
            offset += static_cast<std::size_t>(n);
        }
    }

    int m_listener{-1};
    int m_port{0};
    int m_conn{-1};
    std::string m_response;
    std::thread m_thread;
    mutable std::mutex m_mutex;
    std::condition_variable m_cv;
    bool m_stopped{false};
    bool m_hold{false};
    bool m_received{false};
    bool m_released{false};
    long long m_response_sent_at{0};
    std::vector<Recorded> m_requests;
};

/**
 * 自有 Consul agent 子进程：显式动态端口 + loopback 绑定 + 日志落文件；停止
 * 顺序为 SIGTERM → 有界等待 → SIGKILL，绝不触碰其它进程。
 */
class ConsulAgent {
public:
    ConsulAgent(std::string binary, std::filesystem::path data_dir) :
        m_binary(std::move(binary)),
        m_data_dir(std::move(data_dir))
    {
        m_http_port = FreeTcpPort();
        m_serf_lan = FreeTcpPort();
        m_serf_wan = FreeTcpPort();
        m_server = FreeTcpPort();
    }

    ~ConsulAgent() { Stop(); }

    ConsulAgent(const ConsulAgent&) = delete;
    ConsulAgent& operator=(const ConsulAgent&) = delete;

    bool Start()
    {
        std::filesystem::create_directories(m_data_dir);
        m_log_path = m_data_dir / "consul.log";
        std::vector<std::string> args{
            m_binary,
            "agent",
            "-dev",
            "-node=bbt-consul-test",
            "-bind=127.0.0.1",
            "-advertise=127.0.0.1",
            "-client=127.0.0.1",
            "-data-dir=" + m_data_dir.string(),
            "-http-port=" + std::to_string(m_http_port),
            "-serf-lan-port=" + std::to_string(m_serf_lan),
            "-serf-wan-port=" + std::to_string(m_serf_wan),
            "-server-port=" + std::to_string(m_server),
            "-dns-port=0",
            "-grpc-port=0",
            "-log-level=warn",
            "-disable-keyring-file",
            "-ui=false",
        };
        std::vector<char*> argv;
        argv.reserve(args.size() + 1);
        for (auto& arg : args) {
            argv.push_back(arg.data());
        }
        argv.push_back(nullptr);

        posix_spawn_file_actions_t actions;
        CHECK(posix_spawn_file_actions_init(&actions) == 0);
        CHECK(
            posix_spawn_file_actions_addopen(&actions, 1, m_log_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644) == 0);
        CHECK(posix_spawn_file_actions_adddup2(&actions, 1, 2) == 0);
        const int rc = posix_spawn(&m_pid, m_binary.c_str(), &actions, nullptr, argv.data(), environ);
        posix_spawn_file_actions_destroy(&actions);
        if (rc != 0) {
            m_pid = -1;
            return false;
        }
        return true;
    }

    int http_port() const noexcept { return m_http_port; }

    pid_t pid() const noexcept { return m_pid; }

    bool Alive() const
    {
        if (m_pid <= 0) {
            return false;
        }
        int status = 0;
        return ::waitpid(m_pid, &status, WNOHANG) == 0;
    }

    void Stop()
    {
        if (m_pid <= 0) {
            return;
        }
        ::kill(m_pid, SIGTERM);
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        int status = 0;
        while (std::chrono::steady_clock::now() < deadline) {
            const auto waited = ::waitpid(m_pid, &status, WNOHANG);
            if (waited == m_pid) {
                m_pid = -1;
                return;
            }
            if (waited < 0) {
                m_pid = -1;
                return;
            }
            TestPause(50ms);
        }
        ::kill(m_pid, SIGKILL);
        ::waitpid(m_pid, &status, 0);
        m_pid = -1;
    }

    std::string LogTail() const
    {
        std::ifstream file(m_log_path);
        std::string out;
        std::string line;
        while (std::getline(file, line)) {
            out += line;
            out.push_back('\n');
            if (out.size() > 4000) {
                out.erase(0, out.size() - 4000);
            }
        }
        return out;
    }

private:
    std::string m_binary;
    std::filesystem::path m_data_dir;
    std::filesystem::path m_log_path;
    pid_t m_pid{-1};
    int m_http_port{0};
    int m_serf_lan{0};
    int m_serf_wan{0};
    int m_server{0};
};

template <class F> bbt_co_native_only void WithCannedPeer(std::string response, bool hold, F fn)
{
    CannedPeer peer(std::move(response), hold);
    RunCo([&] { fn(peer); });
}

struct Fixture {
    std::shared_ptr<consul::Client> client;
};

bbt_co_domain_only Fixture MakeClient(
    Host& host,
    const std::string& agent_url,
    milliseconds request_timeout = 3s,
    milliseconds query_wait = 1s,
    std::string token = {})
{
    http::ClientOptions options;
    options.limits.max_connections = 8;
    options.SetTimeout(5s);
    auto created_http = http::Client::Create(host.source, std::move(options));
    CHECK(created_http);
    consul::Options consul_options;
    consul_options.agent_url = agent_url;
    consul_options.request_timeout = request_timeout;
    consul_options.query_wait = query_wait;
    consul_options.token = std::move(token);
    auto created = consul::Client::Create(std::move(created_http).value(), std::move(consul_options));
    CHECK(created);
    Fixture fixture;
    fixture.client = std::move(created).value();
    return fixture;
}

consul::ServiceRegistration Catalog(
    const std::string& id,
    std::uint16_t port,
    const std::string& name = "ecommerce-catalog")
{
    consul::ServiceRegistration registration;
    registration.id = id;
    registration.name = name;
    registration.address = "127.0.0.1";
    registration.port = port;
    registration.tags = {"rpc", "catalog"};
    return registration;
}

std::set<std::string> IdsOf(const consul::ServiceSnapshot& snapshot)
{
    std::set<std::string> ids;
    for (const auto& instance : snapshot.instances) {
        ids.insert(instance.id);
    }
    return ids;
}

void CaseValidation(Host& host)
{

    /**
     * agent 地址只接受 http + 数值 loopback。
     */
    for (const std::string url :
         {"https://127.0.0.1:8500",
          "http://localhost:8500",
          "http://10.0.0.1:8500",
          "http://127.0.0.1:0",
          "http://127.0.0.1:8500/v1",
          "127.0.0.1:8500"}) {
        http::ClientOptions options;
        auto created_http = http::Client::Create(host.source, std::move(options));
        CHECK(created_http);
        consul::Options consul_options;
        consul_options.agent_url = url;
        auto created = consul::Client::Create(std::move(created_http).value(), consul_options);
        CHECK(!created);
        CHECK(created.error().code == ErrorCode::InvalidArgument);
    }

    /**
     * 期限必须为正。
     */
    {
        http::ClientOptions options;
        auto created_http = http::Client::Create(host.source, std::move(options));
        CHECK(created_http);
        consul::Options consul_options;
        consul_options.agent_url = "http://127.0.0.1:8500";
        consul_options.request_timeout = 0ms;
        auto created = consul::Client::Create(std::move(created_http).value(), consul_options);
        CHECK(!created);
        CHECK(created.error().code == ErrorCode::InvalidArgument);
    }

    /**
     * 阻塞查询的 wait 必须给 wait/16 抖动和固定收尾余量留出空间。
     */
    {
        http::ClientOptions options;
        auto created_http = http::Client::Create(host.source, std::move(options));
        CHECK(created_http);
        consul::Options consul_options;
        consul_options.agent_url = "http://127.0.0.1:8500";
        consul_options.request_timeout = 3s;
        consul_options.query_wait = 3s;
        auto created = consul::Client::Create(std::move(created_http).value(), consul_options);
        CHECK(!created);
        CHECK(created.error().code == ErrorCode::InvalidArgument);
    }

    /**
     * 无 http Client 时拒绝。
     */
    {
        consul::Options consul_options;
        consul_options.agent_url = "http://127.0.0.1:8500";
        auto created = consul::Client::Create(nullptr, consul_options);
        CHECK(!created);
        CHECK(created.error().code == ErrorCode::InvalidArgument);
    }

    /**
     * 注册字段校验不触网（对端为未使用的 loopback 端口即可）。
     */
    {
        auto fixture = MakeClient(host, "http://127.0.0.1:" + std::to_string(FreeTcpPort()));
        const std::vector<consul::ServiceRegistration> invalid{
            Catalog("", 1234),
            Catalog("id-only", 0),
            Catalog("id-host", 1234, ""),
        };
        for (const auto& registration : invalid) {
            auto outcome = Await(host, [&] { return bbt_co_await fixture.client->Register(registration); });
            CHECK(!outcome);
            CHECK(outcome.error().code == ErrorCode::InvalidArgument);
        }
        consul::ServiceRegistration hostname = Catalog("id-hostname", 1234);
        hostname.address = "localhost";
        auto outcome = Await(host, [&] { return bbt_co_await fixture.client->Register(hostname); });
        CHECK(!outcome);
        CHECK(outcome.error().code == ErrorCode::InvalidArgument);
        auto deregister = Await(host, [&] { return bbt_co_await fixture.client->Deregister(""); });
        CHECK(!deregister);
        CHECK(deregister.error().code == ErrorCode::InvalidArgument);
        auto query = Await(host, [&] { return bbt_co_await fixture.client->HealthyInstances(""); });
        CHECK(!query);
        CHECK(query.error().code == ErrorCode::InvalidArgument);
        (void)fixture.client->Close();
    }
}

void CaseUnreachable(Host& host)
{
    auto fixture = MakeClient(host, "http://127.0.0.1:" + std::to_string(FreeTcpPort()), 1s, 0ms);
    long long elapsed = 0;
    auto query =
        Await(host, [&] { return bbt_co_await fixture.client->HealthyInstances("ecommerce-catalog"); }, &elapsed);
    CHECK(!query);
    CHECK(query.error().code == ErrorCode::TransportError);
    CHECK(elapsed < 2000);
    std::cout << "unreachable query elapsed_ms=" << elapsed << " code=" << static_cast<int>(query.error().code) << "\n";
    long long register_elapsed = 0;
    auto registered = Await(
        host, [&] { return bbt_co_await fixture.client->Register(Catalog("unreachable-1", 1234)); }, &register_elapsed);
    CHECK(!registered);
    CHECK(registered.error().code == ErrorCode::TransportError);
    CHECK(register_elapsed < 2000);
    (void)fixture.client->Close();
}

void CaseWireAndErrors(Host& host)
{

    /**
     * 1) 注册请求的真实 wire 形态：PUT 目标 + JSON 字段（含 TCP check）。
     */
    WithCannedPeer(RawResponse(200, "OK", ""), false, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url());
        auto registered =
            Await(host, [&] { return bbt_co_await fixture.client->Register(Catalog("catalog-1-pid-a", 18001)); });
        CHECK(registered);
        const auto requests = peer.requests();
        CHECK(requests.size() == 1);
        CHECK(requests[0].method == "PUT");
        CHECK(requests[0].target == "/v1/agent/service/register");
        CHECK(requests[0].body.find("\"ID\":\"catalog-1-pid-a\"") != std::string::npos);
        CHECK(requests[0].body.find("\"Name\":\"ecommerce-catalog\"") != std::string::npos);
        CHECK(requests[0].body.find("\"Port\":18001") != std::string::npos);
        CHECK(requests[0].body.find("\"TCP\":\"127.0.0.1:18001\"") != std::string::npos);
        CHECK(requests[0].body.find("\"DeregisterCriticalServiceAfter\":\"1m\"") != std::string::npos);
        (void)fixture.client->Close();
    });

    /**
     * 2) 非 2xx：TransportError + 保留状态码。
     */
    WithCannedPeer(RawResponse(500, "Internal Server Error", "boom"), false, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url());
        auto registered =
            Await(host, [&] { return bbt_co_await fixture.client->Register(Catalog("catalog-1", 18002)); });
        CHECK(!registered);
        CHECK(registered.error().code == ErrorCode::TransportError);
        CHECK(registered.error().backend_code == 500);
        CHECK(registered.error().message.find("500") != std::string::npos);
        (void)fixture.client->Close();
    });

    /**
     * 3) 合法健康响应：Service.Address 为空时回落 Node.Address；index 透传。
     */
    {
        const std::string body = "[{\"Node\":{\"Address\":\"127.0.0.1\"},"
                                 "\"Service\":{\"ID\":\"catalog-1\",\"Service\":\"ecommerce-catalog\","
                                 "\"Address\":\"\",\"Port\":19001},"
                                 "\"Checks\":[{\"Status\":\"passing\"}]}]";
        WithCannedPeer(RawResponse(200, "OK", body, {{"X-Consul-Index", "42"}}), false, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url());
        auto snapshot = Await(host, [&] { return bbt_co_await fixture.client->HealthyInstances("ecommerce-catalog"); });
        CHECK(snapshot);
        CHECK(snapshot.value().index == 42);
        CHECK(snapshot.value().instances.size() == 1);
        CHECK(snapshot.value().instances[0].id == "catalog-1");
        CHECK(snapshot.value().instances[0].name == "ecommerce-catalog");
        CHECK(snapshot.value().instances[0].address == "127.0.0.1");
        CHECK(snapshot.value().instances[0].port == 19001);

#ifdef BBT_CONSUL_TEST_WITH_MCP
        auto wire = bbt::infra::mcp::JsonValue::Parse(body, body.size(), 16);
        CHECK(wire && wire.value().IsArray());
        if (wire) {
            CHECK(wire.value().Size() == snapshot.value().instances.size());
        }
#endif

        /**
         * 阻塞查询参数：index 与 wait 都在 wire 上。
         */
        auto blocked =
            Await(host, [&] { return bbt_co_await fixture.client->HealthyInstances("ecommerce-catalog", 42); });
        CHECK(blocked);
        const auto requests = peer.requests();
        CHECK(requests.size() == 2);
        CHECK(requests[0].target == "/v1/health/service/ecommerce-catalog?passing=true");
        CHECK(requests[1].target == "/v1/health/service/ecommerce-catalog?passing=true&index=42&wait=1000ms");
        (void)fixture.client->Close();
        });
    }

    /**
     * 4) 缺少 X-Consul-Index / 非法 JSON / 非法端口 / 空 ID → ProtocolError。
     */
    {
        const std::vector<std::string> bad_responses{
            RawResponse(200, "OK", "[]"),
            RawResponse(200, "OK", "not-json", {{"X-Consul-Index", "7"}}),
            RawResponse(
                200,
                "OK",
                "[{\"Node\":{\"Address\":\"127.0.0.1\"},"
                "\"Service\":{\"ID\":\"c\",\"Service\":\"s\",\"Address\":\"127.0.0.1\","
                "\"Port\":0}}]",
                {{"X-Consul-Index", "7"}}),
            RawResponse(
                200,
                "OK",
                "[{\"Node\":{\"Address\":\"127.0.0.1\"},"
                "\"Service\":{\"ID\":\"\",\"Service\":\"s\",\"Address\":\"127.0.0.1\","
                "\"Port\":19002}}]",
                {{"X-Consul-Index", "7"}}),
            RawResponse(200, "OK", "{}", {{"X-Consul-Index", "7"}}),
        };
        for (const auto& response : bad_responses) {
            WithCannedPeer(response, false, [&](CannedPeer& peer) {
            auto fixture = MakeClient(host, peer.base_url());
            auto snapshot = Await(host, [&] { return bbt_co_await fixture.client->HealthyInstances("s"); });
            CHECK(!snapshot);
            CHECK(snapshot.error().code == ErrorCode::ProtocolError);
            (void)fixture.client->Close();
            });
        }
    }

    /**
     * 5) critical check 过滤：即使 agent 忽略 passing 也不会被当成可用目标。
     */
    {
        const std::string body = "[{\"Node\":{\"Address\":\"127.0.0.1\"},"
                                 "\"Service\":{\"ID\":\"critical-1\",\"Service\":\"ecommerce-catalog\","
                                 "\"Address\":\"127.0.0.1\",\"Port\":19003},"
                                 "\"Checks\":[{\"Status\":\"critical\"}]}]";
        WithCannedPeer(RawResponse(200, "OK", body, {{"X-Consul-Index", "9"}}), false, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url());
        auto snapshot = Await(host, [&] { return bbt_co_await fixture.client->HealthyInstances("ecommerce-catalog"); });
        CHECK(snapshot);
        CHECK(snapshot.value().instances.empty());
        (void)fixture.client->Close();
        });
    }

    /**
     * 6) 注销路径：id 必须百分号编码，不能被当成多级路径。
     */
    WithCannedPeer(RawResponse(200, "OK", ""), false, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url());
        auto deregistered = Await(host, [&] { return bbt_co_await fixture.client->Deregister("catalog/1 a+b"); });
        CHECK(deregistered);
        const auto requests = peer.requests();
        CHECK(requests.size() == 1);
        CHECK(requests[0].method == "PUT");
        CHECK(requests[0].target == "/v1/agent/service/deregister/catalog%2F1%20a%2Bb");
        (void)fixture.client->Close();
    });

    /**
     * 6b) 注销幂等：agent 对已不存在的 ID 返回 404，也算已注销。
     */
    WithCannedPeer(RawResponse(404, "Not Found", "Unknown service ID"), false, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url());
        auto deregistered = Await(host, [&] { return bbt_co_await fixture.client->Deregister("gone"); });
        CHECK(deregistered);
        (void)fixture.client->Close();
    });

    /**
     * 6c) 非 Consul 的 404 不能被误判为幂等注销成功。
     */
    WithCannedPeer(RawResponse(404, "Not Found", "proxy route missing"), false, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url());
        auto deregistered = Await(host, [&] { return bbt_co_await fixture.client->Deregister("gone"); });
        CHECK(!deregistered);
        CHECK(deregistered.error().code == ErrorCode::TransportError);
        (void)fixture.client->Close();
    });
}

void CaseOperationContext(Host& host)
{
    CannedPeer peer(RawResponse(200, "OK", "[]", {{"X-Consul-Index", "1"}}));
    NativeProbe::Run([&](NativeProbe& probe) {
    auto fixture = MakeClient(host, peer.base_url());
    auto& client = *fixture.client;

    auto expect_rejection = [&](ErrorCode expected) {
        for (const std::string id : {"native-gate", ""}) {
            const auto registered = bbt_co_await client.Register(Catalog(id, 1234));
            CHECK(!registered && registered.error().code == expected);
            const auto deregistered = bbt_co_await client.Deregister(id);
            CHECK(!deregistered && deregistered.error().code == expected);
            const auto snapshot = bbt_co_await client.HealthyInstances(id);
            CHECK(!snapshot && snapshot.error().code == expected);
        }
    };
    auto expect_native_rejection = [&] {
        probe.Call([&] {
        ExpectCode(client.Close(), ErrorCode::InvalidContext);
        ExpectCode(bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + 1s), ErrorCode::InvalidContext);
        std::future<void> caller;
        bool finished_before_unlock;
        {

            /* 锁住登记入口，要求域外调用仍能完成，以验证它从未尝试登记。 */
            const auto admission = consul::ClientTestAccess::LockOperationAdmission(client);
            caller = std::async(std::launch::async, [&] { expect_rejection(ErrorCode::InvalidContext); });
            finished_before_unlock = caller.wait_for(2s) == std::future_status::ready;
        }

        /**
         * 退出锁作用域后才报告失败，避免 future 析构持锁等待调用线程。
         */
        CHECK(finished_before_unlock);
        caller.get();
        });
        CHECK(!peer.WaitFirstRequest(200ms));
    };

    CHECK(!client.IsClosed());
    expect_native_rejection();
    CHECK(client.Close());
    CHECK(client.IsClosed());

    /**
     * 重复 Close 后仍按原执行域返回 InvalidContext 或 Closed。
     */
    CHECK(client.Close());
    expect_native_rejection();
    host.Call([&] { expect_rejection(ErrorCode::Closed); });
    CHECK(!peer.WaitFirstRequest(200ms));
    const auto stats = client.Stats();
    CHECK(stats.closed && stats.inflight == 0);
    CHECK(stats.register_total == 0 && stats.deregister_total == 0 && stats.query_total == 0);
    CHECK(stats.rejected_closed_total == 6);
    });
}

void CaseOffCoroutineDtorCleanup(Host& host)
{
    NativeProbe::Run([&](NativeProbe& probe) {
        auto created_http = http::Client::Create(host.source, {});
        CHECK(created_http);
        auto hcli = std::move(created_http).value();
        consul::Options options;
        options.agent_url = "http://127.0.0.1:8500";
        auto created = consul::Client::Create(hcli, std::move(options));
        CHECK(created);
        auto client = std::move(created).value();
        CHECK(client.use_count() == 1);
        CHECK(!hcli->IsClosed());

        probe.Call([&] {
            CHECK(!bbt::co::IsInCoroutineContext());
            client.reset();
        });

        CHECK(WaitUntil([&] { return hcli->IsClosed(); }, 2s));
    });
}

/**
 * 有限排空契约（Shutdown 与立即封口 Close 区分）：首个/并发/协程域 Shutdown 都等待已登记操作离开，
 * 并等专属 HTTP Client 的逻辑结算；Close 仅做立即封口不等待排空。每个子用例先让真实
 * HTTP 交换停在对端「已完整读出请求、尚未回包」的阶段，再触发 Shutdown：这样
 * 「Shutdown 返回时在飞操作是否已离开」可直接观测，不靠 sleep 猜时序。
 * 子用例各自记录结论、最后统一断言，便于一次运行同时暴露三类缺陷。
 */
void CaseCloseContract(Host& host)
{
    bool all_ok = true;
    auto expect = [&all_ok](bool condition, const char* what) {
        if (!condition) {
            all_ok = false;
            std::cout << "close_contract FAIL " << what << "\n";
        } else {
            std::cout << "close_contract ok " << what << "\n";
        }
    };
    const auto response = RawResponse(200, "OK", "[]", {{"X-Consul-Index", "7"}});

    /**
     * 1) 在途请求关闭：Shutdown 必须等在飞查询离开后才返回且返回成功。
     */
    WithCannedPeer(response, true, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url(), 3s, 0ms);
        auto& client = *fixture.client;
        std::atomic<long long> op_left_at{0};
        auto op = host.Submit([&] {
            auto snapshot = bbt_co_await client.HealthyInstances("ecommerce-catalog");
            op_left_at.store(NowMs());
            return snapshot;
        });
        CHECK(peer.WaitFirstRequest(5s));
        std::cout << "close_contract inflight request_received\n";

        std::atomic<long long> close_returned_at{0};
        auto closer = host.Submit([&] {
            auto res = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
            close_returned_at.store(NowMs());
            return res;
        });
        TestPause(300ms);
        expect(close_returned_at.load() == 0, "inflight: 300ms 时 Shutdown 未返回");

        /**
         * 累计 1.2s：越过旧实现 min(request_timeout, 1s) 的提前返回点。
         */
        TestPause(900ms);
        expect(close_returned_at.load() == 0, "inflight: 1.2s 时仍在等（旧实现此处已提前返回）");
        peer.Release();
        auto close_result = Get(closer);
        expect(static_cast<bool>(close_result), "inflight: Shutdown 排空成功返回");
        auto snapshot = Get(op);
        expect(static_cast<bool>(snapshot), "inflight: 在飞操作正常完成");
        const auto sent_at = peer.response_sent_at();
        expect(sent_at != 0, "inflight: 对端确实回过包");
        expect(close_returned_at.load() >= sent_at, "inflight: Shutdown 不早于回包");

        /**
         * 允许调度交接的毫秒级顺序差；旧实现的差距是 1s 等待上限与回包时刻之差。
         */
        expect(close_returned_at.load() + 50 >= op_left_at.load(), "inflight: Shutdown 不早于操作离开");
    });

    /**
     * 2) 并发 Shutdown：所有调用者等同一终态且均返回成功，第二个起不能提前返回。
     */
    WithCannedPeer(response, true, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url(), 3s, 0ms);
        auto& client = *fixture.client;
        auto op = host.Submit([&] { return bbt_co_await client.HealthyInstances("ecommerce-catalog"); });
        CHECK(peer.WaitFirstRequest(5s));
        std::cout << "close_contract concurrent request_received\n";

        std::atomic<long long> returned[3];
        for (auto& value : returned) {
            value.store(0);
        }
        std::vector<std::future<bbt::infra::result<void>>> closers;
        closers.reserve(3);
        for (int i = 0; i < 3; ++i) {
            closers.emplace_back(host.Submit([&client, &returned, i] {
                auto res = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
                returned[i].store(NowMs());
                return res;
            }));
        }
        auto none_returned = [&returned] {
            for (const auto& value : returned) {
                if (value.load() != 0) {
                    return false;
                }
            }
            return true;
        };
        TestPause(300ms);
        expect(none_returned(), "concurrent: 300ms 时无人返回（旧实现第二个调用立即返回）");
        TestPause(900ms);
        expect(none_returned(), "concurrent: 1.2s 时无人返回");
        peer.Release();
        bool all_ok = true;
        for (auto& closer : closers) {
            auto res = Get(closer);
            all_ok = all_ok && static_cast<bool>(res);
        }
        expect(all_ok, "concurrent: 三个并发 Shutdown 均返回成功");
        auto snapshot = Get(op);
        expect(static_cast<bool>(snapshot), "concurrent: 在飞操作正常完成");
        const auto sent_at = peer.response_sent_at();
        bool all_after_response = true;
        for (const auto& value : returned) {
            all_after_response = all_after_response && value.load() >= sent_at;
        }
        expect(all_after_response, "concurrent: 三个 Shutdown 都不早于回包");
        expect(client.IsClosed(), "concurrent: 收口后 IsClosed");
    });

    /**
     * 3) 协程中 Shutdown：必须协作挂起而不是占住 Processer 线程，否则在飞操作没有
     * worker 可恢复（两个并发 Shutdown 足以占满本套件的 2 个 Processer）。
     */
    WithCannedPeer(response, true, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url(), 3s, 0ms);
        auto& client = *fixture.client;
        std::atomic<long long> op_left_at{0};
        auto op = host.Submit([&] {
            auto snapshot = bbt_co_await client.HealthyInstances("ecommerce-catalog");
            op_left_at.store(NowMs());
            return snapshot;
        });
        CHECK(peer.WaitFirstRequest(5s));
        std::cout << "close_contract coroutine request_received\n";

        std::atomic<bool> stop_ticker{false};
        std::atomic<int> ticks{0};
        auto ticker = host.Submit([&] {
            while (!stop_ticker.load(std::memory_order_relaxed)) {
                CoSleep(5ms);
                ticks.fetch_add(1, std::memory_order_relaxed);
            }
            return true;
        });
        std::atomic<long long> first_close_at{0};
        std::atomic<long long> second_close_at{0};
        std::atomic<bool> close_in_coroutine{false};
        auto first = host.Submit([&] {
            close_in_coroutine.store(bbt::co::IsInCoroutineContext());
            auto res = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
            first_close_at.store(NowMs());
            return static_cast<bool>(res);
        });
        auto second = host.Submit([&] {
            auto res = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
            second_close_at.store(NowMs());
            return static_cast<bool>(res);
        });
        const auto tick_deadline = std::chrono::steady_clock::now() + 2s;
        while (ticks.load() < 20 && std::chrono::steady_clock::now() < tick_deadline) {
            TestPause(5ms);
        }
        expect(ticks.load() >= 20, "coroutine: Shutdown 等待期间调度器继续推进其它协程");
        expect(first_close_at.load() == 0 && second_close_at.load() == 0, "coroutine: 两个 Shutdown 均未提前返回");
        peer.Release();

        /**
         * Get 有 5s 界：若 Shutdown 在协程里阻塞等待，两个 worker 会被占满，这里
         * 有界失败而不是挂住整个测试进程。
         */
        CHECK(Get(first));
        CHECK(Get(second));
        auto snapshot = Get(op);
        expect(static_cast<bool>(snapshot), "coroutine: 在飞操作正常完成");
        expect(close_in_coroutine.load(), "coroutine: Shutdown 确实在协程上下文内调用");
        const auto sent_at = peer.response_sent_at();
        expect(
            first_close_at.load() >= sent_at && second_close_at.load() >= sent_at,
            "coroutine: 两个 Shutdown 都不早于回包");
        expect(first_close_at.load() + 50 >= op_left_at.load(), "coroutine: Shutdown 不早于操作离开");
        stop_ticker.store(true);
        CHECK(Get(ticker));
    });

    /**
     * 预取消的 Shutdown 返回 Cancelled，不占住 worker，也不替在途操作结算。
     */
    WithCannedPeer(response, true, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url(), 3s, 0ms);
        auto& client = *fixture.client;
        std::atomic<long long> op_left_at{0};
        auto op = host.Submit([&] {
            auto snapshot = bbt_co_await client.HealthyInstances("ecommerce-catalog");
            op_left_at.store(NowMs());
            return snapshot;
        });
        CHECK(peer.WaitFirstRequest(5s));
        std::cout << "close_contract cancel request_received\n";

        std::atomic<bool> stop_ticker{false};
        std::atomic<int> ticks{0};
        auto ticker = host.Submit([&] {
            while (!stop_ticker.load(std::memory_order_relaxed)) {
                CoSleep(5ms);
                ticks.fetch_add(1, std::memory_order_relaxed);
            }
            return true;
        });

        /*
         * 预取消：统一关闭等待把取消如实映射为 Cancelled（不空转重试、不伪造
         * 进度）；封口已生效，在途责任仍由后续逻辑等待结算。
         */
        std::optional<bbt::infra::result<void>> first_result;
        std::optional<bbt::infra::result<void>> second_result;
        auto first = host.Submit([&] {
            g_bbt_tls_coroutine_co->RequestCancel();
            first_result.emplace(
                bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{3}));
            return true;
        });
        auto second = host.Submit([&] {
            g_bbt_tls_coroutine_co->RequestCancel();
            second_result.emplace(
                bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{3}));
            return true;
        });
        const auto tick_deadline = std::chrono::steady_clock::now() + 2s;
        while (ticks.load() < 20 && std::chrono::steady_clock::now() < tick_deadline) {
            TestPause(5ms);
        }
        expect(ticks.load() >= 20, "cancel: 关闭等待期间调度器继续推进其它协程");
        CHECK(Get(first));
        CHECK(Get(second));
        expect(first_result.has_value() && second_result.has_value(), "cancel: 两个预取消 Shutdown 都返回");
        expect(
            first_result && !*first_result && first_result->error().code == ErrorCode::Cancelled,
            "cancel: 预取消如实返回 Cancelled");
        expect(
            second_result && !*second_result && second_result->error().code == ErrorCode::Cancelled,
            "cancel: 第二个预取消同样返回 Cancelled");
        expect(client.IsClosed(), "cancel: 封口已生效");
        auto still = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::milliseconds{100});
        expect(!still && still.error().code == ErrorCode::TimedOut, "cancel: 在途未归零时 Shutdown TimedOut");

        peer.Release();
        auto snapshot = Get(op);
        expect(static_cast<bool>(snapshot), "cancel: 在飞操作正常完成");
        auto stopped = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
        expect(static_cast<bool>(stopped), "cancel: 归零后逻辑收尾");
        stop_ticker.store(true);
        CHECK(Get(ticker));
    });

    /**
     * 4) 受管协程内 Shutdown 到期只报 TimedOut 并保留在途责任；
     * 放行后同对象 Shutdown 成功，首因固定。
     */
    WithCannedPeer(response, true, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url(), 3s, 0ms);
        auto& client = *fixture.client;
        auto op = host.Submit([&] { return bbt_co_await client.HealthyInstances("ecommerce-catalog"); });
        CHECK(peer.WaitFirstRequest(5s));

        /**
         * 需要等待却没有有限绝对期限的两种组合都在副作用前拒绝——不封口、
         * 无首因；随后的合法关闭仍能工作。
         */
        auto unbounded = bbt_co_await client.Shutdown(bbt::co::Deadline::max());
        expect(
            !unbounded && unbounded.error().code == ErrorCode::InvalidArgument,
            "options: 无期限 Graceful → InvalidArgument");
        expect(!client.IsClosed() && !client.CloseReason().has_value(), "options: 校验失败不封口");

        const auto begin = NowMs();
        auto graceful = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::milliseconds{300});
        const auto elapsed = NowMs() - begin;
        expect(!graceful && graceful.error().code == ErrorCode::TimedOut, "options: Graceful 到期 TimedOut");
        expect(elapsed >= 250, "options: Graceful 确实等满期限");
        expect(client.IsClosed(), "options: 到期仍封口");
        expect(client.CloseReason().has_value(), "options: 首因可读");
        auto still = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::milliseconds{100});
        expect(!still && still.error().code == ErrorCode::TimedOut, "options: 在途未归零时 Shutdown TimedOut");

        peer.Release();
        auto snapshot = Get(op);
        expect(static_cast<bool>(snapshot), "options: 在飞操作正常完成");

        /* Shutdown 只等本层与专属 HTTP Client 的逻辑责任结算。 */
        auto settled_options = std::chrono::steady_clock::now() + std::chrono::seconds{2};
        auto settled = bbt_co_await client.Shutdown(settled_options);
        expect(static_cast<bool>(settled), "options: 归零后 Shutdown 成功");
        auto stopped = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
        expect(static_cast<bool>(stopped), "options: 专属 HTTP Client 逻辑结算");
        const auto reason = client.CloseReason();
        expect(reason.has_value(), "options: 收口后首因仍可读");
        auto again = client.Close();
        expect(static_cast<bool>(again), "options: 幂等再关闭");
        expect(client.CloseReason().value().message == reason.value().message, "options: 首因不被覆盖");
    });

    /**
     * 5) 所有操作的完整请求到达 peer 后才 Immediate：强制关闭专属 HTTP，
     * 上层只收到关闭终态，迟到的成功不再交付。含 Graceful 超时后的显式升级。
     */
    for (int operation = 0; operation != 3; ++operation) {
        WithCannedPeer(response, true, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url(), 3s, 0ms);
        auto& client = *fixture.client;
        auto op = host.Submit([&]() -> result<void> {
            if (operation == 1)
                return bbt_co_await client.Register(Catalog("closing", 1234));
            if (operation == 2)
                return bbt_co_await client.Deregister("closing");
            auto snapshot = bbt_co_await client.HealthyInstances("ecommerce-catalog");
            return snapshot ? result<void>::ok() : result<void>::err(snapshot.error());
        });
        CHECK(peer.WaitFirstRequest(5s));

        if (operation == 1) {
            auto timed = bbt_co_await client.Shutdown(std::chrono::steady_clock::now());
            expect(!timed && timed.error().code == ErrorCode::TimedOut, "options: upgrade retains pending operation");
        }
        const auto begin = NowMs();
        auto immediate = client.Close();
        const auto elapsed = NowMs() - begin;
        expect(static_cast<bool>(immediate), "options: Immediate 成功");
        expect(elapsed < 500, "options: Immediate 不等回包");
        expect(client.IsClosed(), "options: Immediate 后即封口");

        /**
         * 封口后新操作被拒（首因附在错误上）。
         */
        auto rejected = Await(host, [&] { return bbt_co_await client.HealthyInstances("ecommerce-catalog"); });
        expect(!rejected && rejected.error().code == ErrorCode::Closed, "options: 封口后不再接纳");

        /**
         * peer 尚未回包，HTTP 关闭必须主动打断 await；随后才放行迟到成功。
         */
        auto snapshot = Get(op);
        expect(
            !snapshot && snapshot.error().code == ErrorCode::Closed, "options: Immediate suppresses inflight success");
        const auto first_reason = client.CloseReason();
        CHECK(client.Close(MakeError(ErrorCode::Unavailable, "later close")));
        expect(first_reason && client.CloseReason()->message == first_reason->message, "options: first cause retained");
        peer.Release();
        auto stopped = bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + std::chrono::seconds{5});
        expect(static_cast<bool>(stopped), "options: Immediate 后逻辑收尾可达");
        });
    }

    /**
     * 响应已完整返回，候选结果已产生但尚未交付。屏障固定这个窗口，
     * 证明 Immediate 不仅抑制成功，也覆盖状态、index、JSON 和实例错误。
     */
    const std::vector<std::string> delivery_responses{
        RawResponse(500, "Internal Server Error", "boom"),
        RawResponse(200, "OK", "[]"),
        RawResponse(200, "OK", "[]", {{"X-Consul-Index", "invalid"}}),
        RawResponse(200, "OK", "not-json", {{"X-Consul-Index", "7"}}),
        RawResponse(200, "OK", "{}", {{"X-Consul-Index", "7"}}),
        RawResponse(200, "OK", "[false]", {{"X-Consul-Index", "7"}}),
        RawResponse(200, "OK", R"([{"Service":{"ID":"c","Port":0}}])", {{"X-Consul-Index", "7"}}),
        RawResponse(200, "OK", "[]", {{"X-Consul-Index", "7"}}),
    };
    for (const auto& wire_response : delivery_responses) {
        WithCannedPeer(wire_response, false, [&](CannedPeer& peer) {
        auto fixture = MakeClient(host, peer.base_url(), 3s, 0ms);
        auto& client = *fixture.client;
        auto pause = consul::ClientTestAccess::PauseHealthDelivery(client);
        auto op = host.Submit([&] { return bbt_co_await client.HealthyInstances("s"); });
        CHECK(WaitUntil([&] { return pause->reached.load(std::memory_order_acquire); }, 5s));
        CHECK(op.wait_for(0ms) != std::future_status::ready);

        const auto first = MakeError(ErrorCode::Unavailable, "health delivery first close");
        auto graceful =
            host.Submit([&] { return bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + 5s, first); });
        CHECK(WaitUntil([&] { return client.IsClosed(); }, 2s));
        CHECK(client.Close(MakeError(ErrorCode::Closed, "later immediate")));
        CHECK(Ready(graceful, 1s));
        auto interrupted = Get(graceful);
        CHECK(!interrupted && interrupted.error().code == first.code);
        CHECK(!interrupted && interrupted.error().message == first.message);
        CHECK(client.CloseReason()->code == first.code);
        CHECK(client.CloseReason()->message == first.message);
        CHECK(op.wait_for(0ms) != std::future_status::ready);
        auto release = std::chrono::steady_clock::now();
        auto pending = Await(host, [&] { return bbt_co_await client.Shutdown(release); });
        CHECK(!pending && pending.error().code == ErrorCode::TimedOut);
        auto co_pending =
            Await(host, [&] { return bbt_co_await client.Shutdown(std::chrono::steady_clock::now() + 20ms); });
        CHECK(!co_pending && co_pending.error().code == ErrorCode::TimedOut);

        pause->resume->Notify();
        auto snapshot = Get(op);
        CHECK(!snapshot);
        CHECK(snapshot.error().code == first.code);
        CHECK(snapshot.error().message == first.message);
        release = std::chrono::steady_clock::now() + 5s;
        CHECK(Await(host, [&] { return bbt_co_await client.Shutdown(release); }));
        CHECK(Await(host, [&] { return bbt_co_await client.Shutdown(release); }));
        std::cout << "health delivery: response parsed, Immediate retained first cause, logical close complete\n";
        });
    }

    CHECK(all_ok);
}

bool WaitReady(Host& host, consul::Client& client)
{
    const auto deadline = std::chrono::steady_clock::now() + 25s;
    int attempts = 0;
    while (std::chrono::steady_clock::now() < deadline) {
        auto probe = Await(host, [&] { return bbt_co_await client.HealthyInstances("__bbt_consul_ready__"); });
        if (probe) {
            return true;
        }
        CHECK(probe.error().code == ErrorCode::TransportError || probe.error().code == ErrorCode::TimedOut);
        Await(host, [&] {
            CoSleep(100ms);
            return true;
        });
        ++attempts;
    }
    std::cout << "readiness attempts=" << attempts << "\n";
    return false;
}

/**
 * 有限轮询取快照：轮询只是等待 agent 视图收敛，不是用固定 sleep 冒充同步。
 */
consul::ServiceSnapshot WaitForCount(
    Host& host,
    consul::Client& client,
    const std::string& service,
    std::size_t expected,
    milliseconds timeout = 5s)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    consul::ServiceSnapshot last;
    while (std::chrono::steady_clock::now() < deadline) {
        auto snapshot = Await(host, [&] { return bbt_co_await client.HealthyInstances(service, last.index); });
        CHECK(snapshot);
        last = std::move(snapshot.value());
        if (last.instances.size() == expected) {
            return last;
        }
        Await(host, [&] {
            CoSleep(100ms);
            return true;
        });
    }
    CHECK(last.instances.size() == expected);
    return last;
}

void CaseLive(Host& host, const std::string& binary)
{
    const auto root = std::filesystem::temp_directory_path() / ("bbt-consul-live-" + std::to_string(::getpid()));

    struct Cleanup {
        std::filesystem::path path;

        ~Cleanup()
        {
            std::error_code ec;
            std::filesystem::remove_all(path, ec);
        }
    } cleanup{root};

    ConsulAgent agent(binary, root);
    const bool started = agent.Start();
    CHECK(started);
    std::cout << "consul pid=" << agent.pid() << " http_port=" << agent.http_port() << "\n";

    ListenSocket catalog_a;
    ListenSocket catalog_b;
    ListenSocket catalog_c;

    /**
     * 无监听者 → TCP check 必 critical
     */
    const int dead_port = FreeTcpPort();

    RunCo([&] {
        auto fixture = MakeClient(host, "http://127.0.0.1:" + std::to_string(agent.http_port()), 3s, 1s);
        auto& client = *fixture.client;
        const bool ready = WaitReady(host, client);
        if (!ready) {
            std::cerr << "consul did not become ready, log tail:\n" << agent.LogTail() << "\n";
            std::cerr << "binary=" << binary << "\n";
        }
        CHECK(ready);

        /**
         * 三实例：两个端口真实可达，一个端口不可达（用于健康过滤证据）。
         */
        CHECK(Await(host, [&] {
            return bbt_co_await client.Register(
                Catalog("catalog-1-" + std::to_string(::getpid()) + "-a", catalog_a.port()));
        }));
        CHECK(Await(host, [&] {
            return bbt_co_await client.Register(
                Catalog("catalog-2-" + std::to_string(::getpid()) + "-b", catalog_b.port()));
        }));
        CHECK(Await(host, [&] {
            return bbt_co_await client.Register(
                Catalog("catalog-3-" + std::to_string(::getpid()) + "-c", static_cast<std::uint16_t>(dead_port)));
        }));

        /**
         * 刚注册时 TCP check 还没首探，passing 视图可以合法为空——这次即时查询
         * 是「注册 ≠ 健康」的证据，不拿它做断言（时序取决于 agent 首探）。
         */
        long long immediate_elapsed = 0;
        auto immediate =
            Await(host, [&] { return bbt_co_await client.HealthyInstances("ecommerce-catalog"); }, &immediate_elapsed);
        CHECK(immediate);
        CHECK(immediate.value().index >= 1);
        std::cout << "live immediate_query index=" << immediate.value().index
                  << " instances=" << immediate.value().instances.size() << " elapsed_ms=" << immediate_elapsed << "\n";

        /**
         * 等真实 TCP check 通过：只有端口可达的两个实例能进入 passing 视图，
         * 端口不可达的 catalog-3 必须始终缺席（健康过滤证据）。
         */
        auto first = WaitForCount(host, client, "ecommerce-catalog", 2, 10s);
        const std::uint64_t index0 = first.index;
        CHECK(index0 >= immediate.value().index);
        CHECK(IdsOf(first).count("catalog-3-" + std::to_string(::getpid()) + "-c") == 0);
        for (const auto& instance : first.instances) {
            CHECK(instance.name == "ecommerce-catalog");
            CHECK(instance.address == "127.0.0.1");
        }
        std::cout << "live healthy_view index=" << index0 << " instances=" << first.instances.size() << "\n";

        /**
         * 阻塞查询：同 index 重问应停住约 wait 而不是立即返回，且视图不变。
         */
        long long blocking_elapsed = 0;
        auto blocked = Await(
            host, [&] { return bbt_co_await client.HealthyInstances("ecommerce-catalog", index0); }, &blocking_elapsed);
        CHECK(blocked);
        CHECK(blocked.value().index >= index0);
        CHECK(blocked.value().instances.size() == 2);
        CHECK(blocking_elapsed >= 700);
        std::cout << "live blocking_query index=" << blocked.value().index << " elapsed_ms=" << blocking_elapsed
                  << "\n";

        /**
         * 扩容：新增实例后视图从 2 变 3，index 前进（不是每轮都刷新）。
         */
        const std::uint64_t index1 = blocked.value().index;
        CHECK(Await(host, [&] {
            return bbt_co_await client.Register(
                Catalog("catalog-4-" + std::to_string(::getpid()) + "-d", catalog_c.port()));
        }));
        auto grown = WaitForCount(host, client, "ecommerce-catalog", 3);
        CHECK(grown.index > index1);
        std::cout << "live after_register index=" << grown.index << " instances=" << grown.instances.size() << "\n";

        /**
         * 退出：注销一个实例后不再出现在 passing 视图里。
         */
        CHECK(Await(
            host, [&] { return bbt_co_await client.Deregister("catalog-1-" + std::to_string(::getpid()) + "-a"); }));
        auto shrunk = WaitForCount(host, client, "ecommerce-catalog", 2);
        CHECK(shrunk.index > grown.index);
        CHECK(IdsOf(shrunk).count("catalog-1-" + std::to_string(::getpid()) + "-a") == 0);
        std::cout << "live after_deregister index=" << shrunk.index << " instances=" << shrunk.instances.size() << "\n";

        /**
         * 空视图：全部注销后是合法空列表，不是错误也不保留旧实例。
         */
        CHECK(Await(
            host, [&] { return bbt_co_await client.Deregister("catalog-2-" + std::to_string(::getpid()) + "-b"); }));
        CHECK(Await(
            host, [&] { return bbt_co_await client.Deregister("catalog-3-" + std::to_string(::getpid()) + "-c"); }));
        CHECK(Await(
            host, [&] { return bbt_co_await client.Deregister("catalog-4-" + std::to_string(::getpid()) + "-d"); }));
        auto empty = WaitForCount(host, client, "ecommerce-catalog", 0);
        CHECK(empty.index > shrunk.index);
        std::cout << "live empty_view index=" << empty.index << " instances=0\n";

        /**
         * 幂等注销 + 未知服务查询。
         */
        CHECK(Await(
            host, [&] { return bbt_co_await client.Deregister("catalog-2-" + std::to_string(::getpid()) + "-b"); }));
        auto unknown = Await(host, [&] { return bbt_co_await client.HealthyInstances("no-such-service"); });
        CHECK(unknown);
        CHECK(unknown.value().instances.empty());
        CHECK(unknown.value().index >= 1);

        (void)client.Close();
        CHECK(client.IsClosed());
        auto after_close = Await(host, [&] { return bbt_co_await client.Register(Catalog("after-close-live", 1234)); });
        CHECK(!after_close);
        CHECK(after_close.error().code == ErrorCode::Closed);
    });

    /**
     * 真实后端退出：有限期限内明确失败，不无限重试。
     */
    agent.Stop();
    CHECK(!agent.Alive());
    RunCo([&] {
        auto fixture = MakeClient(host, "http://127.0.0.1:" + std::to_string(agent.http_port()), 1s, 0ms);
        long long elapsed = 0;
        auto query =
            Await(host, [&] { return bbt_co_await fixture.client->HealthyInstances("ecommerce-catalog"); }, &elapsed);
        CHECK(!query);
        CHECK(query.error().code == ErrorCode::TransportError);
        CHECK(elapsed < 2000);
        std::cout << "live after_stop elapsed_ms=" << elapsed << " code=" << static_cast<int>(query.error().code)
                  << "\n";
        (void)fixture.client->Close();
    });
}

int Run(int argc, char** argv)
{
    enum class Mode { all, protocol, live };
    Mode mode = Mode::all;
    if (argc == 2 && std::string(argv[1]) == "--protocol") {
        mode = Mode::protocol;
    } else if (argc == 2 && std::string(argv[1]) == "--live") {
        mode = Mode::live;
    } else if (argc != 1) {
        std::cerr << "usage: Test_infra_consul [--protocol|--live]\n";
        return 2;
    }
    g_bbt_coroutine_config->m_cfg_static_thread_num = 2;
    g_bbt_coroutine_config->m_cfg_stack_size = 192 * 1024;
    g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
    g_scheduler->Start();
    {

        /**
         * 延迟初始化后的稳定基线（对齐 http_net/redis_net 夹具的做法）。
         */
        Host warm;
        CHECK(warm.Call([] {
            CoSleep(5ms);
            return true;
        }));
    }
    BoundedWatchdog watchdog(180s);
    const auto sockets_base = SocketCount();
    {
        Host host;
        if (mode != Mode::live) {
            ExpectCode(consul::Client::Create(nullptr, {}), ErrorCode::InvalidContext);
            RunCo([&] {
                CaseValidation(host);
                CaseUnreachable(host);
            });
            CaseWireAndErrors(host);
            CaseOperationContext(host);
            CaseOffCoroutineDtorCleanup(host);
            CaseCloseContract(host);
        }
        if (mode != Mode::protocol) {
            const char* binary = std::getenv("BBT_TEST_CONSUL_BIN");
            if (binary == nullptr || *binary == '\0') {
                std::cout << "skip: BBT_TEST_CONSUL_BIN 未设置，真后端用例未执行\n";
                host.Finish();
                return 77;
            }
            std::error_code ec;
            if (!std::filesystem::is_regular_file(binary, ec) || ::access(binary, X_OK) != 0) {
                std::cerr << "FAIL: BBT_TEST_CONSUL_BIN 必须指向可执行的 Consul 文件\n";
                host.Finish();
                return 1;
            }
            CaseLive(host, binary);
        }
        host.Finish();
    }
    CHECK(WaitUntil([&] { return SocketCount() <= sockets_base; }));
    std::cout << "infra_consul_test PASS\n";
    return 0;
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    return bbt_net_test::RunTestProcessExit([&] {
        try {
            return Run(argc, argv);
        } catch (const std::exception& error) {
            std::cerr << "infra_consul_test exception: " << error.what() << '\n';
            return 1;
        }
    });
}
