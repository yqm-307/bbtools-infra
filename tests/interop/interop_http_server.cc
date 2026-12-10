/**
 * MCP 互操作 harness 的 HTTP 侧 server（tests/interop，非 CTest 用例）。
 *
 * Co-only 消费入口：bbtco_main 在 Engine Idle 阶段装配 McpServer 与 HTTP
 * transport，发布共享 Engine 后由入口 native host hook 调一次 Engine::Run；
 * 主任务用 Engine::CoWaitRunning 等 Running。业务侧不建线程、不 join。
 *
 * 与 examples/mcp_http 的差别只为本 harness 的断言服务，不改变协议行为：
 *   - 注册 echo 工具（带 input/output schema），供 SDK 侧验证 tools list+call、
 *     结构化输出与输出校验；
 *   - 启动时主动尝试注册两个坏工具（非法 schema、未映射外部 $ref）并要求被拒，
 *     用于证明注册期 fail-closed；
 *   - handler 入口即计数（structured 的 count），用于证明非法入参被拦在 handler
 *     之外：一旦有非法入参进到 handler，后续合法调用的 count 会跳号；
 *   - message == "bbt-probe-bad-output" 时产出违反 output schema 的内容，
 *     用于证明运行期输出校验以 -32603 拒绝。
 *
 * 怎么跑（详见 tests/interop/README.md）：直接启动，无参数；就绪即打印
 *   mcp-interop: listening http://127.0.0.1:<port>/mcp
 * mcp_sdk_check.py / trace_modern_http.py / tool_boundaries.py 解析该行取端口。
 * 收口失败（transport Close 未成功）退出码 1，成功 0。
 */
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/Result.hpp>
#include <bbt/infra/mcp/JsonValue.hpp>
#include <bbt/infra/mcp/McpHttpTransport.hpp>
#include <bbt/infra/mcp/McpServer.hpp>
#include <bbt/infra/mcp/McpTypes.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpServer.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace mcp = bbt::infra::mcp;
namespace net = bbt::infra::net;
using namespace std::chrono_literals;

namespace {

volatile std::sig_atomic_t g_stop = 0;

void OnStopSignal(int)
{
    g_stop = 1;
}

/**
 * 入口宿主闸门：主任务在 Idle 装配完成后发布 Engine 与 Run 配置；host hook 在
 * native 主线程等发布后调用一次 Run；主任务结束由 OnMainTaskDone 关引擎。
 */
struct HostGate {
    std::mutex mutex;
    std::condition_variable cv;
    bool published{false};
    bool main_done{false};
    std::shared_ptr<net::Engine> engine;
    net::EngineConfig config;
};

HostGate g_gate;

/**
 * Start 前冻结 runtime 配置；bbtco_main 与所有业务任务都在受管协程域内。
 */
void setup_runtime()
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_bbt_coroutine_config->m_cfg_stack_size = 128 * 1024;
    g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
}

/**
 * 装配等待与 host hook 的发布等待同量级：慢机器上不给「恰好够」的余量。
 */
bbt::coroutine::Deadline Soon()
{
    return std::chrono::steady_clock::now() + 10s;
}

bbt::infra::result<mcp::ResourceResult> EchoResource(const mcp::RequestContext&, const std::string& uri)
{
    auto content = mcp::ResourceContents::Text(uri, "text/plain", "echo:" + uri);
    if (!content)
        return bbt::infra::result<mcp::ResourceResult>::err(content.error());
    mcp::ResourceResult out;
    out.contents.push_back(content.value());
    return bbt::infra::result<mcp::ResourceResult>::ok(std::move(out));
}

bbt::infra::result<mcp::PromptResult> EchoPrompt(const mcp::RequestContext&, const mcp::JsonValue& arguments)
{
    std::string text = "你好";
    if (arguments.IsObject()) {
        auto found = arguments.Find("text");
        if (found && found.value().IsString()) {
            auto s = found.value().AsString();
            if (s)
                text = s.value();
        }
    }
    mcp::PromptResult out;
    out.description = "echo 提示词：把 text 回显为一条 user 消息";
    mcp::PromptMessage message;
    message.role = mcp::PromptRole::User;
    message.content = mcp::Content::Text("echo:" + text);
    out.messages.push_back(message);
    return bbt::infra::result<mcp::PromptResult>::ok(std::move(out));
}

/* handler 进入次数：在函数入口自增，后续任何早退都不影响计数。 */
std::atomic<int> g_handler_entries{0};

bbt::infra::result<mcp::HandlerResult<mcp::ToolResult>> EchoTool(const mcp::RequestContext&, mcp::JsonValue arguments)
{
    using Result = bbt::infra::result<mcp::HandlerResult<mcp::ToolResult>>;
    const int entries = ++g_handler_entries;
    auto found = arguments.Find("message");
    if (!found)
        return Result::err(found.error());
    auto message = found.value().AsString();
    if (!message)
        return Result::err(message.error());
    mcp::ToolResult out;
    out.content.push_back(mcp::Content::Text(message.value()));
    auto structured = mcp::JsonValue::Object();
    if (message.value() == "bbt-probe-bad-output")
        structured.Set("echo", mcp::JsonValue(17));
    else
        structured.Set("echo", mcp::JsonValue(message.value()));
    structured.Set("count", mcp::JsonValue(entries));
    out.structured_content = std::move(structured);
    return Result::ok(mcp::HandlerResult<mcp::ToolResult>::Completed(std::move(out)));
}

bool InstallStopHandlers()
{
    struct sigaction action{};
    action.sa_handler = OnStopSignal;
    ::sigemptyset(&action.sa_mask);
    return ::sigaction(SIGINT, &action, nullptr) == 0 && ::sigaction(SIGTERM, &action, nullptr) == 0;
}

/**
 * 装配：注册 resource/prompt/tool 与拒绝探针，Start 冻结快照。
 */
std::shared_ptr<mcp::McpServer> AssembleServer()
{
    mcp::ServerOptions server_options;
    server_options.instructions = "bbtools-infra MCP 互操作 harness：echo 资源、提示词与工具";
    auto made_server = mcp::McpServer::Create(std::move(server_options));
    if (!made_server) {
        std::fprintf(stderr, "mcp-interop: McpServer::Create 失败\n");
        return {};
    }
    auto server = std::move(made_server).value();

    mcp::ResourceDefinition resource;
    resource.uri = "memo://echo";
    resource.name = "echo";
    resource.description = "回显注册 uri 的确定性资源";
    resource.mime_type = "text/plain";
    if (!server->AddResource(resource, EchoResource)) {
        std::fprintf(stderr, "mcp-interop: AddResource 失败\n");
        return {};
    }

    mcp::PromptDefinition prompt;
    prompt.name = "echo";
    prompt.description = "回显 text 参数（缺省「你好」）的提示词";
    mcp::PromptArgument argument;
    argument.name = "text";
    argument.required = false;
    prompt.arguments.push_back(argument);
    if (!server->AddPrompt(prompt, EchoPrompt)) {
        std::fprintf(stderr, "mcp-interop: AddPrompt 失败\n");
        return {};
    }

    if (!mcp::EnableToolsSchemaValidation(*server)) {
        std::fprintf(stderr, "mcp-interop: EnableToolsSchemaValidation 失败\n");
        return {};
    }
    auto input_schema = mcp::JsonValue::Parse(
        R"({"type":"object","properties":{"message":{"type":"string"}},"required":["message"],"additionalProperties":false})",
        4096,
        16);
    auto output_schema = mcp::JsonValue::Parse(
        R"({"type":"object","properties":{"echo":{"type":"string"},"count":{"type":"integer"}},"required":["echo","count"],"additionalProperties":false})",
        4096,
        16);
    if (!input_schema || !output_schema) {
        std::fprintf(stderr, "mcp-interop: echo Schema 解析失败\n");
        return {};
    }
    mcp::ToolDefinition tool;
    tool.name = "echo";
    tool.description = "回显 message；structuredContent 含 echo 与 handler 进入次数 count";
    tool.input_schema = std::move(input_schema).value();
    tool.output_schema = std::move(output_schema).value();
    if (!server->AddTool(std::move(tool), EchoTool)) {
        std::fprintf(stderr, "mcp-interop: AddTool 失败\n");
        return {};
    }

    /**
     * 注册期 fail-closed 探针：两个坏工具都必须被拒，否则本 harness 的前提不成立。
     */
    for (const auto& entry : std::vector<std::pair<const char*, const char*>>{
             {"bad-schema", R"({"type":"object","properties":{"message":{"minLength":-1}}})"},
             {"external-ref", R"({"type":"object","properties":{"message":{"$ref":"urn:bbt:unregistered"}}})"}}) {
        mcp::ToolDefinition rejected;
        rejected.name = entry.first;
        rejected.input_schema = mcp::JsonValue::Parse(entry.second, 4096, 16).value();
        if (server->AddTool(std::move(rejected), EchoTool)) {
            std::fprintf(stderr, "mcp-interop: unexpected registration: %s\n", entry.first);
            return {};
        }
        std::fprintf(stderr, "mcp-interop: rejected registration: %s\n", entry.first);
    }

    if (!server->Start()) {
        std::fprintf(stderr, "mcp-interop: server Start 失败\n");
        return {};
    }
    return server;
}

// clang-format off
}
// clang-format on

int bbtco_main()
{
    if (!InstallStopHandlers())
        return 1;

    auto engine = net::Engine::Create(std::shared_ptr<net::RawHandler>{});
    auto acceptor = std::make_shared<net::TcpServer>(engine);
    if (acceptor->EnableAcceptHandoff(16)) {
        std::fprintf(stderr, "mcp-interop: accept handoff 配置失败\n");
        return 1;
    }
    auto server = AssembleServer();
    if (!server)
        return 1;

    mcp::McpHttpOptions http_options;

    /**
     * loopback-only：Host/Origin 白名单覆盖本机；非 loopback 部署经外层反代
     * 改 allowed_hosts（鉴权在 infra 之上）。
     */
    http_options.allowed_hosts = {"127.0.0.1", "localhost"};
    auto made_transport = mcp::McpHttpTransport::Create(server, acceptor, std::move(http_options));
    if (!made_transport) {
        std::fprintf(stderr, "mcp-interop: McpHttpTransport::Create 失败\n");
        return 1;
    }
    auto transport = std::move(made_transport).value();

    net::EngineConfig config;
    config.runtime_progress = net::RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    std::error_code address_error;
    config.listen_addresses = {net::Address::Ip("127.0.0.1", 0, address_error)};
    if (address_error) {
        std::fprintf(stderr, "mcp-interop: listen address 失败\n");
        return 1;
    }

    /**
     * 装配完成即可让 host hook 起 Run；主任务随后等 Running。
     */
    {
        std::lock_guard<std::mutex> lock(g_gate.mutex);
        g_gate.engine = engine;
        g_gate.config = config;
        g_gate.published = true;
        g_gate.cv.notify_all();
    }

    const auto running = engine->CoWaitRunning({Soon()});
    if (!running) {
        std::fprintf(stderr, "mcp-interop: engine 未 Running\n");
        return 1;
    }
    if (!transport->Start()) {
        std::fprintf(stderr, "mcp-interop: transport Start 失败\n");
        return 1;
    }
    std::vector<net::Address> addresses;
    if (acceptor->LocalAddresses(addresses) || addresses.empty()) {
        std::fprintf(stderr, "mcp-interop: 无监听地址\n");
        return 1;
    }
    std::fprintf(stderr, "mcp-interop: listening http://127.0.0.1:%u/mcp\n", addresses.front().Port());

    /* 等到 SIGINT/SIGTERM；每 2s 发一次资源变更，给 SSE 订阅流一个真实事件源。 */
    auto next_publish = std::chrono::steady_clock::now() + 2s;
    while (g_stop == 0) {
        bbtco_sleep(20);
        if (std::chrono::steady_clock::now() >= next_publish) {
            server->PublishResourceChanged("memo://echo");
            next_publish += 2s;
        }
    }

    auto close_options = bbt::infra::CloseOptions::Graceful(std::chrono::steady_clock::now() + 5s);
    close_options.wait_release = true;
    const auto stopped = transport->Close(close_options);
    std::fprintf(stderr, "mcp-interop: http stopped=%d\n", static_cast<bool>(stopped));
    (void)server->Close();
    return static_cast<bool>(stopped) ? 0 : 1;
}

int bbtco_main_host_hook(bbt::coroutine::HostHookContext& ctx)
{
    ctx.OnMainTaskDone([] {
        std::shared_ptr<net::Engine> engine;
        {
            std::lock_guard<std::mutex> lock(g_gate.mutex);
            g_gate.main_done = true;
            engine = g_gate.engine;
            g_gate.cv.notify_all();
        }
        if (engine)
            (void)engine->Close();
    });

    std::shared_ptr<net::Engine> engine;
    net::EngineConfig config;
    {
        std::unique_lock<std::mutex> lock(g_gate.mutex);
        if (!g_gate.cv.wait_for(lock, 10s, [] { return g_gate.published || g_gate.main_done; })) {
            std::fprintf(stderr, "mcp-interop: host hook 等不到装配发布\n");
            return 1;
        }
        if (!g_gate.published || g_gate.main_done)
            return 0;
        engine = g_gate.engine;
        config = g_gate.config;
    }

    const auto run_error = engine->Run(config);
    if (run_error) {
        std::fprintf(stderr, "mcp-interop: Engine::Run failed: %s\n", run_error.message().c_str());
        if (engine->Phase() == net::EnginePhase::Closing) {
            if (const auto close_error = engine->FinalizeNative())
                std::fprintf(stderr, "mcp-interop: FinalizeNative failed: %s\n", close_error.message().c_str());
        }
        return 1;
    }
    if (engine->Phase() != net::EnginePhase::Stopped || engine->CountConnections() != 0) {
        std::fprintf(stderr, "mcp-interop: Engine 未到达干净 Stopped\n");
        return 1;
    }
    return 0;
}

BBTCO_MAIN_WITH_SETUP_AND_HOST_HOOK()
