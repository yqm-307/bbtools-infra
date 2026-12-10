/**
 * MCP 互操作 harness 的 stdio 侧 server（tests/interop，非 CTest 用例）。
 *
 * 走 Co-only 入口（bbtco_main + BBTCO_MAIN_WITH_OPTIONS），注册 echo 工具、
 * echo 资源与 echo 提示词，供官方 Python SDK 以子进程方式驱动。
 *
 * 协程栈要求：RuntimeOptions.default_stack 必须给足（这里 256 KiB）。注册工具
 * 时 Schema adapter 在业务协程栈上编译 jsoncons validator，实测 12 KiB 栈会在
 * jsoncons schema 编译处 SIGSEGV，256 KiB 正常；仓库示例 examples/mcp_stdio 同样
 * 配 256 KiB。
 *
 * 退出码：0 正常（含 close evidence 校验通过）；1/2/3/4/5/6/7 注册装配失败；
 * 8 transport 启动失败；9 Close 失败；10 close evidence 不含 eof/nonblock 复位；
 * 11 stdin EOF 未在期限内上报（不无限自旋）。
 */
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/mcp/McpServer.hpp>
#include <bbt/infra/mcp/McpStdioTransport.hpp>

#include <chrono>
#include <utility>

namespace mcp = bbt::infra::mcp;
using bbt::infra::result;

#ifndef INTEROP_STDIO_STACK_BYTES
#define INTEROP_STDIO_STACK_BYTES (256 * 1024)
#endif

int bbtco_main()
{
    auto created = mcp::McpServer::Create(mcp::ServerOptions{});
    if (!created)
        return 1;
    auto server = std::move(created).value();
    if (!mcp::EnableToolsSchemaValidation(*server))
        return 2;

    mcp::ToolDefinition tool;
    tool.name = "echo";
    auto input = mcp::JsonValue::Parse(
        R"({"type":"object","properties":{"message":{"type":"string"}},"required":["message"],"additionalProperties":false})",
        4096,
        16);
    auto output = mcp::JsonValue::Parse(
        R"({"type":"object","properties":{"echo":{"type":"string"},"count":{"type":"integer"}},"required":["echo","count"]})",
        4096,
        16);
    if (!input || !output)
        return 3;
    tool.input_schema = std::move(input).value();
    tool.output_schema = std::move(output).value();
    if (!server->AddTool(std::move(tool), [](const mcp::RequestContext&, mcp::JsonValue args) {
            using Reply = result<mcp::HandlerResult<mcp::ToolResult>>;
            auto message = args.Find("message").value().AsString().value();
            mcp::ToolResult response;
            response.content.push_back(mcp::Content::Text(message));
            auto structured = mcp::JsonValue::Object();
            (void)structured.Set("echo", mcp::JsonValue(message));
            (void)structured.Set("count", mcp::JsonValue(1));
            response.structured_content = std::move(structured);
            return Reply::ok(mcp::HandlerResult<mcp::ToolResult>::Completed(std::move(response)));
        }))
        return 4;

    mcp::ResourceDefinition resource;
    resource.uri = "memo://echo";
    resource.name = "echo";
    if (!server->AddResource(std::move(resource), [](const mcp::RequestContext&, const std::string& uri) {
            auto contents = mcp::ResourceContents::Text(uri, "text/plain", "echo:" + uri);
            if (!contents)
                return result<mcp::ResourceResult>::err(contents.error());
            mcp::ResourceResult response;
            response.contents.push_back(std::move(contents).value());
            return result<mcp::ResourceResult>::ok(std::move(response));
        }))
        return 5;

    mcp::PromptDefinition prompt;
    prompt.name = "echo";
    mcp::PromptArgument text;
    text.name = "text";
    text.required = true;
    prompt.arguments.push_back(std::move(text));
    if (!server->AddPrompt(std::move(prompt), [](const mcp::RequestContext&, const mcp::JsonValue& args) {
            auto text = args.Find("text").value().AsString().value();
            mcp::PromptResult response;
            mcp::PromptMessage message;
            message.role = mcp::PromptRole::User;
            message.content = mcp::Content::Text("echo:" + text);
            response.messages.push_back(std::move(message));
            return result<mcp::PromptResult>::ok(std::move(response));
        }))
        return 6;
    if (!server->Start())
        return 7;

    auto started = mcp::McpStdioTransport::Start(server);
    if (!started)
        return 8;
    auto transport = std::move(started).value();

    /* EOF 必须有界：否则驱动侧只能靠外部超时 kill，表现为卡住而不是报错。 */
    const auto eof_deadline = std::chrono::steady_clock::now() + std::chrono::seconds{30};
    while (!transport->IsClosed()) {
        if (std::chrono::steady_clock::now() >= eof_deadline)
            return 11;
        bbtco_sleep(20);
    }
    auto close = bbt::infra::CloseOptions::Immediate();
    close.wait_release = true;
    close.deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    const auto stopped = transport->Close(close);
    server->Close();
    if (!stopped)
        return 9;
    const auto evidence = transport->LastCloseEvidence();
    return evidence.eof && evidence.nonblock_restored ? 0 : 10;
}

bbt::coroutine::RuntimeOptions RuntimeOptions()
{
    bbt::coroutine::RuntimeOptions options;
    options.initial_workers = 2;
    options.default_stack = bbt::coroutine::StackRequest{INTEROP_STDIO_STACK_BYTES, true};
    return options;
}

BBTCO_MAIN_WITH_OPTIONS(RuntimeOptions())
