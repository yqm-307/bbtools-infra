"""官方 Python SDK 与 C++ MCP server 的进程外互通检查（tests/interop）。

对每个 transport（stdio / http）× 三种版本模式（auto / legacy /
legacy-counteroffer）建立真实会话，逐次核对：协商出的协议版本、resources
list+read、prompts list+get、tools list+call 与结构化输出；http/auto 额外验证
订阅确认与类型化 ResourceUpdated 事件。

用法（见 tests/interop/README.md）：
  python mcp_sdk_check.py --stdio <Interop_mcp_stdio_server> \
                          --http <Interop_mcp_http_server> \
                          [--require-tool] [--icu-library-dir <icu lib 目录>]

SDK 版本被显式断言为 2.3.0：换版本即失败，避免用未记录版本冒充同一证据。
任一场景失败退出码 1。
"""

import argparse
import asyncio
import os
import re
import traceback
from contextlib import asynccontextmanager
from importlib.metadata import version

from mcp import Client, StdioServerParameters, types
from mcp.client.session import ClientSession
from mcp.client.stdio import stdio_client
from mcp.client.streamable_http import streamable_http_client
from mcp.client.subscriptions import ResourceUpdated


URI = "memo://echo"
TEXT = "跨语言✓-Python→C++"
VERSIONS = {"auto": "2026-07-28", "legacy": "2025-11-25", "legacy-counteroffer": "2025-11-25"}


@asynccontextmanager
async def serve_http(binary, args, child_env):
    proc = await asyncio.create_subprocess_exec(
        binary, *args, stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE, env=child_env,
    )
    try:
        async with asyncio.timeout(6):
            while line := await proc.stderr.readline():
                status = line.decode(errors="replace").strip()
                print(f"  C++: {status}", flush=True)
                if match := re.search(r"listening (http://127\.0\.0\.1:\d+/mcp)$", status):
                    break
            else:
                raise RuntimeError("C++ HTTP example exited before reporting readiness")
        yield match[1]
    finally:
        if proc.returncode is None:
            proc.terminate()
        try:
            _, err = await asyncio.wait_for(proc.communicate(), 6)
        except TimeoutError:
            proc.kill()
            await proc.communicate()
            raise
        if err:
            print(err.decode(errors="replace").rstrip(), flush=True)
        if proc.returncode != 0:
            raise RuntimeError(f"C++ HTTP example exited with {proc.returncode}")


@asynccontextmanager
async def connect(target, mode):
    if mode != "legacy-counteroffer":
        async with Client(target, mode=mode, read_timeout_seconds=4) as client:
            yield client
        return

    transport = stdio_client(target) if isinstance(target, StdioServerParameters) else streamable_http_client(target)
    async with transport as (reader, writer):
        async with ClientSession(reader, writer, read_timeout_seconds=4) as session:
            initialized = await session.send_request(
                types.InitializeRequest(params=types.InitializeRequestParams(
                    protocol_version="2025-06-18",
                    capabilities=types.ClientCapabilities(),
                    client_info=types.Implementation(name="bbt-interop-probe", version="1"),
                )),
                types.InitializeResult,
            )
            assert initialized.protocol_version == VERSIONS[mode], initialized.protocol_version
            print(f"  proposed 2025-06-18, received counteroffer {initialized.protocol_version}", flush=True)
            session.adopt(initialized)
            await session.send_notification(types.InitializedNotification())
            yield session


async def check(name, target, mode, require_tool, sse=False):
    async with asyncio.timeout(10):
        async with connect(target, mode) as client:
            assert client.protocol_version == VERSIONS[mode], client.protocol_version
            assert client.server_capabilities.resources is not None
            assert client.server_capabilities.prompts is not None
            print(f"  {name}: negotiated {client.protocol_version}", flush=True)

            resources = await client.list_resources()
            assert URI in {str(item.uri) for item in resources.resources}
            [resource] = (await client.read_resource(URI)).contents
            assert isinstance(resource, types.TextResourceContents)
            assert str(resource.uri) == URI and resource.text == f"echo:{URI}", resource

            prompts = await client.list_prompts()
            assert "echo" in {item.name for item in prompts.prompts}
            [prompt] = (await client.get_prompt("echo", {"text": TEXT})).messages
            assert prompt.role == "user" and isinstance(prompt.content, types.TextContent)
            assert prompt.content.text == f"echo:{TEXT}", prompt

            tools = client.server_capabilities.tools is not None
            if require_tool:
                assert tools, "server did not advertise tools"
            if tools:
                listing = await client.list_tools()
                assert "echo" in {item.name for item in listing.tools}
                reply = await client.call_tool("echo", {"message": TEXT})
                assert not reply.is_error, reply
                [text] = reply.content
                assert isinstance(text, types.TextContent) and text.text == TEXT, reply
                assert reply.structured_content == {"echo": TEXT, "count": 1}, reply
            print(f"  {name}: resources/list+read, prompts/list+get; tools {'list+call PASS' if tools else 'not advertised'}", flush=True)

            if sse:
                async with client.listen(resource_subscriptions=[URI]) as sub:
                    assert URI in {str(item) for item in sub.honored.resource_subscriptions}, sub.honored
                    assert sub.subscription_id is not None
                    async with asyncio.timeout(4):
                        event = await anext(aiter(sub))
                    assert isinstance(event, ResourceUpdated) and str(event.uri) == URI, event
                print(f"  {name}: SSE acknowledgment and typed ResourceUpdated PASS", flush=True)


async def check_stdio_lifecycle(binary, env):
    """stdio server 在 stdin EOF 后必须正常收口并以 0 退出。

    SDK 的 stdio transport 不把子进程退出码暴露给调用方，因此这里单独跑一次
    EOF：server 看到 EOF 走 close evidence 路径，异常退出（含极小协程栈导致的
    SIGSEGV）会在这里暴露，而不是被 SDK 的 PASS 掩盖。
    """
    proc = await asyncio.create_subprocess_exec(
        binary, "--stdio", stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, env=env,
    )
    try:
        async with asyncio.timeout(10):
            # 空输入后立即关闭 stdin：server 走 EOF → close evidence 路径。
            _, err = await proc.communicate(b"")
    except TimeoutError:
        proc.kill()
        await proc.communicate()
        raise AssertionError("stdio server did not exit after stdin EOF")
    if proc.returncode != 0:
        detail = err.decode(errors="replace").strip().splitlines()[-3:]
        raise AssertionError(f"stdio server exited {proc.returncode} on stdin EOF: {detail}")
    print("PASS stdio lifecycle: stdin EOF -> clean exit 0", flush=True)


async def main(args):
    print(f"SDK mcp=={version('mcp')}, mcp-types=={version('mcp-types')}", flush=True)
    assert version("mcp") == "2.3.0"
    failures = []
    child_env = dict(os.environ)
    if args.icu_library_dir:
        child_env["LD_LIBRARY_PATH"] = args.icu_library_dir
    if args.stdio:

        # SDK 的 stdio transport 不暴露子进程退出码；这里单独跑一次 EOF 收口，
        # 让 stdio server 的 close evidence 与退出码也进入证据。
        await check_stdio_lifecycle(args.stdio, child_env)
    for transport in ("stdio", "http"):
        binary = getattr(args, transport)
        if not binary:
            continue
        for mode in VERSIONS:
            name = f"{transport}/{mode}"
            try:
                if transport == "stdio":
                    # 与 HTTP 侧一致地继承父环境（只补 LD_LIBRARY_PATH），
                    # 避免子进程缺 HOME/PATH 时把失败伪装成协议问题。
                    target = StdioServerParameters(command=binary, args=["--stdio"], env=child_env)
                    await check(name, target, mode, args.require_tool)
                else:
                    async with serve_http(binary, [], child_env) as url:
                        await check(name, url, mode, args.require_tool, sse=(mode == "auto"))
            except Exception as exc:
                failures.append(name)
                print(f"FAIL {name}: {type(exc).__name__}: {exc}", flush=True)
                traceback.print_exception(exc)
            else:
                print(f"PASS {name}", flush=True)
    if failures:
        print(f"Failed: {', '.join(failures)}", flush=True)
        raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--stdio")
    parser.add_argument("--http")
    parser.add_argument("--require-tool", action="store_true")
    parser.add_argument("--icu-library-dir")
    args = parser.parse_args()
    if not (args.http or args.stdio):
        parser.error("provide --stdio and/or --http")
    asyncio.run(main(args))
