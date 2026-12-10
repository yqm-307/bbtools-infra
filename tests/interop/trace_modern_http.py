"""现代 HTTP 请求的 wire 取证（tests/interop）。

用法：python trace_modern_http.py <Interop_mcp_http_server> <icu lib 目录>

用真实 HTTP 客户端记录每个 POST 的方法名、MCP-Protocol-Version 头与 params._meta
键，断言只有 server/discover、tools/list、tools/call 三个请求、版本头与 _meta
一致为 2026-07-28，且 SDK 侧没有 initialize 结果（即未回退到 initialize 流程）。
"""

import asyncio
import json
import os
import sys

import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

from mcp_sdk_check import TEXT, serve_http


async def main(binary, icu_library_dir):
    requests = []

    async def record(request):
        if request.method != "POST":
            return
        payload = json.loads(await request.aread())
        meta = payload.get("params", {}).get("_meta", {})
        method = payload["method"]
        header = request.headers.get("MCP-Protocol-Version")
        print(f"wire: {method} header={header} _meta_keys={sorted(meta)}", flush=True)
        requests.append((method, header, meta))

    child_env = dict(os.environ, LD_LIBRARY_PATH=icu_library_dir)
    async with serve_http(binary, [], child_env) as url:
        async with httpx2.AsyncClient(trust_env=False, event_hooks={"request": [record]}) as http:
            transport = streamable_http_client(url, http_client=http)
            async with Client(transport, mode="auto", read_timeout_seconds=4) as client:
                assert client.protocol_version == "2026-07-28"
                assert client.session.discover_result is not None
                assert client.session.initialize_result is None
                tools = await client.list_tools()
                assert "echo" in [tool.name for tool in tools.tools]
                reply = await client.call_tool("echo", {"message": TEXT})
                assert not reply.is_error and reply.structured_content == {"echo": TEXT, "count": 1}
    assert [method for method, _, _ in requests] == ["server/discover", "tools/list", "tools/call"]
    for _, header, meta in requests:
        assert header == "2026-07-28"
        assert meta["io.modelcontextprotocol/protocolVersion"] == "2026-07-28"
    print("PASS modern-only HTTP exchange, no initialize fallback", flush=True)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
