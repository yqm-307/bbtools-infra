"""工具注册与校验边界检查（tests/interop）。

用法：python tool_boundaries.py <Interop_mcp_http_server> <icu lib 目录>

核对四件事：非法 schema 与未映射外部 $ref 在注册期被拒（与 Python
`Draft202012Validator.check_schema` 结论一致）；3 个非法入参都被 -32602 拒绝，
且没有进入 handler；违反 output schema 的返回值进入 handler 后被 -32603 拒绝；
之后的服务调用仍正常（失败调用没有污染状态）。

「没有进入 handler」由 count 字段证明：server 在 handler 入口自增，所以合法
调用的 count 会是连续序号。若某个非法入参进到了 handler，后面合法调用的序号
就会跳号，下面的紧密断言会失败。
"""

import asyncio
import os
import sys

from jsonschema import Draft202012Validator, SchemaError
from mcp import Client
from mcp.shared.exceptions import MCPError

from mcp_sdk_check import serve_http


async def expect_error(client, arguments, code):
    try:
        await client.call_tool("echo", arguments)
    except MCPError as error:
        assert error.code == code, error
        assert "bbt-probe-bad-output" not in str(error), error
    else:
        raise AssertionError(f"expected {code} from tools/call")


async def main(binary, icu_dir):
    invalid_schema = {"type": "object", "properties": {"message": {"minLength": -1}}}
    try:
        Draft202012Validator.check_schema(invalid_schema)
    except SchemaError:
        pass
    else:
        raise AssertionError("reference validator did not reject malformed schema")

    env = dict(os.environ, LD_LIBRARY_PATH=icu_dir)
    async with serve_http(binary, [], env) as url:
        async with Client(url, read_timeout_seconds=4) as client:
            assert client.protocol_version == "2026-07-28"
            [tool] = (await client.list_tools()).tools
            assert tool.name == 'echo', tool.name
            input_validator = Draft202012Validator(tool.input_schema)
            output_validator = Draft202012Validator(tool.output_schema)
            assert input_validator.is_valid({'message': 'valid'})
            first = (await client.call_tool('echo', {'message': 'valid'})).structured_content
            assert first == {'echo': 'valid', 'count': 1}
            output_validator.validate(first)
            for bad in ({}, {'message': 17}, {'message': 'valid', 'extra': True}):
                assert not input_validator.is_valid(bad), bad
                await expect_error(client, bad, -32602)
            second = (await client.call_tool('echo', {'message': 'second'})).structured_content
            assert second == {'echo': 'second', 'count': 2}, second
            output_validator.validate(second)
            assert not output_validator.is_valid({'echo': 17, 'count': 3})
            await expect_error(client, {'message': 'bbt-probe-bad-output'}, -32603)
            last = (await client.call_tool('echo', {'message': 'final'})).structured_content
            assert last == {'echo': 'final', 'count': 4}, last
            output_validator.validate(last)
    print("PASS invalid schema and unmapped external-ref not registered; 3 invalid inputs never entered handler; bad output entered handler, then was rejected with -32603")


if __name__ == '__main__':
    asyncio.run(main(*sys.argv[1:]))
