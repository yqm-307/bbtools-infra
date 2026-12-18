# MCP 互操作 harness

本目录是 MCP 的独立接入与互操作 harness：一个只消费公共面的独立 C++ consumer
工程，加上驱动它的 Python 脚本。**它不是 CTest 用例，也不进默认 CI**——和
`tests/redis/live/`、`tests/packaging/resource_prefix/` 一样由人手动驱动，用于回答
「外部 consumer 能不能只用公共面构建并跑通」这类构建级问题。

| 文件 | 作用 |
|---|---|
| `CMakeLists.txt` | 独立 consumer 工程，`add_subdirectory` 固定主线源码 |
| `interop_http_server.cc` | Streamable HTTP server（echo 工具/资源/提示词 + 拒绝探针） |
| `interop_stdio_server.cc` | stdio server（Co-only 入口） |
| `schema_probe.cc` | Schema 对照探针，行协议见文件头 |
| `mcp_sdk_check.py` | 官方 Python SDK 6 场景互通（stdio/http × auto/legacy/counteroffer） |
| `trace_modern_http.py` | 现代 HTTP 请求 wire 取证（版本头 + `_meta`，无 `initialize` 回退） |
| `tool_boundaries.py` | 工具注册与输入/输出校验边界 |
| `schema_suite.py` | JSON-Schema-Test-Suite 的 Draft 2020-12 对照 |

## 前提

- 构建：与主仓相同的工具链；`ccache` 可选。父工程强制要求
  `-DBBT_COROUTINE_SOURCE_DIR=<bbtools-coroutine 源码树>`（`cmake/Common.cmake`
  缺省即报错），本工程继承同一约束。
- Python 3.11+，安装 `mcp==2.3.0`（`mcp_sdk_check.py` 会断言该版本）。脚本除
  `mcp`/`jsonschema` 外还直接用 `httpx2`（`mcp` 的依赖，用于抓 HTTP 请求）与
  `referencing`（`jsonschema` 的依赖，用于注册离线 `remotes`）；两者都由上述
  包带入，不额外引入第三方依赖。
- Schema adapter 的私有依赖（jsoncons + ICU）：按
  [`cmake/mcp-schema/README.md`](../../cmake/mcp-schema/README.md) 的
  `deps.py prepare` 生成前缀。下文记作 `$JSONCONS_ROOT` 与 `$ICU_ROOT`。
- 运行期 ICU 库不随 target 传播，必须显式给 `LD_LIBRARY_PATH`。

## 构建 consumer

```sh
export REPO=$PWD
export DEPS=/absolute/private/mcp-schema-deps
export COROUTINE_SRC=/absolute/path/to/bbtools-coroutine
export JSONCONS_ROOT=$DEPS/jsoncons-9e57e421285422d7aeeb5aa7dc839f6a19121ee6
export ICU_ROOT=$DEPS/icu
export ICU_LIB=$ICU_ROOT/usr/lib/x86_64-linux-gnu
export INTEROP_BUILD=$REPO/build-interop

cmake -S "$REPO/tests/interop" -B "$INTEROP_BUILD" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DBBT_INFRA_SOURCE_DIR="$REPO" -DBBT_COROUTINE_SOURCE_DIR="$COROUTINE_SRC" \
  -DBBT_INFRA_MCP=ON -DBBT_INFRA_MCP_HTTP=ON -DBBT_INFRA_MCP_SCHEMA=ON \
  -DBBT_JSONCONS_PREFIX="$JSONCONS_ROOT" -DBBT_ICU_PREFIX="$ICU_ROOT"
flock /tmp/bbt-build.lock cmake --build "$INTEROP_BUILD" --parallel 2
```

产物：`Interop_mcp_http_server`、`Interop_mcp_stdio_server`、`Schema_probe`。

依赖闭包取证（三个产物都要看；结论限定为「未链接独立的 RPC/protobuf/Redis/
Mongo 模块库」——`libbbt_infra_common.a` 里的通用 codec 目标不属于这些模块）：

```sh
for target in Interop_mcp_http_server Interop_mcp_stdio_server Schema_probe; do
  echo "== $target"
  ninja -C "$INTEROP_BUILD" -t commands "$target" |
    grep -F -- "-o $target" | tr ' ' '\n' |
    grep -E 'libbbt|protobuf|mongoc|hiredis|ssl|crypto|boost_context|libicu' | sort -u
  LD_LIBRARY_PATH="$ICU_LIB" ldd "$INTEROP_BUILD/$target" |
    grep -iE 'protobuf|mongoc|hiredis|libicu'
done
```

公开头独立编译门禁也在同一工程内（父工程已注册好这两个 target）：

```sh
flock /tmp/bbt-build.lock cmake --build "$INTEROP_BUILD" --parallel 2 \
  --target bbt_infra_mcp_header_selfcheck bbt_infra_mcp_http_header_selfcheck
```

期望：链接清单只出现 `libbbt_coroutine`、`libbbt_infra_net`、`libbbt_infra_http_net`、
`libbbt_infra_mcp_core`、`libbbt_infra_mcp_http`、`libbbt_infra_mcp_schema`、
`libbbt_infra_common`、`libbbt_infra_boost_json`、Boost context、OpenSSL 与 ICU；
没有任何 `libbbt_infra_rpc*` / protobuf / mongoc / hiredis。

**运行期 LD_LIBRARY_PATH 不是可选的**：应用的 `RUNPATH` 只作用于它自己的直接
依赖，不向 `libicui18n` 传播。不设 `LD_LIBRARY_PATH` 时 `libicui18n`/`libicuuc`
来自锁定前缀，而 `libicudata` 会落到系统包（本机为 `78.2-2ubuntu1.1`，与锁定的
`78.2-2ubuntu1` 字节不同），属于混用版本。所有运行都要带
`LD_LIBRARY_PATH="$ICU_LIB"`。

## 跑检查

```sh
# 1) 官方 SDK 六场景（含 HTTP SSE 订阅与类型化 ResourceUpdated）
python tests/interop/mcp_sdk_check.py \
  --stdio "$INTEROP_BUILD/Interop_mcp_stdio_server" \
  --http "$INTEROP_BUILD/Interop_mcp_http_server" \
  --require-tool --icu-library-dir "$ICU_LIB"

# 2) 现代 HTTP wire：三个请求、版本头与 _meta 一致、无 initialize 回退
python tests/interop/trace_modern_http.py \
  "$INTEROP_BUILD/Interop_mcp_http_server" "$ICU_LIB"

# 3) 工具边界：注册期拒绝 + 非法入参不进 handler + 坏输出 -32603
python tests/interop/tool_boundaries.py \
  "$INTEROP_BUILD/Interop_mcp_http_server" "$ICU_LIB"

# 4) Schema 标准对照
git clone https://github.com/json-schema-org/JSON-Schema-Test-Suite /tmp/json-schema-suite
git -C /tmp/json-schema-suite checkout 245a45abc90190c0bff04d97e6d2b541b4bb9f12
LD_LIBRARY_PATH="$ICU_LIB" \
  python tests/interop/schema_suite.py /tmp/json-schema-suite "$INTEROP_BUILD/Schema_probe"
```

## 期望结果

- 场景 1：1 行 stdio EOF 收口 `PASS`，随后 6 行 `PASS`
  （`stdio|http × auto|legacy|legacy-counteroffer`）。`auto` 协商
  `2026-07-28`，`legacy` 为 `2025-11-25`，提议 `2025-06-18` 时反提议
  `2025-11-25`。stdio EOF 收口单独跑一次，因为 SDK 的 stdio transport 不暴露
  子进程退出码。
- 场景 2：末行 `PASS modern-only HTTP exchange, no initialize fallback`。
- 场景 3：末行以 `PASS invalid schema and unmapped external-ref not registered;`
  开头，`-32602` / `-32603` 均按结构化 error code 判定。
- 场景 4：输出 JSON。`totals.required` 给出必需用例的 pass/mismatch/blocked，
  `optional/*` 单独分桶记录，只有必需项的 mismatch/blocked 才让退出码非零。
  退出码：0 通过、1 必需项有 mismatch/blocked、2 必需分桶为空（套件目录不完整）。
  **必需用例全一致不等于完整 Draft 2020-12 合规声明**：外部 `$ref` 默认拒绝、
  有字节/深度/节点预算上限，且不对正则执行时间作保证。

## 协程栈要求

stdio consumer 用 `StackRequest{256 * 1024, true}`；HTTP consumer 在
`setup_runtime()` 中固定 128 KiB。注册工具时 Schema adapter 在业务协程栈上编译
jsoncons validator：实测 12 KiB 栈会在
`jsoncons::jsonschema::draft202012::schema_validator_factory_202012::make_compilation_context`
处 SIGSEGV，256 KiB 正常。自带 server 的 consumer 给栈时要留足余量，别用极小栈
再断言「接入崩溃」。

## 边界

- 本目录不注册 CTest、不进默认 CI；是否常驻 CI 单独决定。
- `interop_http_server.cc` 从 `examples/mcp_http` 派生，只为本 harness 的断言加了
  echo 工具与拒绝探针；协议行为以 `examples/` 与 `docs/` 为准。
- 协议版本口径以 `docs/decisions/0013-mcp-streamable-http-crosswalk.md` 为准：
  只服务 `2026-07-28` 与 `2025-11-25`，`2025-06-18` 只验证反提议。
