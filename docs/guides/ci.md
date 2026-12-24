# CI 说明

普通入口为 `.github/workflows/ci.yml`（hosted `ubuntu-24.04`）。[测试策略](testing.md)定义 label/profile，本文维护门禁与依赖入口；实际脚本是可执行真源。

## 触发与结果

独立的 [Windows lite smoke](../../.github/workflows/windows-smoke.yml) 使用 `windows-2025`、
原生 MSVC x64、固定 coroutine/Boost 和同源 protobuf。它构建 DLL 与只链接公开 target
的 TCP/HTTP/RPC 程序，检查 PE 导入导出、公开头与 TLS loopback，并保留日志/JUnit。
不改变 Linux `result` 门禁，也不替 Windows optional 模块作支持承诺。

`changes` 判定变更分类；`docs-check`（链接/命名/README）与 `api-contract`（三段版本同源、Stable 与根公共头的非变量接口零告警、Stable HTML 不泄漏内部源码或 `detail::` 符号、双基线 Stable 公开 API 守门）恒执行且与构建并行；`build-and-gates` 与 `live` 按分类与 `test-depth` 执行或按计划跳过；`result` 汇总判定，是唯一 required check。完整文档和 Experimental 页面警示由独立 `Docs` workflow 检查，不进入 `result`。触发矩阵见 [测试策略](testing.md) §4。docs-only 才能跳过构建；未知分类保守执行。`result.py` 只容许显式声明的计划跳过，结果键缺失、失败、取消或意外跳过一律失败。

日常 PR / `main` push 的 `smoke` 路径下，`build-and-gates` 跳过仅供 `live` 使用的 `deps-bundle` 打包与 artifact 上传，保持平时开发快速反馈；仅在 `workflow_dispatch` 且 `test-depth=full|live` 时才打包上传供 `live` 作业解包复用。

`changed_files.py` 从真实 diff 归一受限变更集。CMake、Python、workflow、`scripts/ci/`（包括必选清单）与 `scripts/docs/` 一律是 code；空集、未知 revision、路径不能按 UTF-8 解码或超预算是 unknown。PR focused 的路径到测试名映射见 [测试策略](testing.md) §4；真实服务项由 live 门禁覆盖。

`docs/performance.md` 只有在提交差异证明原文未动、且仅在文末追加完整历史表行时才算文档改动。改动生效基线、口径或旧记录，以及文件新增、删除、改类型或无法证明纯追加时，仍按代码改动验证。

普通 PR 或 main push 的 `stable_impact` 只直接命中一个 Stable 模块（`config`、`net`、`http`、`rpc`、`redis` 或 `mongo`），且未混入 Experimental 时，使用 `scripts/ci/fast_gate.py`。

- `config` 只准备 Boost，实跑 config 用例、Watcher 公开关闭契约、公开消费示例和根契约。
- `net` 准备 Boost、hiredis 和 protobuf，实跑 net 用例、HTTP/RPC/Redis 的六项直接下游冒烟与 TLS 用例，以及 `net.mixed_workload_fast`。TCP 混合负载用 8 秒窗口检验背压、恢复和关闭回收。
- `http` 只准备 Boost，实跑 HTTP 契约、关闭排空、TLS 和根契约；不因消费 net 而准备 RPC 或 Redis 依赖。
- `rpc` 准备 Boost 和锁定 protobuf，实跑 payload、V2 会话、TLS 和根契约。
- `redis` 准备 Boost 和 hiredis，实跑分帧、关闭 pending command、TLS 和根契约；真实 Redis 仍留给 live 门禁。
- `mongo` 准备 Boost 和 Mongo 驱动，实跑 `mongo.unit`、独立 worker 关闭用例、`mongo.async_compile` 正负编译契约及根契约；真实 Mongo 后端仍留给 live 门禁。

所有路径都以 `junit-fast.xml` 对账，缺项、跳过或失败会挡住 `result`。其他模块、混合、未知及手动触发仍走原 smoke/focused 或深度路径。性能配对尚未接入。

## 依赖

版本与来源锁定见 [resource-prefixes](../dependencies/resource-prefixes.provenance.md) 与 [protobuf 3.21.12](../dependencies/protobuf-3.21.12.provenance.md)，本节只说明脚本职责。

- `prepare_boost.sh`：按锁定版本构建 Boost `context`，校验 sha256，安装到私有前缀。
- `prepare_deps.sh`：核验 coroutine 检出 SHA 与 pin 相等；调用 `scripts/prepare_resource_deps.sh` 构建 hiredis/mongoc/mongocxx；protobuf 由 framework 发布的配方安装（按固定 SHA 取回，sha256 校验后执行）。
- `deps_bundle.sh`：同 run pack/unpack，expected SHA 与归档 sha256 双校验，保留 symlink。
- `verify_coroutine_pin.sh`：`cmake/coroutine.sha` 的 40hex 格式校验；精确检出由 workflow 完成。
- 模块开启但缺 hiredis、Mongo 驱动或 protobuf 前缀时 configure 必须失败；HTTP-only 不拉 protobuf，也不注册 RPC 测试。

跨 run 只复用两类内容，均在 `build-and-gates` 内、装在 `runner.temp`：

- **ccache 对象**：上限 500M。key 由完整工具链/依赖指纹（ccache 实际版本、`g++ -dumpversion`、`infra/CMakeLists.txt` 与 `infra/cmake/**` 哈希）加 run_id/run_attempt 组成；restore 前缀保留完整指纹，不跨指纹复用。ccache 只安装在 hosted 临时 runner，本机不安装；安装不钉 apt 包版本，只要求可用且版本号可解析。`max_size/compression/compiler_check/base_dir` 在**恢复之后**重新固化（归档自带的旧 `ccache.conf` 会覆盖安装时的设置），同一处 `ccache --zero-stats`，统计只反映本次 run。
- **Boost 源码归档**：只缓存锁定 `boost_1_90_0.tar.gz`，恢复后 `prepare_boost.sh` 仍做完整 SHA256 校验；缺失、损坏或 symlink 一律回退下载，回写失败只告警。不复用已安装 prefix 或 build 树；该条目只由 main push 建立。

`cache-bypass` / `cache-enabled=false` 跳过 ccache 安装与全部 restore/save，并由初始化步骤导出 `CCACHE_DISABLE=1`——即使镜像预装 ccache，`prepare_resource_deps.sh` 见到它也不会真正使用对象缓存；fork PR 保持对象缓存禁用，只可读内容寻址且逐次校验的源码归档。缓存可见范围由 GitHub ref 作用域决定（PR 条目写在 merge ref，main 读不到），key 与 `if` 只是选择条目，不是安全边界；缓存只影响耗时，不改变任何门禁判据或测试选集。

四个 cache action 都是 `continue-on-error: true`：缓存服务或配额异常只失去复用，构建与门禁照跑；`ccache --show-stats` 只作证据。缓存目录在 job 级 `env` 里取不到 `runner.temp`（该位置无 `runner` context），由 `build-and-gates` 首个 run 步骤写进 `$GITHUB_ENV`。`scripts/ci/tests/run_tests.py`（缓存契约、fork/bypass、Boost SHA 等）在同一 job 内作为独立步骤执行，失败即阻断，不再只在本地跑。

## 执行门禁

| 入口 | 必须证明 |
|---|---|
| `release_gate.sh RELEASE_GATE_MODE=smoke` | 显式启用 HTTP/Redis/RPC、锁定依赖，完整构建；新 Redis、Mongo、payload 注册存在；按 `required_smoke.txt` 运行 smoke，注册集=实跑集且零跳过 |
| `run_test_profile.sh` | smoke/focused/full 选集非空；注册集、JUnit 精确一致；失败/error/skipped 不得降级通过 |
| `release_gate.sh RELEASE_GATE_MODE=full` | Stable 非 live/perf 完整回归、新 Redis 独占容器全注册集、新 HTTP/RPC 契约、HTTP-only 与 RPC 缺前缀拒绝；Release 归档零 debug 观测符号及依赖来源核查 |
| `debug_gate.sh` | `required_debug.txt` 的 8 项（contract/payload、新 HTTP 请求与关闭、新 Redis 分帧与关闭、Mongo worker）；Mongo Debug 归档含统一观测符号；另跑新 HTTP/RPC 完整契约集 |
| `network_gate.sh` | net 严格闭包完整注册集与 JUnit 一致、零跳过；既有必选清单和 pingpong 复跑不放宽 |
| `redis_net_gate.sh` | 新 Redis 独立构建，复用 `tests/redis/live/run.sh` 的独占后端门禁 |
| `live_redis_gate.sh` | 校验新 Redis 测试和示例实际存在，复用同一 harness；不保留其它 Redis transport 链 |
| `live_mongo_gate.sh` | 保留 Mongo 在线、停止态错误、重启恢复的真实容器验收 |

HTTP/Redis 新栈不使用 Mongo 的统一 debug 计数；它们由生产状态、真实 loopback 与关闭断言验证，不要求虚构 debug 符号。Release 归档路径为 `bbt_infra_http_net/`、`bbt_infra_redis_net/` 与 `bbt/infra/`，不再使用旧目录。

## 真实 Redis 与 label

`tests/redis/CMakeLists.txt` 把命令、连接池、握手、宿主排空等需要真实 Redis 的用例标为 `live`；分帧、连接失败与关闭竞争的代表项（`fragmented_reply`、`connect_failure_owned`、`close_pending_command_once`）为 `smoke;unit`，使用独占原始对端，不依赖共享服务。`tests/redis/live/run.sh <build-dir>` 启动动态 project/端口的真实 Redis 容器，运行 **全部** `redis.net.*`（包含 unit/live/async 编译项）和公开消费示例，检查注册=执行、零跳过；trap 只清理本 project。缺 docker、compose、产物或健康超时直接失败。

live workflow 显式开启新 Redis，只构建 `Test_redis_net_contract`、`redis_net_example`、`Test_mongo_live`，不重跑本地全量。普通 PR 不运行外部服务，深度入口不删除真实后端覆盖。

## 文档自动发布与受控发版 CI

Release 的 `sanitizer` 矩阵与功能 gate 并行。ASan+UBSan 和 TSan 各在独立 runner 上使用受信任的门禁脚本，按同一个 `source_sha` 构建并核验 coroutine pin。两档都必须成功，RC 和 Stable 才能进入发布审批。`dry_run` 也跑两档。测试和预置故障诊断随各档结果上传，本地复现见[网络插桩对照](testing.md#网络插桩对照)。

- **Experimental（`.github/workflows/experimental.yml`）**：PR、main push 和手动触发均在独立 runner 上以锁定 Boost.Context、coroutine 构建 MCP core/stdio/HTTP 和 Consul，实跑协议与 loopback 契约并上传 JUnit。该 workflow 结果独立于主 CI 和发布作业。入口 `scripts/ci/experimental_gate.sh` 可用 `BUILD_DIR`、`COROUTINE_DIR`、`BOOST_PREFIX` 指向独立构建树和锁定依赖在本地复现。
- **文档站（`.github/workflows/docs.yml`）**：固定 Doxygen 1.15.0（SHA256 校验）与 Doxygen Awesome v2.4.2，启用 `DOCS_WERROR=1`。相关 PR 与手动触发（独立并发组）仅构建并上传 `ai-docs` artifact；`main` 上 `CI` 成功完成后先核验目标 SHA 仍为最新 `origin/main` HEAD（防旧 CI 回写新文档），再将 HTML 站点与 `/ai/` 分层 Markdown 部署至 GitHub Pages。仓库前置设置：`Settings -> Pages -> Source` 选择 `GitHub Actions`。
- **受控发版（`.github/workflows/release.yml` + `scripts/ci/release_gate.py`）**：全 hosted `ubuntu-24.04`，`workflow_dispatch` 输入 `release_kind (rc|stable)`、`version`、`source_sha`、`rc_tag`、`dry_run` 与预留压测开关 `run_stress_gate`。`gate` 阶段执行三段版本同源/资格/main CI 校验、全套功能与真实 Redis/Mongo live 门禁、`DOCS_WERROR=1`（非变量公开接口零告警）文档与 `api-surface.json` 校验及资产打包（通过 `gate` outputs 传递产物名支持失败重试）；`publish` 阶段运行在独立 runner 并受 GitHub Environment（`release-rc` / `release-stable`）人工审批保护，经 4 项资产与 `SHA256SUMS.txt` 完整准入校验后，先建不可移动 tag 与草稿 Release、上传全部资产并核验状态/大小/digest 后再正式公开并回读。若资产上传中途失败，对外不暴露残缺 Release（仅留草稿）；因不可移动 tag 已存在，不得覆盖或移动既有 tag，维护者应先在 GitHub Releases 人工核查/删除未公开草稿，确认失败根因后改为推进下一个版本号（如 `-rc.<N+1>`）重新触发发版。仓库前置设置：创建 `release-rc` 与 `release-stable` Environment 并配置审核人；若开启 `v*` tag ruleset，配置专用 deploy key secret `RELEASE_TAG_SSH_KEY`（未配置时回落至受 Environment 保护的 `GITHUB_TOKEN`）。

## 维护检查

```bash
PYTHONDONTWRITEBYTECODE=1 python3 scripts/ci/tests/run_tests.py
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest \
  scripts/ci/test_changed_files.py scripts/ci/test_check_docs.py \
  scripts/ci/tests/test_version_sync.py scripts/ci/tests/test_api_surface.py \
  scripts/ci/tests/test_release_gate.py
python3 -I scripts/ci/check_version_sync.py --root .
DOCS_WERROR=1 bash scripts/docs/build_docs.sh
python3 -I scripts/ci/api_surface.py --check \
  --xml-dir build-docs/xml --modules scripts/docs/modules.json --baseline docs/api-surface.json
python3 -I scripts/ci/check_docs.py --root . --readme-max 200
```

`check_format_diff.sh <base>` 只核对改动 C/C++ 行。本地命令与并发约束见 [测试策略](testing.md) §6。脚本已接线不代表远端 CI 或跨仓集成已通过。
