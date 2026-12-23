# bbtools-infra

C++17 基础接入层：TCP 网络执行域、HTTP、Redis、RPC、Mongo 与基础动态配置。依赖方向为 `bbt-framework → bbtools-infra → bbtools-coroutine`，不承载 App/Service、业务 schema 或配置治理。

## 模块状态

| 模块 | 公开 target | 稳定分级 | 当前边界 |
|---|---|---|---|
| TCP 网络底座 | `bbt::infra_net` | Stable | Processer driver 推进；Engine + IConnection 的建连、收发、关闭与回收 |
| TLS 角色层 | `bbt::infra_net` | Stable | `TlsSource` / `TlsAcceptor`，TLS 1.2、可选 mTLS、原始回收凭据与协议错误语义；见 [TLS 指南](docs/guides/tls-net.md) |
| HTTP Client / Server | `bbt::infra_http_net` | Stable | 唯一现役 HTTP 实现；连接池、HTTP/1.1、请求级派发（每连接 reader/parser + 请求任务 + 单顺序 writer）与流式响应；见 [HTTP 指南](docs/guides/http-net.md) |
| Redis | `bbt::infra_redis_net` | Stable | 单连接与有界池，RESP2/RESP3、物理 Session、Pipeline/Transaction、Pub/Sub、可选 TLS 与 Sentinel 发现；见 [Redis 指南](docs/guides/redis-net.md) |
| RPC | `bbt::infra_rpc_net` | Stable | RPC 会话（`SessionFrame` + u32be + Hello/HelloAck），锁定 protobuf 3.21.12；不依赖 HTTP 开关；见 [RPC 指南](docs/guides/rpc-net.md) |
| Mongo | `bbt::infra_mongo` | Stable | bounded native worker bridge、BSON；`Collection::Close()` 只封本句柄，`MongoClient::Shutdown()` 限时等待自有 worker 收口 |
| 动态配置 | `bbt::infra_config` | Stable | 内存源、文件源与 watch；`Close` 立即封口，`Shutdown` 只限时等待已获准的回调；见 [config 指南](docs/guides/config-watch.md) |
| Consul 注册发现 adapter | `bbt::infra_consul` | **Experimental** | 不稳定，生产使用须慎重；agent HTTP API 注册、注销与健康发现，专属 HTTP Client；见 [Consul 指南](docs/guides/consul-registry.md) |
| MCP | `bbt::infra_mcp_*` | **Experimental** | 不稳定，生产使用须慎重；可选模块（stdio / Streamable HTTP / JSON Schema 校验），不属于默认构建 |
| 高层 UDP | 无 | — | 显式 include 拒绝；NativeSocket datagram 原语与测试保留 |

旧 HTTP/TCP/UDP/transport/Redis 实现与旧扁平网络入口已移除，不保留转发兼容副本。`Close` 立即封口；有排空职责的上层类型另提供有限期限 `Shutdown`，Engine 的 `Shutdown()` 只停接纳，见 [关闭契约](docs/architecture/close-options-contract.md)。公共底座统一入口为 `<bbt/infra/infra.hpp>`，各模块分别提供 `<bbt/infra/<module>/<module>.hpp>` 统一入口头。

执行域与入口告警：受管协程内不得阻塞 OS 线程、等待 native CV/join/`future`；阻塞型第三方调用只能留在 adapter 的 native 执行域。示例与消费骨架只写 `bbtco_main`（`BBTCO_MAIN*` 生成 native main），不得自行 `g_scheduler->Start`、建 runner 线程或 `future.wait/get`；Engine 只由应用入口 native host hook 在主线程调用一次 `Run`，主任务用 `Engine::CoWaitRunning` 等 Running，`EngineLifecycle` 与其 runner/join 路径已删除。`examples/http`、`examples/mcp/http` 已迁移到该入口，其余示例仍是旧入口，新增代码不得以其为先例。规则详见 [代码约定 §11](docs/conventions.md)。

## 构建与消费

Linux 和 Windows x64/MSVC 可以构建独立的 `bbt::infra_lite` 与 `bbt::infra_full`。
lite 固定包含 common、net、HTTP、RPC、TLS 和必要的 coroutine；full 自己组装同样的底座，
只加入显式启用的模块。开关默认关闭，不改变以下历史模块入口。两种共享库不互链，应用按进程二选一。
参见 [构建 presets、消费与平台支持矩阵](docs/guides/shared-variants.md)。

源码和公共头统一位于 `bbt/infra/`（`common/`、`net/`、`http/`、`redis/`、`rpc/`、`mongo/`、`config/`、`diagnostic/`、`consul/`、`mcp/`），接口放模块 `interface/`，私有头放模块 `detail/`。消费者只链接公开 target，include root 由 target 传播。依赖默认使用所选本地源码的当前内容；指定版本与设计要求见[依赖版本选择](docs/guides/development.md#依赖版本选择)。

```bash
cmake -S . -B <build> -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER_LAUNCHER=ccache \
  -DBBT_COROUTINE_SOURCE_DIR=<本地 coroutine Git 源码目录>
cmake --build <build> --target http_net_example --parallel 2
ctest --test-dir <build> -j1 -R '^example_http_net_consumer$' --output-on-failure
```

默认启用 net、HTTP、config；Mongo 仅在显式 driver 前缀可用时产生目标。Redis/RPC 默认关闭，开启后缺 hiredis/protobuf 前缀会配置失败，不会静默跳过。Redis 使用 `-DBBT_INFRA_REDIS_NET=ON -DBBT_HIREDIS_PREFIX=<hiredis 1.4.0 私有前缀>`；RPC 使用 `-DBBT_INFRA_RPC_NET=ON -DBBT_PROTOBUF_PREFIX=<锁定 3.21.12 私有前缀>`。Mongo 的 `BBT_MONGOCXX_PREFIX` / `BBT_MONGOC_PREFIX` 必须成对设置。`BBT_INFRA_NETWORK_ONLY=ON` 只接入 net 和选中的协议，HTTP 如不需要可显式关闭。

## 验证与文档

- [稳定契约与发布策略](docs/stability.md)与 [变更日志](CHANGELOG.md)：模块 Stable/Experimental 分级、公开面边界、弃用窗口与 RC/Stable 发版规则。
- [示例](examples/README.md)：公开 target 的独立消费。
- [测试策略](docs/guides/testing.md)与 [CI](docs/guides/ci.md)：PR smoke + 直接耦合 focused；真实 Redis/Mongo 由独占 live 环境执行，不以 skip 冒充通过。
- [开发规范](docs/guides/development.md)、[代码约定](docs/conventions.md)、[Agent 规范](AGENTS.md)。
- [本地设计检查](docs/guides/design-lint.md)：`lint --design` 的配置、命令与报告说明。
- [bbtools-pub README](https://github.com/yqm-307/bbtools-pub/blob/main/README.md)：跨仓设计、编码、Review 与用例设计规范入口（`third-party/bbtools-pub` 固定 submodule，clone 后 `git submodule update --init --recursive`）。
- API 文档导出：`scripts/docs/build_docs.sh`（需 `doxygen` 1.15.0、`dot`；默认输出 `build-docs/`，产物含 `site/` HTML 与 `ai/` 分层 Markdown）；CI 零告警检查接入 `ci.yml`，`main` CI 成功后经 `docs.yml` 自动部署 GitHub Pages。
- [网络执行域契约](docs/architecture/gnet-network-execution.md)与 [历史决策](docs/decisions/)；ADR 正文保留原决策，不代表旧 API 仍可消费。
- [Consul 指南](docs/guides/consul-registry.md)：agent HTTP adapter 的契约、错误映射、关闭语义与真后端验证。

本地使用 `flock /tmp/bbt-build.lock` 串行重任务、ccache、`--parallel 2`、`ctest -j1`；只跑冒烟、本次功能及直接耦合测试，完整回归由 CI 执行。跨仓消费者切换和独立审查须另有实测，不由本仓构建通过替代。