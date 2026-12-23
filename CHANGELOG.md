# Changelog

本文件记录 `bbtools-infra` 所有面向消费者的接口、行为与发布变更，格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本与弃用规则见 [稳定契约与发布策略](docs/stability.md)。

## [Unreleased]

### Added
- 新增独立 `bbt::infra_lite` / `bbt::infra_full` 共享库选项及 Linux、Windows x64/MSVC presets。lite 固定包含 coroutine、common、net、HTTP、RPC 与 TLS；full 按显式选项增加模块。消费、部署和平台边界见[共享库指南](docs/guides/shared-variants.md)。

### BREAKING
- `net::Address` 不再接受原生地址结构；改用 `Ip`/`Unix` 构造，或从 socket 查询地址。`net::NativeSocket` 改用全宽 `Handle()`/`Release()`，读取窥视用 `ReceiveMode::Peek`，方向关闭用 `ShutdownDirection`，发送不再接收原生 flags。迁移及各平台边界见 [ADR 0033](docs/decisions/0033-cross-platform-lite-full.md)。
- 同步 `bbtools-coroutine` 固定版本至 `a3b2b8d`（含 #484–#487）：公共命名空间由 `bbt::coroutine` 统一收口为 `bbt::co`（无兼容别名），移除 `bbtco_defer`/`detail::Defer` 与自由函数 `Chan<T, N>()`（改用 `bbt::co::sync::Chan<T, N>::Create()`），并新增带 `argc/argv` 透传的 `RuntimeMain::RunWith*Args*` 与 `BBTCO_MAIN_WITH_*ARGS*` 宏。下游源码消费者需同步替换命名空间并全量重编译。
- 重整仓内目录与头文件命名：新增顶层统一入口 `<bbt/infra/infra.hpp>` 与各模块统一入口 `<bbt/infra/<module>/<module>.hpp>`；原 `bbt/infra/` 根目录公共基础件收拢至 `bbt/infra/common/`（原 `ICoObject.hpp` 更名为 `common/CoWait.hpp`，`rpc/codec/PositionalCodec.*` 归入 `common/`，`NetError.*` 归入 `net/`）；接口头统一归入模块 `interface/`（`net/interface/`、`config/interface/ISource.hpp`）；去掉 `redis`/`rpc`/`mongo`/`mcp`/`debug` 模块文件名的冗余模块前缀（C++ 类名保持不变）；同步整顿 `tests/`、`examples/` 为按模块分目录布局。
- `http::Server`、`http::Client` 和 `mcp::McpHttpTransport` 改为 `CoRuntimeOnly`；在受管协程内创建、使用、关闭并释放，`Shutdown` 调用加 `bbt_co_await`。原生宿主只推进网络执行域并在 `Engine::Run` 返回后确认物理回收。Consul 的 `Close` / `Shutdown` 委托专属 HTTP 客户端，也改在受管协程内调用。迁移示例见 [HTTP 指南](docs/guides/http-net.md)。
- `rpc::CoRpcServer`、`rpc::CoRpcClient` 改为 `CoRuntimeOnly`。两者的 `Create`、`Close` 以及服务端 `Start` 不再接受原生调用（返回 `InvalidContext`）；在受管协程内执行生命周期入口并释放最后一个引用。参见 [RPC 指南](docs/guides/rpc-net.md)。
- `config::Watcher` 改为 `CoRuntimeOnly`。`Create`、`Close` 和 `Shutdown` 在域外返回 `InvalidContext`；在受管协程内使用并释放句柄，`Shutdown` 调用须加 `bbt_co_await`。参见 [config watch 指南](docs/guides/config-watch.md)。
- 接入新版协程语法。HTTP、Redis、RPC 和 Mongo 的顺序接口直接返回 `result<T>`。受管协程内的原位调用仍可写 `auto result = bbt_co_await cli->Set(key, value, options);`。以前保存命令返回值再执行的代码，应先保存拥有型参数，到实际执行时再调用。Redis Pipeline 仍用 `Append` 组批、`Execute` 提交，`Execute` 直接返回结果。
- 自定义 `IRedisCli`、Mongo `Collection` 或 HTTP `ResponseBody` 覆写，以及 RPC handler 的显式返回类型，改用 `bbt_co_async result<T>` 和原生 `return`。`CoRpcServer::RpcHandler` 的类型改为 `std::function<result<Response>(Request)>`。头文件和库一起升级，并重新编译调用方。
- `bbt_co_await` 是空标记。实参先求值，执行域检查由被调函数负责。调用顺序接口前应已进入受管协程，相关约定见[协程入口与调用约定](docs/conventions.md#11-执行域co-only-入口与存量迁移)。

## [0.1.0] - Unreleased

### Added
- 确立模块稳定分级：根公共头、`net`（含 TLS）、`http`、`redis`、`rpc`、`mongo`、`config` 为 **Stable**；`mcp`、`consul` 为 **Experimental**（不稳定，使用须慎重）。
- 新增公共版本头 `bbt/infra/Version.hpp`，提供 `BBT_INFRA_VERSION_*` 编译期三段版本号宏、`BBT_INFRA_VERSION_AT_LEAST` 比较宏与 `BBT_INFRA_DEPRECATED(since, replacement)` 弃用宏。
- 建立公开 API 符号基线（`docs/api-surface.json`）、版本同源校验、`DOCS_WERROR=1` 文档门禁、GitHub Pages 自动文档站（HTML + `/ai/` 分层 Markdown）及受控发版流水线（`.github/workflows/release.yml`）。

### Changed
- 固化关闭控制面语义、HTTP 协程客户端收敛与旧网络接口退役后的首个发布候选基线（用于 `v0.1.0-rc.1` 压测/疲劳测试收口与后续 `v0.1.0` 同 SHA 晋级）。
- 均衡日常 CI 与重度门禁：日常 PR 并行执行文档与公开契约检查，并跳过仅供 `live` 使用的 `deps-bundle` 打包上传。
