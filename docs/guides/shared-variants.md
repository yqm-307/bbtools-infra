# lite/full 共享库与平台支持

## 选择产物

- `BBT_INFRA_BUILD_LITE=ON`：`bbt::infra_lite`，固定 common、net、HTTP、RPC 和 TLS，带所需 coroutine 运行时，不查找 Mongo/Redis/Consul/MCP。
- `BBT_INFRA_BUILD_FULL=ON`：`bbt::infra_full`，相同的基础能力，加上显式打开的 `BBT_INFRA_CONFIG`、`BBT_INFRA_MONGO`、`BBT_INFRA_REDIS_NET`、`BBT_INFRA_CONSUL`、`BBT_INFRA_MCP` 等。共享配置中 Config/Mongo 不默认开启；已开启的模块缺必需依赖时拒绝配置。使用新的构建目录，以免继承历史 cache 开关。
- 两个开关默认 OFF：保留历史模块目标及其默认行为。`BBT_INFRA_NETWORK_ONLY` 是独立的历史模块入口，不能与共享变体开关叠加。`BBT_INFRA_HTTP_NET=OFF` / `BBT_INFRA_RPC_NET=OFF` 不会从共享变体剔除协议。

同一次构建可生成两个库，但各自链接自己的对象闭包。应用按进程选择一个变体，不要混用两种共享库，也不要额外链接同一实现的模块静态库。Windows 不额外链接 `bbt_coroutine.lib`；Linux 继续使用上游 `libbbt_coroutine.so`。不承诺不同编译器、CRT 配置、依赖或 infra 版本之间的 C++ ABI。

## 开发构建

使用 CMake 3.21+、Ninja 和 C++17。环境 `BBT_COROUTINE_SOURCE_DIR`、`BBT_PROTOBUF_PREFIX` 可由同名 `-D` 参数覆盖；Boost、OpenSSL 使用 `CMAKE_PREFIX_PATH` / `Boost_DIR`、`OPENSSL_ROOT_DIR`。依赖只读使用，不需要系统安装。

```sh
export BBT_COROUTINE_SOURCE_DIR=/path/to/coroutine-checkout
export BBT_PROTOBUF_PREFIX=/path/to/locked-linux-protobuf-prefix
cmake --preset linux-lite -DCMAKE_CXX_COMPILER_LAUNCHER=ccache \
  -DBBT_COROUTINE_PINNED_SHA="$(<cmake/coroutine.sha)"
flock /tmp/bbt-build.lock cmake --build --preset linux-lite --target infra_lite_tcp_consumer infra_lite_http_consumer infra_lite_rpc_consumer
ctest --test-dir build/linux-lite -j1 --output-on-failure --no-tests=error -L '^variant-smoke$'
```

Linux 也提供 `linux-full` / `linux-all`。锁定 protobuf 包前缀见 [provenance](../dependencies/protobuf-3.21.12.provenance.md)。生成阶段不要求设置 `LD_LIBRARY_PATH`；共享变体链接同前缀的锁定 DSO；旧模块入口仍优先用静态库。

Windows 从 **x64 Developer PowerShell / Prompt** 进入。实际平台与 MSVC x64 架构由 CMake 检查，preset 名不能伪装工具链。Boost 1.90.0 context 用 [coroutine Windows 指南](https://github.com/yqm-307/bbtools-coroutine/blob/65da45e885c77ad9445d3d45abd8b0cdc89f59a1/docs/guides/windows-support.md) 的 `prepare_boost.ps1` 构建。OpenSSL 提供 x64 的头、import `.lib` 及运行 DLL。RPC 前缀放两个经锁定的 Ubuntu 源码包，configure 校验并准备本地源码，构建产生原生 `protoc.exe` 与同源 MSVC 静态 `.lib`。不用 Linux triplet、Linux loader 或 `LD_LIBRARY_PATH`。Windows 共享构建要求 `cmake/coroutine.sha` 的干净检出；导入桥面针对这个 pin。

```powershell
$env:BBT_COROUTINE_SOURCE_DIR = '<coroutine checkout>'
$env:BBT_PROTOBUF_PREFIX = '<directory with locked protobuf source archives>'
cmake --preset windows-lite -DCMAKE_PREFIX_PATH='<Boost prefix>' -DOPENSSL_ROOT_DIR='<OpenSSL x64 prefix>'
cmake --build --preset windows-lite --target infra_lite_tcp_consumer infra_lite_http_consumer infra_lite_rpc_consumer
$env:PATH = '<OpenSSL x64 bin>;' + $env:PATH
ctest --test-dir build/windows-lite -j1 --output-on-failure --no-tests=error -L '^variant-smoke$'
```

对应的 `windows-full` / `windows-all` 只选择产物，不默认开启额外模块。单独部署时，将所选 infra DLL 及其 OpenSSL DLL 放到应用 exe 同目录，或由应用设置受控 DLL 搜索位置。部署的是 DLL；同名 `.lib` 是链接阶段的 import library，不在运行时加载。通过 `std::error_code` 与仓内错误契约识别失败，不解读 WinSock 或 POSIX 常量。Windows 不提供 Linux 透明 Hook、Unix domain socket、`SO_REUSEPORT`，也不承诺 MinGW、clang-cl、ARM64 或 x86。

## 构建树或安装树消费

源码构建使用 `add_subdirectory(...)` 后直接链接选定 `bbt::infra_lite` 或 `bbt::infra_full`。安装树可用 `cmake --install <build> --prefix <prefix>`，消费者用 `find_package(BbtInfra CONFIG REQUIRED)` 和同名 target，配置的 `CMAKE_PREFIX_PATH` 包含安装前缀和 Boost。Linux 安装随带锁定 protobuf runtime 与 coroutine DSO；OpenSSL 和显式可选模块依赖仍由部署方提供。样例见 [共享消费者](../../examples/consumers/shared/README.md)。

Windows 共享消费使用 `RuntimeMain`/`RuntimeOptions` 启动。`<bbt/infra/common/CoWait.hpp>` 提供的 `bbt::co::sync::CoWaiter` 也使用所选 DLL 内的同一运行时；等待必须在受管协程中调用，不需要额外链接 coroutine。DLL 不作为上游 coroutine 的完整 SDK，不在 exe 中直接操作 coroutine 的 `GlobalConfig` 或依赖其私有 ABI。

## 验证边界

| 组合 | 验证入口 / 边界 |
| --- | --- |
| Linux lite、基础 full、两者同构建 | 共享 consumer 分进程；既有 net/HTTP/RPC 冒烟与聚焦；ELF 动态依赖与符号门禁 |
| Windows x64/MSVC lite | 真机 DLL 与 import `.lib`，共享消费者走 TCP、HTTP/1.1（含复用、正常关闭与 TLS）、RPC wire/session 与关闭；非 Linux Hook 路径 |
| Windows x64/MSVC full / all | 基础闭包及已明确准备的选配单独验证；不承诺所有附加模块 |
| Windows Mongo、Redis、Consul、Config | 不从基础闭包验证推断可用；选配以各自的实际依赖、构建与行为证据为准 |
| Windows MCP / MCP schema | 共享 full 配置明确拒绝；stdio 及 schema 的底层依赖尚未移植 |

[ADR 0033](../decisions/0033-cross-platform-lite-full.md) 保存 #211 的构建模型与平台中性契约；[CI 指南](ci.md) 区分本地结果与远端运行结果。
