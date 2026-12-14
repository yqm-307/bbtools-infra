# AGENTS.md — bbtools-infra

## 工程定位与独有边界

现代 C++ 工具层与基础接入层：第三方适配、执行域、错误映射、连接/资源生命周期与基础动态配置。不承载 framework 的 App/Service、业务 schema、发现治理、灰度发布或配置生效策略，也不是 IaC 仓。

- **顶层目录**：`bbt/`、`tests/`、`examples/`、`proto/`、`cmake/`、`docs/`、`scripts/`、`.github/`、`.config/`、`third-party/`（只固定公共规范 submodule，不放本仓实现、依赖或运行产物）；不新增顶层目录。
- **源码与 adapter 边界**：源码统一在 `bbt/infra/<模块>/`（公共命名空间 `bbt::infra::<模块>`），公共头与实现按模块并置，私有实现放模块 `detail/`，公开 target 导出仓根 include 路径；构建开关以 `CMakeLists.txt` 的 `option()` 为准。第三方类型、异常、线程模型不进入公共 API；adapter 负责 I/O、取消/关闭、错误映射与资源寿命，coroutine 只负责运行时等待/唤醒；等待结束、逻辑关闭与物理回收按各模块契约区分。
- **依赖、跨仓与旧仓迁移**：`bbt_core` 已冻结不新增依赖（`BBT_CORE_SOURCE_DIR` 仅过渡兼容，见 `docs/conventions.md` §3）；依赖版本按 [docs/guides/development.md](docs/guides/development.md)「依赖版本选择」。framework 外程序可直接消费本仓，经 framework 使用不得绕过其生命周期、配置或安全约束。旧仓（`bbtools-http`/`rpc`/`network`/`conet`）只作历史素材，归档、只读、删除、重命名或消费者切换须先确认。

<!-- omh:agent-instructions:begin -->
- **协程入口与存量迁移**：执行域、Co-only 入口与存量迁移遵循 [docs/conventions.md](docs/conventions.md) 第十一节；旧示例不得作为新增代码的入口或原生等待先例。写调用代码时从 [bbtools-coroutine](https://github.com/yqm-307/bbtools-coroutine) README 按本次构建实际消费版本读 `.github/skills/bbtools-coroutine/SKILL.md`、`docs/guides/async-usage.md` 与 `docs/guides/user-guide.md`；公共入口用 `<bbt/coroutine/coroutine.hpp>`，顺序流程优先 `bbt_co_await` + `bbt_co_return`，仅需延迟执行、保存后消费或 detached 提交时保留 `bbt_co_bind` / `bbt_co_fire`，不照搬 `socketpair_adapter` 的原生等待、`join` 或内部接口。
<!-- omh:agent-instructions:end -->

## 规范与真源入口

新 clone / worktree 先运行 `git submodule update --init --recursive`。优先级：**用户最新明确指令 > 本文与本仓 `docs/` > `third-party/bbtools-pub`**（冲突时以本仓为准并在交付中报告差异；单仓特例写回本仓）。

- **家族公共真源**：根路由 `third-party/bbtools-pub/README.md`；协作、主干可逆边界、提交规范、自驱独立审查与仓库卫生见 `third-party/bbtools-pub/docs/collaboration.md`；唯一代码审查规则见 `third-party/bbtools-pub/docs/review.md`（变更候选预筛见 `third-party/bbtools-pub/tools/lint/review_prep.py`）；家族 C++ 约定见 `third-party/bbtools-pub/docs/cpp/`。

| 任务 | 本仓真源 |
|---|---|
| 稳定契约、版本与发布 | `docs/stability.md`、`CHANGELOG.md`、`bbt/infra/Version.hpp`、`docs/api-surface.json` |
| 架构契约与决策 | `docs/architecture/`（执行域、关闭、生命周期接缝、RPC 分层等）、`docs/decisions/`；跨仓架构基调见 `bbt-framework` 仓 `docs/architecture/distributed-framework-baseline.md` |
| 编码约定与格式 | `docs/conventions.md`、`.clang-format`、`.editorconfig` |
| 模块状态与示例 | `README.md` 模块表（交付状态真源，链到各模块 `docs/guides/*.md`）、`examples/` |
| 为已提交的 C++ 或 CMake 改动选测 | 先按 `third-party/bbtools-pub/docs/cpp/build-and-test.md` 的「用改动影响简报选测」确定范围，再按 `docs/guides/testing.md` 执行。 |
| 测试、开发与 CI | `docs/guides/testing.md`、`docs/guides/development.md`、`docs/guides/ci.md`（PR 唯一 required check 为 `result`；普通 PR 跑 smoke 与变更命中的 focused；真实 Redis/Mongo `live` job 走 `workflow_dispatch`） |
| 本地 Git 门禁 | `.config/lint.toml`、`.config/bbt-git-hooks`（`git config --local core.hooksPath .config/bbt-git-hooks`，规则见 `third-party/bbtools-pub/tools/git-hooks/README.md`） |

## 常驻硬护栏

1. 非 `main` 功能分支内围绕明确任务的开发、测试、自驱独立审查、仓内既定门禁、`commit`、`push` 与开 PR 自主推进；**绝不直推 `main`、不自行合并或发布**（Merge 由用户审核或明确批准）。
2. 不覆盖他人已有未提交改动、不强制推送、不修改 `.env` 或泄露凭据、不终止他人进程。
3. 本地构建并发固定 `flock /tmp/bbt-build.lock cmake --build <dir> --parallel 2`（开启 ccache），测试 `ctest -j1`；禁止无参并行构建；提交前跑 `bash scripts/ci/check_format.sh --staged`。
4. 其余家族拓扑、提交格式（Author 固定本机 `yqm-307`）、自驱独立审查触发范围（含本文件、公共契约与并发/寿命路径）及仓库卫生，一律遵循 `third-party/bbtools-pub/docs/collaboration.md`。
