# Plan：bbtools-infra 接口契约固化、分层 CI 与首版发布体系

> 状态：已批准，实施中

## 一、背景与变更概述

### 1.1 背景与动因

`bbtools-infra` 已在 PR #195 完成关闭控制面收敛、HTTP 协程客户端收敛与旧网络接口退役，仓库模块形态基本稳定。当前仓库仍处于「无版本号、无 Git tag、无兼容承诺、无发版流水线」的演进态：

1. 对外契约与内部实现缺乏可检查的冻结边界：尚无版本与弃用规范、无公开 API 符号基线，也无编译期弃用宏，难以阻止后续改动无感破坏公开接口。
2. API 文档尚未闭环：虽然已有 `scripts/docs/build_docs.sh`（Doxygen 1.15.0 产出 HTML 与 AI 分层 Markdown），但未接入 CI，现存公开头尚有 381 条 Doxygen 告警（覆盖率 781/1428），且部分 `detail` 命名空间符号泄漏进了公开文档输出。
3. CI 缺乏发版入口与清晰耗时均衡：日常 `ci.yml` 的 PR 路径无条件打包上传仅供 `live` 使用的 `deps-bundle`，且缺乏独立的发布门禁（`release.yml`）及未来数小时级压测/疲劳测试的接入层。

本计划先落地「稳定契约与弃用规则 + 均衡分层的日常/文档/发版 CI + 公开文档收口」，完成首个发布候选 `v0.1.0-rc.1`；发完 RC 后再回头开展压测、疲劳测试与性能优化，缺陷收敛后再晋级正式稳定版 `v0.1.0`。

### 1.2 变更内容

- **新增稳定契约与版本基础设施**：
  - 新增 `docs/stability.md`，确立模块稳定分级（Stable / Experimental）、源码级兼容承诺、弃用过渡窗口与 RC -> Stable 晋级规则。
  - 在 `CMakeLists.txt` 声明项目 `VERSION`，新增公共头 `bbt/infra/Version.hpp`（版本宏与 `BBT_INFRA_DEPRECATED(since, replacement)` 弃用宏），新增 `CHANGELOG.md`。
- **新增公开 API 契约基线与文档收口**：
  - 收紧 `scripts/docs/Doxyfile` 排除内部 `*detail*` 命名空间泄漏，同步 `README.md` 与 `scripts/docs/modules.json` 陈旧状态。
  - 新增公开 API 基线提取与比对脚本 `scripts/ci/api_surface.py` 及基线快照 `docs/api-surface.json`（Stable 破坏性删改阻断，Experimental 仅报告）。
  - 分模块清零公开头 Doxygen 告警并开启 `DOCS_WERROR=1`。
- **变更日常 CI 并新增文档与发版流水线**：
  - 变更 `.github/workflows/ci.yml`：新增与构建并行的 `api-contract` 作业（Doxygen 零告警 + 版本同源 + API 基线比对）汇总进唯一 required check `result`；裁掉 PR/smoke 路径下多余的 `deps-bundle` 打包上传以缩短平时开发 CI 耗时。
  - 新增 `.github/workflows/docs.yml`：复用 `bbtools-coroutine` 范式，PR 构建报告，`main` CI 绿后自动发布 HTML + `/ai/` 分层 Markdown 至 GitHub Pages。
  - 新增 `.github/workflows/release.yml` 与 `scripts/ci/release_gate.py`：提供 `workflow_dispatch` 受控发版入口，在 `gate` 阶段执行全套功能/契约/live/文档门禁（预留后续数小时级压测/疲劳测试槽位），经 Environment 审批后由独立 `publish` 作业创建不可移动 tag 与 GitHub Release。

### 1.3 目标、非目标与影响范围

- **目标**：
  - 建立可执行、可审计的接口契约与弃用治理体系，使正式 `v0.1.0` 之后不再发生无声明的破坏性改动。
  - 保持日常 PR CI 为分钟级快反馈，全套功能/live 门禁与未来数小时级压测/疲劳测试按层级解耦。
  - 全部 CI 与发版链路运行在 GitHub public 免费资源（hosted `ubuntu-24.04` + 官方免费容器镜像），零第三方付费与新基础设施阻塞。
  - 跑通首个发布候选 `v0.1.0-rc.1` 的全套发版验证。
- **非目标**：
  - 本计划**不实施**压测、疲劳测试、内存检漏或性能优化（仅在发版流水线预留接入槽位，待 `v0.1.0-rc.1` 发布后另行开展）。
  - **不承诺**跨版本 C++ 二进制 ABI 兼容（维持 `add_subdirectory` 源码级 API + 行为契约兼容）。
  - **不引入**自托管 runner、私有镜像仓库或新包管理发布渠道（CPack/Conan/vcpkg）。
  - **不改动**任何业务模块的运行时行为或破坏现有公共 API 签名。
- **影响范围**：
  - 公共头与构建：`CMakeLists.txt`、`bbt/infra/Version.hpp`（拟新增）、各模块公开头 Doxygen 注释（零语义变更）。
  - 文档与契约：`docs/stability.md`（拟新增）、`CHANGELOG.md`（拟新增）、`docs/api-surface.json`（拟新增）、`README.md`、`AGENTS.md`、`docs/guides/ci.md`、`docs/guides/development.md`、`scripts/docs/Doxyfile`、`scripts/docs/modules.json`。
  - CI 与脚本：`.github/workflows/ci.yml`、`.github/workflows/docs.yml`（拟新增）、`.github/workflows/release.yml`（拟新增）、`scripts/ci/api_surface.py`（拟新增）、`scripts/ci/release_gate.py`（拟新增）、`scripts/ci/changed_files.py`、`scripts/ci/release_gate.sh` 及配套单测。

---

## 二、需求与验收场景

### 新增需求

#### 需求 1：模块稳定分级与公开契约边界明确可查
仓库必须区分 **Stable** 与 **Experimental** 两级模块，并明确受保护公开面与排除面：
- **Stable**：公共根头（`Result`、`NetError`、`NetworkTypes`、`ICoObject`、`Codec`、`ValueCodec`、`Version`）以及 `net`（含 TLS）、`http`、`redis`、`rpc`、`mongo`、`config`。
- **Experimental**：`mcp`、`consul`（文档醒目标注不稳定、使用需慎重，不承诺不发生破坏性变更）。
- 排除面：`detail/`、`debug/`、`impl/`、`__T*.hpp` 实现头、`net/Udp.hpp` 显式拒绝头以及 `*detail*` 命名空间内部辅助符号，均不得被视为公开稳定契约。

##### 场景：公开文档导出不泄漏内部实现符号
- **前提（GIVEN）**：公开头文件包含处于 `detail` 或 `*_detail` 命名空间的内部辅助类型
- **当（WHEN）**：执行 API 文档导出与公开面提取
- **则（THEN）**：产出的 HTML、AI 分层 Markdown 与公开 API 基线均不包含任何内部 `detail` 命名空间符号，且所有 Experimental 模块页面显式标注不稳定提示

##### 场景：消费者检查当前版本与编译期弃用提示
- **当（WHEN）**：消费方包含公开版本头并调用标注弃用的接口
- **则（THEN）**：消费方可在编译期读取主/次/修订版本号，且编译器输出包含弃用起始版本与替代入口的弃用告警

#### 需求 2：破坏性变更受弃用窗口与自动化基线守门
自正式 `v0.1.0` 发布起，对 Stable 模块的破坏性改动必须先声明弃用（编译期弃用提示 + 文档 `@deprecated` + `CHANGELOG.md` 登记）并至少保留 2 个 minor 版本过渡，才允许在后续版本移除；预发布候选（`-rc.<N>`）期间允许为压测与验证暴露的缺陷做受控调整，但仍须同步更新 `CHANGELOG.md` 与基线。

自动化检查必须能够识别 Stable 模块中已冻结符号的删除或签名变更并予以阻断；对 Experimental 模块的签名变化只报告、不阻断。

##### 场景：PR 无声明删除或修改 Stable 公开符号
- **前提（GIVEN）**：仓库存在已锁定的公开 API 基线，某 PR 删除了 Stable 模块的一个公开函数或修改了其参数/返回签名
- **当（WHEN）**：执行公开 API 基线比对检查
- **则（THEN）**：检查返回非零失败，报告具体模块、头文件与受影响符号，阻止 PR 在无感知情况下合入

##### 场景：PR 仅新增 Stable 公开符号或修改 Experimental 接口
- **当（WHEN）**：PR 在 Stable 模块新增兼容符号，或修改 Experimental 模块（`mcp`/`consul`）的公开签名并同步更新基线
- **则（THEN）**：Stable 兼容新增与 Experimental 变更均不被误判为破坏性阻断；未同步基线文件时给出清晰的更新指引

#### 需求 3：公开 API 文档零告警且持续自动导出
公开头文件必须通过 Doxygen 零告警检查（`DOCS_WERROR=1`），并在 `main` 分支 CI 通过后自动发布最新 HTML 文档与 `/ai/` 分层 Markdown 文档。

##### 场景：PR 引入缺注释或损坏的公开接口文档
- **当（WHEN）**：PR 新增未写文档注释的公开类/函数，或引入 Doxygen 语法/引用错误
- **则（THEN）**：并行运行的文档与契约检查作业失败并汇总到 `result` 判红，阻止带文档缺陷的公开接口合入

##### 场景：main 集成 CI 通过后自动更新文档站
- **前提（GIVEN）**：`main` 分支的 `CI` 工作流以 `success` 结束
- **当（WHEN）**：文档工作流响应 `CI` 完成事件
- **则（THEN）**：工作流检出该次 `CI` 对应的精确提交，导出 HTML 与 `/ai/` Markdown，上传 `ai-docs` 产物并发布至 GitHub Pages

#### 需求 4：受控的 RC 与 Stable 发布流水线
版本发布必须通过专用发布工作流手动触发，严格区分 `rc` 与 `stable` 两种发布类型，所有校验均 fail-closed：
- 版本号格式必须为 `v<major>.<minor>.<patch>` 或 `v<major>.<minor>.<patch>-rc.<N>`，且目标 tag 与 Release 尚不存在；
- `rc` 必须指向远端 `main` HEAD，且该提交的 `main` 集成 CI `result` 作业已成功；
- `stable` 必须从已发布的同 `<major>.<minor>.<patch>` RC prerelease 的同一提交晋级；
- 版本号必须与构建脚本、`Version.hpp` 及 `CHANGELOG.md` 对应版本节完全一致；
- 必须通过全套发布门禁（Release full、Debug、Network、Redis net、真实 Redis/Mongo live、Experimental 编译/核心契约、以及 `DOCS_WERROR=1` 文档与 API 基线核验）后，再经人工 Environment 审批创建不可移动 tag 与 GitHub Release，并对远端 tag SHA 与 Release 元数据执行回读校验；
- 发布流水线必须为后续压测/疲劳测试预留独立阶段开关，使 `v0.1.0-rc.1` 可先跳过长测，待压测建设完成后无需重构发布架构即可切为正式版必过项。

##### 场景：候选提交未通过 main CI 或版本号漂移
- **当（WHEN）**：以未通过 `main` CI 的提交，或与 `CMakeLists.txt` / `CHANGELOG.md` 不一致的版本号触发发布工作流
- **则（THEN）**：`gate` 阶段立即非零失败，不进入审批与发布阶段，远端不创建任何 tag 或 Release

##### 场景：全套门禁通过并经审批完成 RC 发布
- **前提（GIVEN）**：`source_sha` 为 `main` HEAD 且 `CI/result` 为绿，所有版本真源均为 `0.1.0-rc.1`
- **当（WHEN）**：以 `release_kind=rc`、`version=v0.1.0-rc.1` 触发发布工作流并通过 `release-rc` 审批
- **则（THEN）**：全套门禁全部通过，远端创建指向 `source_sha` 的不可移动 tag `v0.1.0-rc.1` 与标记为 `prerelease` 的 GitHub Release，附件包含固定版本 HTML 文档包、AI 文档包、API 基线快照与 `SHA256SUMS.txt`，且远端回读校验通过

##### 场景：Stable 企图跳过 RC 或跨提交发布
- **当（WHEN）**：以 `release_kind=stable` 触发发布，但未提供对应 `rc_tag`，或 `rc_tag` 指向的提交与 `source_sha` 不一致
- **则（THEN）**：前置校验直接拒绝，不执行后续门禁与发布

### 变更需求

#### 需求 5：日常 CI 与重度门禁分层均衡
日常 PR / `main` push CI 必须保持快速反馈，不得将全套重度门禁或数小时长测塞入默认 PR 路径：
- 新增的文档与契约检查必须与构建测试作业并行执行，不拉长总关键路径；
- PR 默认 `smoke` 路径下不得执行仅供 `live` 作业使用的 `deps-bundle` 打包与 artifact 上传；
- 全套回归、真实容器 `live` 门禁归属手动深度调度与发版工作流；数小时级压测/疲劳测试归属独立重度层（hosted 单作业不超过 4 小时以留足平台 6 小时上限余量）。

##### 场景：普通代码 PR 执行日常 CI
- **当（WHEN）**：提交普通代码变更 PR 到 `main`
- **则（THEN）**：`api-contract` 与 `build-and-gates`（`smoke` + 命中 `focused`）并行执行，`build-and-gates` 跳过 `deps-bundle` 打包上传，`live` 按计划跳过，最终全部经 `result` 汇聚判定

##### 场景：纯文档 PR 执行日常 CI
- **当（WHEN）**：提交仅改动 `docs/` 或 Markdown 的 PR 到 `main`
- **则（THEN）**：仅执行 `changes`、`docs-check`（及命中公开文档脚本时的 `api-contract`），跳过 `build-and-gates` 与 `live`，分钟级内由 `result` 判绿

---

## 三、现状调研与技术设计

### 3.1 现状调研与约束

前置只读排查确认的关键事实：

1. **版本与标签状态**：当前 `git tag` 为空；`CMakeLists.txt` 仅声明 `project(bbtools-infra LANGUAGES CXX)`，无 `VERSION`；代码内无统一弃用宏，无 `CHANGELOG.md`。
2. **公开头与自给检查现状**：
   - 仓内公开头分布在根 `bbt/infra/` 及 8 个子模块（`net`、`http`、`redis`、`rpc`、`mongo`、`config`、`mcp`、`consul`）。
   - 头文件自给检查已按模块解耦：根 `CMakeLists.txt` 维护 `bbt_infra_header_selfcheck`（公共根头 + `mongo` + `config` + `rpc/codec/PositionalCodec.hpp`），其余模块在各自 `bbt/infra/<mod>/CMakeLists.txt` 维护独立 `*_header_selfcheck` target。
3. **Doxygen 实测现状**（本机实跑 Doxygen 1.15.0 + `scripts/docs/Doxyfile` + `export_ai_docs.py`）：
   - 现存告警共 **381 条**，说明覆盖率 **781 / 1428（54.7%）**，分布：`redis` 135、`mongo` 113、`http` 67、`net` 25、`rpc` 23、`config` 12、`mcp` 4、`Result.hpp` 1、`ValueCodec.hpp` 1。
   - `scripts/docs/Doxyfile` 仅排除路径 `*/detail/* */debug/* */impl/* */net/Udp.hpp`，未排除 `detail` 命名空间，导致 `bbt::infra::rpc::detail::RequestContextAccess` 与 `bbt::infra::redis::value_codec_detail::*` 泄漏进导出 XML 与 `manifest.json`。
   - `README.md` 与 `scripts/docs/modules.json` 存在过时描述（如 `README.md` 称 Redis Session/Pipeline 未合入但头文件已在 `main`；`modules.json` 仍提 RPC HTTP/TCP transport seam）。
4. **现役 CI 与测试现状**：
   - `.github/workflows/ci.yml` 跑在 hosted `ubuntu-24.04`，结构为 `changes -> docs-check + build-and-gates + live -> result`（唯一 required check），已有 Boost 源码缓存、ccache 对象缓存与同 run `deps-bundle` 复用机制；`live` 复用官方免费 `redis:7-alpine` 与 `mongo:7.0`。
   - `ci.yml` 第 207-219 行在 PR `smoke` 模式下也无条件打包并上传 `deps-bundle`，而 `live` 在 PR 下恒跳过。
   - `scripts/ci/release_gate.sh` 目前开启 `HTTP_NET / REDIS_NET / RPC_NET / MCP`，但未开启零额外外部依赖的 `BBT_INFRA_CONSUL` 与 `BBT_INFRA_MCP_HTTP`。
   - `scripts/ci/tests/run_tests.py` 对 `ci.yml` 有严格的结构契约断言（缓存块数、步骤顺序、深度门禁条件等），修改 `ci.yml` 必须同步更新其测试。
   - `third-party/bbtools-pub/tools/check-docs/check-bbtools-docs.py` 强制禁止 `docs/` 下文件名或目录名含日期（`YYYY-MM-DD`）与版本号（`vX.Y.Z`），并校验全仓 `.md` 相对链接存在及 `README.md <= 200` 行。
5. **可复用的家族现成范式**：
   - `bbtools-coroutine/.github/workflows/docs.yml`：Doxygen 1.15.0（锁定 sha256）+ Doxygen Awesome v2.4.2（锁定 commit）+ GitHub Pages 与 `ai-docs` artifact。
   - `bbtools-coroutine/.github/workflows/release.yml` 与 `scripts/release_gate.py`：`workflow_dispatch(rc|stable)` + `gate` + 独立 `publish`（Environment 审批 + 不可移动 tag + Release + 远端回读校验）。

整体架构与数据流：

```text
+-----------------------------------------------------------------------------+
|                bbtools-infra 契约固化、分层 CI 与发版架构                     |
+-----------------------------------------------------------------------------+
|                                                                             |
|  [单点真源]                                                                  |
|    CMakeLists.txt (VERSION) + Version.hpp + CHANGELOG.md + stability.md     |
|    scripts/docs/Doxyfile + modules.json ---> docs/api-surface.json (基线)    |
|                                                                             |
|  [Layer 1: 日常 CI (ci.yml, hosted ubuntu-24.04, 分钟级)]                    |
|    changes ----+---> docs-check (链接/命名/README) -------------------+      |
|                +---> api-contract (并行: Doxygen WERROR + 版本同源    +--> result
|                |                   + api_surface.py 基线 diff) -------+  (唯一
|                +---> build-and-gates (smoke + focused; PR跳过pack) ---+ required)
|                +---> live (PR/push 计划跳过; dispatch full|live 运行) -+      |
|                                                                             |
|  [文档发布 (docs.yml)]                                                       |
|    CI (main push) 成功 ---> Doxygen 1.15 + Awesome ---> GitHub Pages + /ai  |
|                                                                             |
|  [Layer 2: 发版 CI (release.yml, workflow_dispatch)]                         |
|    gate (ubuntu-24.04):                                                     |
|      release_gate.py validate (格式/main HEAD/CI result/版本同源/RC晋级)     |
|      --> release_gate.sh(full, 含 CONSUL/MCP_HTTP 校验) + debug_gate         |
|      --> network_gate + redis_net_gate + live_redis + live_mongo            |
|      --> DOCS_WERROR=1 导出固定版 HTML+AI + api-surface + SHA256SUMS         |
|      --> [预留槽位: stress_gate, v0.1.0-rc.1 默认 skip, 压测落完后启用]      |
|        |                                                                    |
|        v (Environment: release-rc / release-stable 人工审批)                 |
|    publish (独立一次性 ubuntu-24.04):                                        |
|      release_gate.py publish --> 不可移动 tag + GitHub Release(含附件) + 回读|
+-----------------------------------------------------------------------------+
```

### 3.2 设计方案与关键取舍

1. **基础设施选型：全托管免费 `ubuntu-24.04`（不自建镜像与自托管 runner）**
   - **选择**：沿用现役 `ci.yml` 的 hosted `ubuntu-24.04` + Boost 源码缓存 + ccache 缓存 + 同 run `deps-bundle` + 官方 `redis:7-alpine` / `mongo:7.0`。
   - **对比与理由**：对比自托管 ARC runner 或额外维护 GHCR 镜像，本方案零外部付费、零私有凭据与节点运维阻塞；唯一代价是 hosted 单作业上限 6 小时且绝对性能有虚拟化抖动，因此将未来重度压测默认控制在 1~4 小时并聚焦稳定性/泄漏/断崖回归，架构上保持与 runner 解耦，日后随时可切换。
2. **公开 API 基线提取机制：基于 Doxygen XML（不引入 libclang/abidiff）**
   - **选择**：`scripts/ci/api_surface.py` 直接消费 `build_docs.sh` 已生成的 Doxygen XML（零额外编译与依赖），提取每个公开头的模块归属、稳定等级（从 `scripts/docs/modules.json` 读取 `stability: "stable" | "experimental"`）、公开类/结构体/枚举/自由函数/宏的规范化签名与 `@deprecated` 标记，落盘为确定性排序的 `docs/api-surface.json`。
   - **判定策略**：
     - 同一 `stable` 模块下，基线中存在但当前缺失或签名改变的符号判为 **BREAKING（阻断）**；除非命令行显式提供 `--allow-breaking-file` / PR 处于允许的预发布或主版本移除窗口并带维护者声明。
     - `stable` 新增符号：仅要求同步刷新 `docs/api-surface.json`（提醒而不视作破坏）。
     - `experimental`（`mcp`/`consul`）增删改：不判破坏，但需保持基线同步（或在基线中仅记录摘要并报告差异，避免实验模块频繁改签名造成无谓噪音——**推荐**：`docs/api-surface.json` 仅锁定 `stable` 模块符号，`experimental` 模块只记录头文件清单与提示信息，既防止噪音又保持公开面可追踪）。
   - **对比与理由**：对比 `abidiff`/符号表方案，我们承诺的是源码级 API 兼容而非二进制 ABI，且 Doxygen XML 已在文档导出中产出，复用它无需二次编译整个 C++ 依赖树，1~2 分钟即可与构建并行跑完。
3. **版本真源设计与同源校验**
   - **选择**：在根 `CMakeLists.txt` 声明 `project(bbtools-infra VERSION 0.1.0 LANGUAGES CXX)`，同时维护手写纯头文件 `bbt/infra/Version.hpp`（定义三段版本宏 `BBT_INFRA_VERSION_MAJOR/MINOR/PATCH`、`BBT_INFRA_VERSION_STRING`、`BBT_INFRA_VERSION_NUMBER`、`BBT_INFRA_VERSION_AT_LEAST` 与 `BBT_INFRA_DEPRECATED(since, replacement)`），`CHANGELOG.md` 以三段版本 `[X.Y.Z]` 组织章节；预发布（`-rc.N`）与正式发布身份由不可移动 Git tag 承载。由 `scripts/ci/check_version_sync.py` 校验三处三段版本严格一致（并限制 `MINOR`/`PATCH < 100`），从而保证 RC 与 Stable 可在严格同一 commit SHA 上闭环晋级。
   - **理由**：保持纯头文件直接可用（不强迫消费方先跑 `configure_file` 才找得到 `Version.hpp`），同时通过 CI 脚本文本校验杜绝版本号漂移。
4. **Doxygen 内部细节隔离与分阶段零告警收口**
   - **选择**：在 `scripts/docs/Doxyfile` 中使用 `EXCLUDE_SYMBOLS = *detail* *::detail *::*_detail`（并在 `export_ai_docs.py` 中增加 `detail` 命名空间防漏断言），同时显式处理 `__T*.hpp` 实现头（避免模板内联细节重复产出公开条目）。随后按模块分 4 个小步清零现有 381 条告警，清零后立即在 `ci.yml`、`docs.yml` 与 `release.yml` 全部启用 `DOCS_WERROR=1`。
5. **发版凭据兼容性（不阻塞首版）**
   - **选择**：`scripts/ci/release_gate.py` 对齐 `bbtools-coroutine`，优先支持 `RELEASE_TAG_SSH_KEY`（适配未来开启 `v*` tag ruleset 后的唯一 deploy key bypass）；若该 secret 未配置，则显式回落使用 `publish` 作业受 Environment 保护的 `GITHUB_TOKEN` 创建 tag 与 Release，避免首版 `v0.1.0-rc.1` 因尚未配置仓库 deploy key 而卡壳（并在交付说明中提示远端配置 `release-rc`/`release-stable` Environment 与可选 `v*` tag ruleset）。
6. **日常 CI 提速裁剪**
   - **选择**：在 `ci.yml` 的 `build-and-gates` 中，将 `deps-bundle` 打包与 `upload-artifact` 改为仅在需要运行 `live` 作业时执行（即 `workflow_dispatch` 且 `test-depth` 为 `full` 或 `live`），PR 与 `main` push 的 `smoke` 路径直接跳过。
   - **同时修正 `changed_files.py`**：将 `scripts/docs/**` 与 `docs/api-surface.json` 归为 `code` 或在 `api-contract` 作业中恒跑（类似 `docs-check` 恒跑），防止改 Doxygen 配置或基线文件时漏跑契约检查。

### 3.3 改动边界（改什么 / 不动什么）

- **拟新增文件**：
  - `docs/stability.md`：模块分级、公开面边界、兼容承诺、弃用窗口与 RC/Stable 发布规则唯一真源。
  - `CHANGELOG.md`：Keep a Changelog 格式变更日志（含 `0.1.0-rc.1` 初始条目）。
  - `bbt/infra/Version.hpp`：公开版本宏与 `BBT_INFRA_DEPRECATED(since, replacement)` 宏。
  - `docs/api-surface.json`：Stable 模块公开 API 基线快照。
  - `scripts/ci/api_surface.py`、`scripts/ci/check_version_sync.py`、`scripts/ci/release_gate.py` 及对应单测（`scripts/ci/tests/test_api_surface.py`、`test_release_gate.py`）。
  - `.github/workflows/docs.yml`：API 文档自动构建与 GitHub Pages 发布。
  - `.github/workflows/release.yml`：受控 RC / Stable 全套门禁与发版工作流。
- **拟修改文件**：
  - `CMakeLists.txt`：声明 `VERSION`，将 `Version.hpp` 加入 `BBT_INFRA_PUBLIC_HEADERS`。
  - `scripts/docs/Doxyfile`、`scripts/docs/modules.json`、`scripts/docs/export_ai_docs.py`：排除 `*detail*` 内部符号、新增模块 `stability` 分级字段与 Experimental 页面横幅提示、修正模块描述。
  - `bbt/infra/**/*.hpp`（仅公开头注释）：分模块补齐 Doxygen 注释至 `DOCS_WERROR=1` 零告警，不改任何类布局、函数签名或实现逻辑。
  - `.github/workflows/ci.yml`、`scripts/ci/changed_files.py`、`scripts/ci/release_gate.sh`、`scripts/ci/tests/run_tests.py`：接入并行 `api-contract` 作业并汇聚进 `result`；PR 跳过多余 `deps-bundle`；在 `release_gate.sh` full 模式补充 `BBT_INFRA_CONSUL=ON` 与 `BBT_INFRA_MCP_HTTP=ON` 编译及核心测试；同步单测。
  - `README.md`、`AGENTS.md`、`docs/guides/ci.md`、`docs/guides/development.md`：同步模块状态、Experimental 提示、稳定策略入口与发版 CI 说明（保持 `README.md <= 200` 行）。
- **明确保持原样不动**：
  - 所有 C++ `.cc` 业务实现与公开 API 行为/签名（除新增 `Version.hpp` 宏外零代码行为改动）。
  - 既有依赖锁版本（Boost 1.90、`cmake/coroutine.sha`、protobuf 3.21.12、hiredis 1.4.0、mongoc/mongocxx）及 `prepare_boost.sh` / `prepare_deps.sh` / `prepare_resource_deps.sh` 核心构建逻辑。
  - `BBT_INFRA_MCP_SCHEMA`（依赖额外 `jsoncons`/`icu` 私有前缀，保持显式可选开关，不强塞进默认全套门禁）。
  - 既有压测/性能基础设施（本计划只留 `release.yml` 接入槽位，不新建压测程序）。
  - `third-party/bbtools-pub` submodule 内容。

### 3.4 风险、缓解与待定事项

- **[风险] 现有 381 条 Doxygen 告警体量较大，一次性补注释可能引入格式漂移或误改代码** -> 缓解：按模块拆分独立提交/批次（根头+`net`/`rpc`/`config` -> `http` -> `mongo` -> `redis`），每批只动注释并跑 `check_format.sh --staged` + 对应模块 `header_selfcheck` 编译验证。
- **[风险] Doxygen XML 规范化签名对空白/typedef/模板默认参数敏感，导致 `api_surface.py` 误报** -> 缓解：规范化提取函数折叠多余空白、只比对稳定符号的限定名/参数类型/返回类型/const 与 virtual 修饰，并在单测中覆盖「改注释不触发 diff、改参数类型触发 BREAKING、新增函数触发非破坏提醒、改 Experimental 不阻断」正反例。
- **[风险] `release_gate.sh` full 模式开启 `CONSUL` 和 `MCP_HTTP` 后可能触发未曾暴露的编译/测试问题或拉长 full 耗时** -> 缓解：在本地先实跑一次 `CONSUL=ON` + `MCP_HTTP=ON` 构建与对应单测确认健康；仅在 `full` 模式开启，不影响日常 PR `smoke` 耗时。
- **[风险] GitHub 仓库侧尚未启用 Pages Source="GitHub Actions" 或尚未创建 `release-rc` / `release-stable` Environment，导致首次发布或文档部署失败** -> 缓解：在 `docs/guides/ci.md` 与交付清单中明确列出需在 GitHub Settings 手动确认的 2 项前置开关，并提供 `release.yml` 的 `dry_run` 选项在正式发布前先行验证 `gate` 链路。

---

## 四、分步实施任务

### 1. 规则、版本真源与公开面分级

- [x] 1.1 新增 `docs/stability.md`（写定 Stable/Experimental 分级、公开面与排除面、源码级兼容承诺、2 个 minor 弃用窗口、RC->Stable 晋级规则）与 `CHANGELOG.md`（初始化 `0.1.0` 节），在 `README.md` 与 `AGENTS.md` 挂接入口并同步 `README.md` 过时模块状态；运行 `python3 -I third-party/bbtools-pub/tools/check-docs/check-bbtools-docs.py --root .` 验证零违规且 `README.md <= 200` 行
- [x] 1.2 在 `CMakeLists.txt` 声明 `VERSION 0.1.0`，新增 `bbt/infra/Version.hpp`（三段版本宏、`BBT_INFRA_VERSION_AT_LEAST` 与 `BBT_INFRA_DEPRECATED(since, replacement)`）并加入 `BBT_INFRA_PUBLIC_HEADERS`，新增 `tests/Test_version.cc` 验证版本宏值与弃用宏编译行为，通过 `bbt_infra_header_selfcheck` 与该单测
- [x] 1.3 新增 `scripts/ci/check_version_sync.py` 及其单测，校验 `CMakeLists.txt`、`bbt/infra/Version.hpp` 与 `CHANGELOG.md` 三段版本同源（支持 `--expect-tag` 供发版复用），本地正反例单测全过

### 2. Doxygen 隔离收口与公开头零告警

- [x] 2.1 更新 `scripts/docs/Doxyfile` 排除 `*detail*` 命名空间符号与原文源码页、规范化 `bbt_co_async`，更新 `scripts/docs/modules.json` 补齐模块 `stability` 分级并修正过时描述，增强 `scripts/docs/export_ai_docs.py` 收录 `user-defined` 公开成员、为 Experimental 模块页输出不稳定提示并断言零 `detail` 符号/签名泄漏
- [x] 2.2 补齐根公共头（`Result.hpp`、`ValueCodec.hpp`）、`net`（25 条）、`rpc`（23 条）、`config`（12 条）与 `mcp`（4 条）公开头 Doxygen 注释（顺手修复 `IConnection.hpp` 截断注释，为 `mcp`/`consul` 注入 HTML/AI Experimental 警示），运行 `check_format.sh`、对应模块 `header_selfcheck` 与 `build_docs.sh` 确认上述模块告警清零
- [x] 2.3 补齐 `http`（67 条）与 `mongo`（113 条）公开头 Doxygen 注释（`@cond INTERNAL` 隔离 `Dependency::Resolve` 内部接缝），运行 `check_format.sh`、对应模块 `header_selfcheck` 与 `build_docs.sh` 确认这两个模块告警清零
- [x] 2.4 补齐 `redis`（135 条）公开头 Doxygen 注释，运行 `DOCS_WERROR=1 scripts/docs/build_docs.sh` 验证全仓公开头零告警通过且 AI/HTML 文档自检通过

### 3. 公开 API 基线提取与破坏性变更守门

- [x] 3.1 新增 `scripts/ci/api_surface.py`，实现基于 Doxygen XML 的 `--generate`（生成确定性排序的 `docs/api-surface.json`，锁定 Stable 符号含 `user-defined` 分组与公开虚析构并记录 Experimental 摘要）与 `--check`（支持 `--allow-compatible-additions` 双基线校验：Stable 删改判 BREAKING 非零退出、新增兼容符号提醒刷新、Experimental 变更仅报告不阻断）
- [x] 3.2 新增 `scripts/ci/tests/test_api_surface.py` 覆盖注释改动不误报、`user-defined` 分组、公开虚析构、成员弃用隔离、Stable 删改阻断、Stable 兼容新增、Experimental 改签名输出信息不阻断与 `detail` 签名泄漏阻断等场景，生成初始基线 `docs/api-surface.json` 并运行 `--check` 与单测全绿

### 4. 日常 CI 均衡改造与文档自动发布

- [x] 4.1 修改 `.github/workflows/ci.yml`：新增与 `build-and-gates` 并行的 `api-contract` 作业（锁定 Doxygen 1.15.0 + `DOCS_WERROR=1` + `check_version_sync.py` + HTML 产物核验 + 候选与可信 base 双基线 `api_surface.py --check`）并纳入 `result` 汇聚；在 `build-and-gates` 中将 `deps-bundle` 打包上传限定为仅需执行 `live` 时触发；更新 `scripts/ci/changed_files.py` 覆盖 `scripts/docs/**`
- [x] 4.2 新增 `.github/workflows/docs.yml`（复用 `bbtools-coroutine` 范式，固定 Doxygen 1.15.0 sha256 与 Doxygen Awesome v2.4.2 commit，启用 `DOCS_WERROR=1`，隔离手动并发组并校验 `main` HEAD 防过期回写，PR 仅构建报告，`main` 的 `CI` 成功后自动部署 GitHub Pages 并上传 `ai-docs` artifact）
- [x] 4.3 同步更新 `scripts/ci/tests/run_tests.py`、`scripts/ci/test_changed_files.py` 与 `docs/guides/ci.md`，本地运行全部 CI Python 单测验证全绿

### 5. 发版门禁、全套覆盖补齐与发版工作流

- [x] 5.1 更新 `scripts/ci/release_gate.sh` 在 `RELEASE_GATE_MODE=full` 阶段补充 `BBT_INFRA_CONSUL=ON` 与 `BBT_INFRA_MCP_HTTP=ON` 编译与对应核心测试注册/实跑校验（不影响 `smoke` 模式），本地实跑该增量构建与 11 项单测确认通过
- [x] 5.2 新增 `scripts/ci/release_gate.py` 与 `scripts/ci/tests/test_release_gate.py`，实现 `validate`（支持 `vX.Y.Z` / `vX.Y.Z-rc.N`、三段版本同源、`main` HEAD 校验、`main` CI `result=success` 校验、Stable 同 SHA 晋级自已有 RC）与 `publish`（4 项资产与 `SHA256SUMS.txt` 完整准入 -> 建 tag -> 草稿 Release -> 上传至 `uploads.github.com` -> 回读资产状态与大小 -> 正式公开并最终回读），离线单测全绿
- [x] 5.3 新增 `.github/workflows/release.yml`（`workflow_dispatch` 含 `release_kind`、`version`、`source_sha`、`rc_tag`、`dry_run` 与预留压测开关占位；`gate` 跑全套 Release full + Debug + Network + Redis net + Live Redis/Mongo + `DOCS_WERROR=1` 文档与校验和打包并通过 outputs 传产物名；`publish` 跑在独立 `ubuntu-24.04` + `release-rc`/`release-stable` Environment 审批），更新 `docs/guides/development.md` 与 `docs/guides/ci.md` 写明发版操作与远端前置配置

### 6. 全链路验收与 `v0.1.0-rc.1` 首版发布准备

- [ ] 6.1 发起功能分支 PR，核验日常 CI 唯一 required check `result` 绿（含并行 `api-contract`、跳过 PR `deps-bundle`），合入 `main` 后确认 `docs.yml` 成功部署文档站（前置：确认 GitHub Settings -> Pages Source 已切为 GitHub Actions）
- [ ] 6.2 在 GitHub Settings 确认创建 `release-rc` 与 `release-stable` Environment（配置人工审核），先以 `dry_run=true` 在 `main` HEAD 实跑一次 `release.yml` 验证全套门禁端到端绿灯
- [ ] 6.3 获用户最终确认后，以 `release_kind=rc`、`version=v0.1.0-rc.1`、`source_sha=<main HEAD>` 触发 `release.yml` 并审批发布，回读校验远端 tag、prerelease 页面及附件（HTML/AI 文档包、`api-surface.json`、`SHA256SUMS.txt`）完整可用
