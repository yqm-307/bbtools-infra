# bbtools-infra 本仓开发细则

跨仓公共设计、编码、Review 与用例规则以 `third-party/bbtools-pub/README.md` 及其职责入口为真源；本文件保留 infra 的适配边界、API、示例、测试、CI 和发布细则。仓库现有实现风格与本规范冲突时，不做无关格式化或重命名；新增代码采用以下约定，明确的架构边界与安全约束优先。`.clang-format` 是 C++ 格式细则的唯一真源，本文件不展开其参数。本文已有的通用条款作为本仓兼容入口保留；与 pub 重叠时以 pub 的当前正文为基线，本仓特有约束以本文为准。

## 共用规范入口

- 上游公共规范：`third-party/bbtools-pub/README.md`（根路由）——设计、编码、Review、用例设计的通用方法由 pub 指向 `third-party/bbt-agent-toolkit/agents/`，家族 C++ 约定在 pub `docs/cpp/`
- 本仓实现与验证：本文及 `docs/guides/`、`docs/architecture/`

## 1. 命名

- 类型（`class`、`struct`、`enum`）使用 `PascalCase`；方法和函数使用 `PascalCase`。
- 成员名使用 `m_` 前缀加 `camelCase`；private/protected 方法使用 `_` 前缀加 `PascalCase`。
- 类型别名使用 `Ptr`、`SPtr`、`UPtr` 等后缀；枚举值遵循所在模块既有风格（现有代码同时有 `PascalCase` 与 `DEFAULT` 一类写法，不借规范迁移改名）。
- 命名空间按模块层级组织为 `bbt::{大模块}::{小模块}`，最多三层；禁止新增四层及以上嵌套，过深时重新划分模块。

## 2. 文件与目录组织

新增或整理后的通用布局：

```text
bbt/<module>/          源码与头文件按模块组织
 tests/<module>/       单元、集成与 live 测试；文件名 Test_<行为>.cc
examples/<name>/       每个示例独立目录，附 README
benchmarks/            仅在仓库需要基准或性能测试时建立
 docs/                 architecture/、decisions/、guides/、dependencies/
scripts/ scripts/ci/   构建、CI 与维护脚本
cmake/                 CMake 模块
.github/               workflows、PR 模板
```

- 根目录保留各仓入口文件（如 `AGENTS.md`、`README.md`、`CMakeLists.txt`、`.clang-format`、`.editorconfig`、`.gitignore`）。新目录按上表归类，不另建工具工作流或任务状态目录。
- infra 代码统一位于 `bbt/infra/`，顶层提供公共底座入口 `bbt/infra/infra.hpp`（聚合 `bbt/infra/common/`），各模块提供 `<bbt/infra/<module>/<module>.hpp>` 统一入口；公共头与实现按模块并置，纯虚接口放 `interface/`，私有头放模块 `detail/`；`bbt/infra/<module>/` 下的文件不会因为路径位于模块根目录就自动成为公共 API，只有稳定的用户消费入口、值类型和明确导出的抽象才放在公共面，协议编解码、传输适配、会话支撑、测试接缝等内部实现放入 `detail/`。公开 target、头自检和最小消费示例必须共同证明公共边界；已退役网络实现不保留兼容副本。coroutine 使用 `bbt/coroutine/`；framework 的 `framework/` 布局保持不变。
- 每个公开类原则上由独立 `.hpp` 声明；有非内联实现时配对 `.cc`。非模板有状态类的成员实现放配对 `.cc`；模板、`constexpr` 与必须头内可见的 `inline` 实现放同目录 `__TXxx.hpp`，由主头末尾 include，主头只留声明、访问分区与数据成员。接口抽象放 `interface/` 子目录，纯虚基类使用 `I` 前缀；头文件用 `#pragma once`。目录层级与命名空间保持一致。
- 公共类型按调用者可表达的职责命名：请求和回复分别使用 `Request`、`Response` 等角色名；`Envelope` 仅用于确实表示 wire framing 或封装层，不用作含义不明的通用业务对象。Mailbox、调度、业务上下文和服务执行编排属于 framework，不下沉到 infra 的传输或协议适配层。
- include 顺序遵循仓库现有约定：对应/本文件所需头文件、标准库、项目公共头（如 `bbt/xxx`）、子模块头；避免无关 include。

- 需要拆分实现时统一使用同目录三件套：`Xxx.hpp` 放类型定义和函数声明，`__TXxx.hpp` 放模板实现并由 `Xxx.hpp` 末尾包含，`Xxx.cc` 放非模板实现并注册到对应 CMake target；参考 coroutine 的 `Chan.hpp` / `__TChan.hpp`。混合实现按模板与非模板分别归位，不把普通实现头直接改成 `__T`；`constexpr`、inline 变量及模板实例化必须可见的定义保留在头中。

### 文件内部布局与拆分判断

- 文件内部按职责组织为“依赖与声明 → 类型及常量 → 对外操作 → 私有辅助与实现”，具体顺序随文件性质调整；同一职责的声明、实现和注释靠近放置，功能组之间留出清晰边界。`.cc` 不按函数名或历史提交机械排序，先保证阅读者能沿着入口找到状态变化和资源收口。
- `struct` 用于字段是调用者需要直接构造、读取或匹配的值、配置、帧和记录，且约束主要由字段本身表达；可以包含保持值语义的轻量方法。`class` 用于拥有资源、协调并发、维护生命周期或隐藏状态不变量的对象，调用者通过操作而不是字段组合改变状态。字段数量、公开字段数量或扫描器候选不能单独决定二者的选择。
- `detail/` 是模块内部实现边界，不是未分类代码的收集处。只被单一模块使用的协议、传输、会话状态、关闭支撑和测试接缝归该模块的 `detail/`；服务多个 infra 模块、且语义与模块无关的底层机制放 `bbt/infra/common/detail/`。配置 watch、consul client、HTTP 连接/连接池和 RPC session/state 等内部对象按所属模块归档，不能因名字通用就提升为公共 API。
- 常量按语义分块并靠近所属类型或操作：调用者需要编译期使用的协议值、公开默认值留在公共头；模块策略、超时/容量和实现细节留在实现文件或 `detail/`。相关常量放在同一组，避免把不同生命周期、协议层或所有权的值堆进一个全局常量区。
- 不为预想中的复用预建 `utils`、`common` 或类似工具层；出现真实的重复实现时，先确认语义、所有权和错误边界，再放到已有的明确归属处。不预建通用事件系统或事件总线来连接模块，事件只在拥有该时序的 adapter 或模块内表达，跨模块通信使用已经存在且有契约的接口。不预建未经真实消费、运行时边界和时序测试验证的 `session pump`；会话循环必须由具体传输/协议责任和可复现的关闭、取消行为驱动。
- 以上是文件和对象设计的评审判断，不把文件行数、字段计数、复杂度提示或静态扫描候选直接当成重构门槛。拆分、聚合或改用另一种类型时，应能指出实际调用者、职责边界和验证路径。

## 3. 语言、架构与依赖

- 新增与迁移代码以 C++17 为基线，不得静默提升标准。遵循目标仓库的 CMake 配置；coroutine 现有 `-fno-rtti` 约束继续由其构建配置管理，不扩展为三仓新约束。
- 依赖方向固定为 `bbt-framework → bbtools-infra → bbtools-coroutine`；禁止反向依赖、环依赖和引用兄弟模块内部实现。核心接口不依赖具体扩展或业务；RPC/传输与注册中心客户端 adapter 由 infra 负责，framework/扩展负责通用集成与服务注册发现，应用负责业务接口和生成 Stub；不预建万能协议或生成器平台。调用方只链接所需模块，并固定已验收的跨仓版本。
- 评估复用顺序为标准库、Boost 1.90、仓内能力、确有必要的新依赖。标准库或 Boost 已有成熟能力时不重复造轮子；保留自研实现须记录可复核的语义、性能、平台或生命周期差异。新依赖须先确认，并评估活跃度、架构/平台、许可、安全、体积与退出路径；不得为少一个依赖重造复杂协议或安全组件。`bbtools-core` 已冻结，不新增 `bbt_core` 依赖。
- namespace 最多三层，形式为 `bbt::{大模块}::{小模块}`。公共头不暴露更高层模块的类型，也不让第三方类型、异常或线程模型渗入公共 API；无法隔离时说明兼容影响并独立审查。
- 模板用于类型安全和复用，避免技巧性、难理解或难诊断的元编程。adapter 优先采用 RAII、值语义/智能指针与 `std::chrono`，并明确类型安全错误和取消/生命周期。纯算法、类型工具、无状态小组件优先 header-only；有稳定 ABI、重状态、I/O、平台隔离或明显编译成本时，可保留编译单元并说明理由。
- adapter 负责 I/O、错误映射、取消/关闭及其资源生命周期；底层等待结束、逻辑关闭与物理回收不可混为一谈。依赖反转/回调不改变源码依赖方向，不建设万能协议平台。

## 4. API、错误与所有权

- 错误优先使用类型安全的状态/错误表达；保留现有模块内的返回码语义，适用时优先采用 `0` 成功、`-1` 错误、`1` 超时，不跨模块强行改写已公开契约。
- 不抛异常的接口声明 `noexcept`。状态用枚举显式表达，不依赖裸 `int` 常量；`volatile` 仅用于简单跨线程状态读取，不作为通用同步方案。平台属性复用已有 `BBTATTR_*` 宏，不重复造条件宏。
- 工厂 `Create()` 可返回项目约定的指针类型；按需用 `PrivateTag` 或 `protected` 构造限制直接构造。`SPtr` 对应 `std::shared_ptr`，`UPtr` 对应 `std::unique_ptr`；裸指针仅用于明确的非拥有关系或受控场景。
- 明确每个对象、回调与异步事件的所有权和寿命；事件/回调跨越异步边界时，确需共享寿命则使用 `shared_ptr`。不为微观性能机械替换智能指针，所有权理由优先于指针形式。

## 5. 注释

- **语言分工**：注释用中文（英文术语、标识符、API 名保留原样）；断言消息、异常 `what()`、日志/控制台错误与错误码 `message` 用英文。原因是这些字符串会进终端与日志管道，中文在各平台编码下容易变成乱码，而注释只被人读。不翻译业务 payload 里的原文。
- **注释形态**：遵循 `third-party/bbtools-pub/docs/cpp/comments.md`（唯一正文）；变量、常量、类内成员变量与函数/类型注释分开处理，不在本仓复制排版规则。
- **描述当前状态**：注释只说明现在为什么这样写。不留历史堆砌、旧方案叙事、审查编号、阶段/修复代号或契约行号；需要长期保留的决策写进 `docs/`（架构契约、ADR、指南），过程关联留在 commit/PR/Issue。
- 解释 WHY，不复述代码已经表达的 WHAT。涉及线程/协程交错、挂起/唤醒、取消、事件顺序、所有权或资源关闭时，写明必须成立的时序/生命周期约束。
- **复杂机制配图**：状态机、多阶段关闭、责任转移这类靠文字很难读准的机制，允许并鼓励用几行 ASCII 图或一段 PlantUML 说明事件流；图只服务于这段代码，不新建文档站点、不接 CI 渲染。
- **人味儿**：写成一个了解这段代码的人在解释取舍——先说清约束和目标，再落到实现；避免「本模块致力于」「赋能」「全方位」这类空话，也避免把同一句话换个说法重复三遍。
- `TODO` 写明已知的改进方向与升级条件。
- 注释收敛到责任拥有者：公共契约写在稳定声明处，成员只保留声明未表达的值域、顺序、借用寿命或失效条件，实现处只补当前代码难以直接读出的原因、时序和资源收口。相同不变量在多个文件出现时，保留一处完整说明，其余位置用短句指向所属抽象，避免多份正文逐渐分叉。
- 行为调整时同步删除失效注释并合并重复说明；不为满足工具提示机械补空泛注释，也不把历史、Issue/PR、审查阶段或临时重构理由写进源码。需要长期保留的取舍仍进入 `docs/architecture/`、`docs/decisions/` 或对应指南，源码只保留理解当前实现所需的约束。

正反例：

```cpp
/**
 * 差：术语堆叠、没有信息、AI 味重
 * 本模块基于统一责任编排范式，实现全链路、多维度、可观测的关闭语义闭环。
 */

/**
 * 差：堆历史，读者无法判断当前行为
 * P2-5 修复了早期版本在 reader 上阻塞的问题，旧实现曾经直接 Fail()。
 */

/**
 * 好：先说约束，再说做法
 * reader 只有一个，不能在这里等写终态——写背压会把后续 Response/System
 * 帧一起堵住。所以这里只入队错误帧，写责任仍由 WriterLoop/Kill 结算。
 */

/**
 * 好：多阶段关闭画出来（复杂机制允许少量字符画）
 *
 *   Close(deadline)
 *     ├─ Seal：拒新 Call/Send，在途 link RequestClose
 *     └─ WaitStopped：listener/worker/conn 全部真实回收才算收口
 */
```

- 断言/异常消息示例：`static_assert(..., "ManagerBase: automatic key requires TKey == CoObjectId")`、`throw std::invalid_argument("ManagerBase: creator returned an empty owner")`。

## 6. 测试

- 统一使用 Boost.Test；每个测试源文件构建为独立可执行目标，使用 `BOOST_AUTO_TEST_SUITE` / `BOOST_AUTO_TEST_CASE`。进程隔离场景可按 case 注册到 CTest（例如传入 `--run_test=Suite/Case`），但不因此另建第二套测试框架。
- 测试文件命名为 `tests/<module>/Test_<行为>.cc`；CTest 名称统一为 `<module>.<行为>`。
- 每个测试按实际性质打一个或多个 label，label 名称只能使用：

  | label | 用途 |
  |---|---|
  | `smoke` | 构建后快速确认基本可用性的冒烟用例（PR 默认路径；每模块/每覆盖轴至少 1 项秒级代表用例，重项归 full） |
  | `unit` | 模块内单元行为与边界 |
  | `integration` | 多模块或真实组件协作，但不依赖线上外部服务 |
  | `live` | 需要外部服务/环境的真实集成用例 |
  | `perf` | 基准、性能回归或疲劳性能用例 |

  `unit`/`integration` 表达测试性质，`smoke`/`focused`/`full` profile 表达执行
  策略，两层不混用：smoke 项必须同时带性质 label（本仓 smoke ⊆ unit）。
  执行策略与 profile 触发矩阵见 `docs/guides/testing.md`。
- 新测试须在对应 `CMakeLists.txt` 添加 target 并用 `add_test()` 注册到 CTest；
  核对构建开关、注册集合、smoke 必选清单（`scripts/ci/required_smoke.txt`，
  契约测试比对一致性）及 CI 执行路径。测试覆盖正常路径、竞争/并发、超时、
  重入、状态清理与错误边界等相关情形。
- 并发/生命周期用例先证明已进入目标阶段再制造故障或关闭，检查结果和资源收口；用同步原语（如 coroutine 的 `CountDownLatch`）建立时序，固定 `sleep`、用例名或通过数量不能替代阶段证据。fixture 只补时序控制，不能替代真实后端集成。RPC 会话的时序故障只经 `rpc::SessionHooks` 的固定动作制造：`Arm`/`Clear`/`Snapshot` 选择 `Pause` 或 `ThrowOnce`，严格路径不执行用户回调；不把 `HookSlot`、`std::function` 或 `before_*` 槽位当作公开契约。
- **关闭测试分层**：逻辑配额与业务排空在模块单测内断言；物理零泄漏、零连接和 fd 回收只在拥有资源的顶层宿主收口后断言，例如 `Engine::Run()` 返回且 `Phase() == Stopped`、`MongoClient::Shutdown()` 成功返回。不得为测试向底层公开头透传物理回收凭据、预留句柄或中间态状态机；确需白盒观察时序或状态，仅使用 `detail/*TestAccess`。无排空语义的类型不得暴露 `Shutdown` 或关闭等待选项，由 [`Test_close_public_surface.cc`](../tests/common/Test_close_public_surface.cc) 的 `static_assert` 守住公开面。
- 新增行为要有可运行验证；CI 全绿只证明实际执行范围，不能替代新路径验收。权限、环境或依赖不足时明确标为 `BLOCKED`，不以 stub、跳过断言或放宽检查伪装完成。三仓统一本地边界见 `AGENTS.md`：冒烟、本次功能与直接耦合测试，本地不跑全量。
- 测试优先使用自有进程与动态端口；共享服务须说明复用/互斥及清理边界，不终止他人进程、不覆盖共享前缀。无法隔离时先报告阻塞。

## 7. 示例

- 每个示例放在 `examples/<name>/`，附 `README.md`，说明演示内容、运行方式和期望输出。
- 示例只展示用法；断言和验收逻辑写进 `tests/`，不在示例中用断言充当测试。
- CI 编译全部示例；依赖外部服务的示例只编译、不在普通 CI 中运行。

## 8. 文档分类与维护

| 位置 | 内容与维护规则 |
|---|---|
| `README.md` | 项目是什么、当前状态、最短构建/使用路径、文档地图；不超过 200 行，不放 API 全表或流程正文。 |
| `docs/architecture/` | 稳定架构设计与契约；记录目标契约，变更随 PR 审查。coroutine 运行时契约迁入此处。 |
| `docs/decisions/NNNN-<slug>.md` | ADR；编号唯一且递增。合入后不改正文，只追加「已被 NNNN 取代」。稳定引用使用相对路径。 |
| `docs/guides/` | development、ci、performance、api-reference 等操作指南；一个主题一篇，随代码在同一 PR 更新。CI 指南唯一落点为 `docs/guides/ci.md`。 |
| `docs/dependencies/` | 第三方依赖来源与证明材料（infra）。 |
| 仓库外 / PR / Issue / CI artifact | 运行证据、审查报告、阶段计划和会话记录；不作为长期文档提交。perf 基线仍放 `perf-baseline` 分支。 |

- 一事一处：一个事实只在一篇文档写全，其他文档链接到它。README 只做入口，不复制 API 或流程正文。
- 标题和文件名写主题，不写 Issue/PR 号、阶段代号、临时版本代号或日期；ADR 编号是唯一的编号例外。
- 文档与对应代码在同一 PR 更新；被取代的文档直接删除，历史交给 Git。修改/删除历史链接前确认其替代关系；文档改动运行 `git diff --check` 并核对引用路径和命令。
- 长期资产按未来维护/决策需要判断并随相关变更维护；运行证据、原始日志、采样、构建/覆盖率产物、缓存、会话、凭据和私有路径不入仓。不要仅因产物由 AI 生成就另建目录；先更新已有权威文档，检查 `.gitignore`，被忽略文件不能算交付。
- docs-check 至少检查相对链接有效、文件名无过程编号、README 不超过 200 行。

## 9. 格式、构建与警告

- C++ 格式参数由 `.clang-format` 定义；`.editorconfig` 统一 UTF-8、LF、4 空格缩进和文件末尾换行，Makefile/YAML 例外按需设置。
- 全仓按 `.clang-format` 格式化（与 `third-party/bbtools-pub/.clang-format` 保持一致，pub 更新时同步拷贝）。本地通过 `bash scripts/ci/check_format.sh` 委托 pub 的 `tools/format/format-cpp.py` 只读检查已跟踪的 C/C++ 文件，`--staged` 只读暂存区内容。版本固定 clang-format 23.1.3。当前 CI 仍只对 PR 改动行运行 `clang-format-diff`；全仓格式化变更单独提交，不夹带在功能变更中。
- 从仓根运行 `python3 -I third-party/bbtools-pub/tools/lint/lint.py --root bbt --config .config/lint.toml`，只读扫描协程语法糖、模板嵌套、异步契约与类结构候选；将 `--root bbt` 换成 `--root examples` 或 `--root tests` 可单独检查示例或测试，退出 `2` 表示扫描不完整或工具错误，不表示检查通过。变更行级确定性护栏（`coroutine-sugar`、`nested-type-alias`、`await-in-non-async`、`blocking-in-coroutine`）已按 `.config/lint.toml` 接入 `commit`/`push` hook（仅检查本次新增/修改行），其余结构候选规则保留在 `[scan]` 与 `third-party/bbtools-pub/tools/lint/review_prep.py` 中供人工和独立审查分诊。
- 使用 CMake；不得引入新编译器警告。新模块/测试需接入相应 `CMakeLists.txt`。本地构建并发和验证边界见 `AGENTS.md`，禁止无参数并行构建。

## 10. CI 骨架

- `changes` 在本仓 workflow 内完成路径分类；不引入共享 classify/result callee 链。
- 普通 PR/push 收敛为一次 Release 构建 + `run_test_profile.sh --profile smoke`
  全量 smoke 标签集（infra 经 `release_gate.sh RELEASE_GATE_MODE=smoke` 承载）
  + 必要 focused：`changed_files.py` 把变更路径经仓内 `FOCUS_MAP`
  （路径前缀 → 测试名正则）归并输出，非空时同一构建树追加一次
  `--profile focused --regex <focused>`，无命中不追加；
  全量 unit/integration/live/perf 移入手动/定时/发布深度入口
  （infra 为 `workflow_dispatch test-depth`），PR 默认不跑且跳过在 result
  `expected_skips` 显式声明（只放行显式 `skipped`，结果键缺失判失败）。
- `build-test` 在 `ubuntu-24.04` 上执行 Release 构建及 smoke profile 选集。
- 仓库专属 job：coroutine 的 perf；infra 的 live（Redis/Mongo，深度入口触发）；framework 的 consume 验证。
- `result` 汇总并作为唯一 required check。docs-only PR 只运行 `docs-check`。
- 普通 CI 固定使用 `ubuntu-24.04`，不使用浮动 `ubuntu-latest`；ARC 仅用于 perf 和 memcheck。
- Workflow 只编排，执行逻辑放 `scripts/ci/`；单个 workflow 文件不超过 300 行。
- 发布流程变更与系统级安装须事先确认；分支保护须按授权流程修改；任务确需修改 CI 配置时按 `docs/guides/development.md` 在功能分支内随独立审查与 PR 呈交，合入 `main` 前由用户把关。

## 11. 执行域、Co-only 入口与存量迁移

- 业务与示例的默认执行域是受管协程。禁止在协程内阻塞 OS 线程、等待 native 条件变量、`join` 或 `future.wait/get`；阻塞型第三方 driver/线程 join 只能留在 infra adapter 的 native 执行域，由显式 owner 收口。
- 顺序函数用 `bbt_co_async T` 声明可能挂起、原生 `return` 返回，调用处标记 `bbt_co_await`。普通基础设施接口直接返回结果，不把工作包装成操作对象。有真实延迟需求时，在决定执行时机的一侧保存拥有型输入或显式绑定；空 await 不负责调度、执行或检查协程上下文。具体审查判断见 [开发与验收指南](guides/development.md#公共-api-重构审查)。保留绑定时必须核对参数副本、owner 捕获和首个挂起点后的对象寿命。
- 示例与消费骨架只写 `int bbtco_main()`（需要 Start 前配置时配 `setup_runtime()`，需要 native 阶段时用 `bbtco_main_thread_hook()` 或提交后 host hook），由 runtime 的 `BBTCO_MAIN*` 宏生成 native main；若入口需要解析命令行，可在 native main 校验参数后调用对应公开 `RuntimeMain` 入口。runtime 负责 Start、hook 顺序、主任务完成与退出码。示例不得调用 `g_scheduler->Start()`、自建 runner 线程或等待 future/join；Engine 由应用入口 native host hook 在主线程直接 `Run` 一次，业务侧不建线程、不 join（见 `docs/architecture/native-lifecycle-seam-contract.md`）。
- HTTP、RPC、Redis、Consul、配置 Watcher、MCP transport 和 Mongo 以 `Close(reason)` 立即封口；具备排空职责的类型另提供有限 `Shutdown(deadline, reason)`。net 的 `Close` 不等待，Engine 的 `Shutdown()` 只停接纳；职责边界见[关闭控制面契约](architecture/close-options-contract.md)。Co 域等待不得静默退回 native CV/join。
- HTTP 服务端按每连接 reader/parser + 请求任务 + 单 writer/sequencer 实现：reader 唯一解析并分配序号，writer 唯一写 socket、唯一拉取 `ResponseBody`，且不得占用 handler 执行身份；`inflight` 只在写终态或明确放弃时减一次。
- `http::Server`、`http::Client` 和 `mcp::McpHttpTransport` 为 `CoRuntimeOnly`；宿主与协程仅交接网络角色、停止请求和结果，不交接协议对象。`http::Router`、`http::ResponseBody` 不受该类型限制；响应流仍由 writer 协程拉取。
- 存量迁移状态以各仓 README/模块指南为准。`examples/http_net`、`examples/mcp_http` 已迁移到 `bbtco_main`；其他旧入口或 native 等待不得作为上层先例。
