# config watch v1：版本化快照、本地配置源与 watch 公开契约

范围：`bbtools-infra#35` 首切片（`bbt/infra/config/` 公共头与实现、`bbt::infra_config`）。
状态：**已并入 main**——`029dc2a4fe113499cfa43feab69e25d2d55d7345`（`feat(config): 实现版本化快照与本地配置源 watch (#35)`），
随后 `02567ed8017fd2afef21ffc32d18d9f85c2d0b93`（`refactor(infra): migrate close stop lifecycle semantics`）
迁移到进程寿命运行时。**历史验收基线** `e0478cb541e55350da5259bcc18f0029852add11`，现行关闭语义见下文。
已交付：版本化不可变快照、内存源、真实本地文件源、watch 去重/失败恢复/关闭、
回调排空与轮询任务的所有权边界、最小消费示例与独立 consumer。
未交付：远程配置中心/provider 与真实重连、业务 schema 校验、客户端资源热切换（framework 归属）。

## 模块与公共面

- 公共头：`bbt/infra/config/{Value,Snapshot,Source,MemorySource,FileSource,Watch}.hpp`，
  命名空间固定 `bbt::infra::config`（三层）；实现 `bbt/infra/config/{Value 为模板/constexpr 头,MemorySource,FileSource,Watch}`。
- 模块 target `bbt::infra_config`（STATIC），`PUBLIC` 只依赖 `bbt::infra_common`（即 bbtools-coroutine），
  无第三方新依赖、无隐藏 I/O 线程；公共头不出现 framework 类型或第三方类型。
- 生命周期对象为 `config::Watcher`（`Watcher::SPtr`），创建时接收 `SourcePtr`（`ISource` 实现，如 `MemorySource`、`FileSource`）、`WatchCallback` 与 `WatchOptions`。`WatchEvent`、`WatchEventKind`、`Snapshot` 和 `Value` 是事件与数据类型，不是协程生命周期句柄。
- 依赖版本按 `cmake/coroutine.sha`；历史实测的 SHA 见下文，不作为当前 pin。

## 文件格式（`FileSource`）

行式解析，无第三方解析依赖：

- `#` 起始行为注释；空行忽略。
- `key = value` 每行一对，首个 `=` 分割，键值两端空白裁剪；键为空 → `ProtocolError`。
- 保留元数据键 `version` 为可选 uint64（缺省 0），不进入 `Value`；非 uint64 → `ProtocolError`。
- 重复键 → `ProtocolError`（不静默覆盖）。
- 读取失败（文件缺失 → `NotFound`；目录路径 → `InternalError`；读取中失败 → `InternalError`）
  一律返回错误结果，**不发布伪成功空快照**；空文件是合法空配置（`version = 0`、空 `Value`）。
- `version` 取自文件内容（显式字段），`revision` 为解析后 `Value` 的内容指纹；二者都不依赖墙钟/mtime。

## 解析器取舍：与 Boost.PropertyTree 行式 INI 的语义对照

Boost 1.90 的 `boost/property_tree/ini_parser.hpp`（`read_ini`）是成熟能力，按复用顺序先评估。
核验结论：**本格式不是 INI 的子集**，直接换用 `read_ini` 会静默改变语义，故保留模块自带的
行式解析器——它只有逐行切分的复杂度，无隐藏行为，差异由 `file_source_line_format_semantics`
用例逐条钉死。对照依据为 Boost 1.90 `ini_parser.hpp` 的实现：

| 维度 | PropertyTree `read_ini` | 本格式 |
|---|---|---|
| `[s]` section 行 | 建立层级（`s.k` 路径） | 无 section：裸 `[s]` 缺 `=` 判格式错误；`[s] = 1` 是普通扁平键 |
| `;` 行首 | 注释 | 非特殊字符（该行通常因缺 `=` 判格式错误） |
| `#` 行首 / 行内 | 行首注释 / 行内按普通字符 | 相同 |
| 无 `=` 行、空键、重复键 | 抛 `ini_parser_error` | 判 `ProtocolError`（语义一致） |
| 键值两端空白 | 按 locale 裁剪 | 裁剪空格/制表符/回车（ASCII 集内一致） |
| 值含 `=` | 按首个 `=` 切分、原样保留 | 相同 |
| `version` 键 | 普通键，进入树 | 保留元数据键：抽出为 uint64 快照版本，不进入 `Value`；多次出现后者覆盖前者 |
| 错误模型 | 抛异常 | 返回 `result` 错误，不跨接口抛异常 |
| 空文件 | 空树 | 合法空配置（语义一致） |

换用 `read_ini` 还要把层级树再压平成 `Value` 的有序映射、把异常错误模型适配回 `result`，
适配层本身比逐行解析更复杂；扁平键空间与保留 `version` 元数据是本格式的固有语义，
不是 INI 的方言选项。

## 版本与去重

- `MemorySource::Set` 版本单调 +1；显式版本必须严格大于当前版本，否则 `InvalidArgument`。
- `revision` = `Value::Fingerprint()`（FNV-1a 64 流式作用于按键排序后的定长前缀规范编码：u64 LE 条目数 + 逐项 u64 LE 键长/键字节/值长/值字节，十六进制小写）；
  `observed_at` 只是观测元数据，**不参与去重**。
- watch 去重键为 `(version, revision)`：二者均未变即重复版本，不通知；失败期间持续失败不重复通知；
  失败后首次成功发 `Recovered` 并重置基准；恢复后的新 `(version, revision)` 再发 `Updated`。

## 事件、错误与关闭语义

- 事件：`Initial`（首拍）/`Updated`（版本变化）/`Failed`（携带 `Error`）/`Recovered`。
- `Watcher` 是 `CoRuntimeOnly`：在受管协程内 `Create`、使用、关闭并释放最后一个句柄。域外调用 `Create` 不启动轮询，域外 `Close` / `Shutdown` 不封口，均返回 `InvalidContext`（`Shutdown` 使用有限期限）。
- `Close(reason)` 非阻塞、幂等：立即封口、固定首因并唤醒睡眠中的轮询协程，不等待回调或轮询退出。
- `bbt_co_await watcher->Shutdown(deadline, reason)` 只等待已获准回调交还责任。有限期限、执行域和回调自等待均在副作用前校验；到期返回 `TimedOut`，不撤回封口。排空中被 `Close` 打断则返回首因；在 `Close` 之后新发起的 `Shutdown` 仍可限时等待当前回调。
- 封口与准许回调共用一把锁，锁不跨回调持有。`IsClosed()` 只证明封口；`Shutdown` 也不等待在途 `Read()` 或轮询协程退出。析构只请求封口，不等待。
- 若封口先于回调准入，**本拍事件被丢弃**，包括 `Read()` 在封口后才返回的结果。已获准的单个回调可以和 `Close` 并发，即使它尚未开始执行。
- 轮询因异常、取消或等待失败退出时也会封口并发布原因，不覆盖已有首因。

`Watcher::Stats()` 在受管协程内可读，也可在原生线程安全借用对象时取样。`polls_total` / `poll_failures_total` 按轮询尝试计，`deliveries_total` 与四类事件按获准执行的回调计，均在实例内单调累计。`callback_inflight` 和 `closed` 是当前状态；统计不读取源，也不等待回调。

## 所有权与资源边界

coroutine 运行时按进程寿命存在，不靠停止运行时来收口 Watcher。`Close()` 唤醒轮询但不等待退出，
源与回调的寿命取决于 `Impl` 的持有者：

- `Watcher` 持有 `Impl`；进行中的 `Shutdown` 保活 `Impl`，只等待回调结算。
- 轮询任务只弱持有 `Impl`，在读源和投递这一拍临时取得强引用，等待下一拍前释放。释放外部句柄时若仍在执行本拍，源与回调至少保活至本拍结束；轮询休眠本身不延长它们的寿命。
- 正例：调用方在受管协程内创建 `Watcher`，用有限绝对期限 `bbt_co_await watcher->Shutdown(deadline)`，随后在受管协程内释放最后一个 `Watcher::SPtr`；如本拍仍在读取源，由轮询协程交还其临时引用。
- 反例：运行时已启动，但从原生线程调用 `Watcher::Create` 或 `watcher->Close()`；两者都返回 `InvalidContext`。也不要从 watcher 回调内调用自己的 `Shutdown`（自等待），或把最后一个句柄移交给原生宿主析构。

前置条件（违反即超出本契约，见 `Watch.hpp` 注释）：`ISource::Read()` 与消费者回调在协程域内联执行，
必须同步返回、不得挂起（不得调用协程等待原语）。`Close()` 不会中止用户代码；回调不得阻塞。

## 有界命令与实测结果

> **历史复验（2026-10-08）**：以下命令与结果不作现行关闭契约的验收证据，均在
> 验收基线 `e0478cb541e55350da5259bcc18f0029852add11`（worktree `test/infra35-acceptance-3cb0847e2024`）
> 上、对固定依赖 `bbtools-coroutine = 7bcda3b078f975ff2978424be7f6ba38e04fb7f6`（main HEAD；
> `git -C <coroutine> status --porcelain` 为空）实测；构建并发 `max(2, nproc/4)=3`、`ctest -j1`、
> `ccache` 加速，临时文件走 `TMPDIR`。旧 `Close(Immediate)`/`WaitClosed`/强制 `Stop` 语义下的历史命令与结果
> 已随本修订删除（其结论已被上文取代，不再作为现行证据）。

```bash
# 1) 配置构建（ccache；本地构建并发与排队按 AGENTS.md：固定 2，经 flock 队列）
cmake -S . -B <build> -G Ninja \
  -DBBT_COROUTINE_SOURCE_DIR=<bbtools-coroutine 源码树> \
  -DCMAKE_CXX_COMPILER_LAUNCHER=ccache -DCMAKE_BUILD_TYPE=Release
flock /tmp/bbt-build.lock cmake --build <build> --target bbt_infra_config Test_config_unit Test_config_watch \
  Example_config_consume bbt_infra_header_selfcheck Test_contract_basics --parallel 2
# 结果：0 error；公共头自给检查（config 6 头各生成独立 TU）链接通过

# 2) 定向测试（config 功能 + 冒烟；不跑全量）
ctest --test-dir <build> -j1 -R '^(config\.unit|config\.watch|contract\.basics)$' \
  --output-on-failure --no-tests=error
# 结果：3/3 Passed，0 skipped
# config.unit：7 用例 96 断言全过；config.watch：6 用例 58 断言全过
# （断言数经 Boost.Test --report_level=detailed 复核）

# 3) 示例
<build>/examples/Example_config_consume
# 结果：valid→ACCEPT、invalid→REJECT、malformed→读取失败（code=9 ProtocolError）、memory→ACCEPT，退出码 0

# 4) 独立 consumer（仓内可重现入口 examples/consumers/config）
cmake -S examples/consumers/config -B <build>/config-consumer -G Ninja \
  -DBBT_INFRA_SOURCE_DIR="$PWD" -DBBT_COROUTINE_SOURCE_DIR=<bbtools-coroutine 源码树> \
  -DCMAKE_CXX_COMPILER_LAUNCHER=ccache
flock /tmp/bbt-build.lock cmake --build <build>/config-consumer --target config_consumer --parallel 2
mkdir -p <run-dir>
TMPDIR=<run-dir> <build>/config-consumer/config_consumer
# 结果：16 项检查全 ok，输出 consumer: ALL OK，退出码 0
```

`config.watch` 的回归覆盖（按当前关闭契约；
部分交错由握手建立状态；既有去重、关闭后静默与资源边界用例仍使用 `SleepRawMs` 观察窗口，
这些窗口不能单独证明轮询协程已到达挂起点）：

- `watch_create_outside_coroutine_does_not_poll`、`watch_close_entries_reject_native_borrow_without_sealing`：域外入口返回 `InvalidContext`，不启动轮询或封口；放行协程所有者后可正常排空并释放。
- `watch_initial_dedup_update_memory`：首拍 `Initial`、同版本去重、更新版本投递，消费者只看到
  版本变化。
- `watch_no_callback_after_close`：`Close()` 封口后不再接纳新回调，
  `IsClosed()` 为真。
- `watch_close_during_inflight_read_drops_pending_event`：关闭在 `Read()` 内、投递之前发出
  （同拍交错）→ 消费者只收到 `Initial`，待投递更新被丢弃。
- `watch_failure_recovery_file`：源读取失败不发布伪成功；恢复后继续投递新版本。
- `watch_close_stops_loop_and_releases_source`：`Close()` 唤醒轮询协程但不等待退出 → `IsClosed()`
  → 释放外部句柄后**源随之析构**（测试侧 `TrackedSource` 析构标志为真）。
- 关闭用例验证 `Shutdown` 前置校验零副作用、回调自等待拒绝、超时保留回调责任、Co 等待不占 worker、关闭打断及首因固定；另验证 `Shutdown` 不等待在途源读取。

已删除的旧语义用例（不保留旧断言伪装兼容）：`watch_waitclosed_single_waiter_and_drain`、
`watch_waitclosed_cancelled_mapping`（`WaitClosed`/单等待位/`AlreadyWaiting`/取消令牌已随上游删除）、
`watch_force_stop_inflight_waitclosed_releases_source` 与旧「强制 `Stop` 在途 `WaitClosed`」红线反例
（`Scheduler::Stop` 已不存在）。其真正要守的不变量——「释放外部句柄后源随句柄析构」——由
`watch_close_stops_loop_and_releases_source` 以 `Close()` 路径继续覆盖。

## 未覆盖矩阵

| 项 | 状态 | 说明 |
| --- | --- | --- |
| 远程 provider 适配 / 真实重连 | 未实现（非目标） | 只定义 provider 隔离与错误/重连语义的边界，无实现 |
| 业务 schema 校验、生效/拒绝、回滚、资源热切换 | 未实现（framework 归属） | `examples/config_consume.cc` 的校验规则仅为演示 |
| 运行时代际相关的 logic_error 映射 | 已随语义删除，不再是覆盖项 | 上游已删 `Scheduler::Stop`/运行时代际；当前入口检查覆盖原生调用 `InvalidContext` |
| 等待者被恢复前调用方释放 Watcher | 契约要求调用方保活，未验证 | 该路径属契约外误用；本轮不做承诺 |
| 回调/`Read()` 内挂起的后果 | 前置条件违反，不承诺 | `Close()` 不会中止在途 `Read()` 或回调，也不保证源随外部句柄释放而立即析构 |
| 文件读取期间被替换/权限变化（TOCTOU） | 未覆盖 | 单次读取语义，不保证原子替换 |
| 非 Linux 平台 | 未验证 | 以本仓 PR 的 CI 为准 |
| HTTP/RPC 等无关模块的关闭路径 | 不在本切片范围 | 未改动、未回归 |
