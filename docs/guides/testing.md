# bbtools-infra 测试分层与执行规范

本文是三仓测试标准化统一规范在 bbtools-infra 的落点（与 `bbt-framework`/
`bbtools-coroutine` 同规范同源；执行细节以本文件与 [CI 说明](ci.md) 为准，
`docs/conventions.md` §6 给 label 定义，本文给执行策略，不重复维护）。

## 1. 分层

| 层级 | label/profile | 范围 | 时机 |
|---|---|---|---|
| 冒烟 | `smoke` | 构建后快速确认基本可用性；秒级-亚秒级 | 每次代码 PR + main 集成 |
| 聚焦 | `focused`（测试名正则） | 本次改动行为 + 直接耦合行为 + 对应回归 | 本地开发；必要 focused 进 PR |
| 完整回归 | `full` | 全部 unit/integration + 本地可跑用例 | `workflow_dispatch` 的 `test-depth=extended\|full` |
| 真实服务 | `live` | Redis/Mongo 等真实外部服务 | `workflow_dispatch` 的 `test-depth=full\|live` |
| 性能 | `perf` | 基线、压力、疲劳（`BBT_INFRA_PERF_BENCH=ON`） | 性能相关改动，本地构建；CI 当前不跑 |
| 诊断 | 非普通 profile | `BBT_INFRA_STRINGENT_DEBUG` 等 | `workflow_dispatch` 的 `test-depth=extended\|full`（debug_gate） |

`unit`/`integration` 表达测试性质，`smoke/focused/full` 表达执行策略，两层不混用：
smoke 是各层性质的选集子集（本仓当前 smoke 项均同为 `unit`）。

## 2. smoke 选集口径

- 新 HTTP 的请求/错误/关闭与 Redis 的分帧/错误/关闭采用秒级真实 loopback 代表项；net 原语、contract/config/iowait/payload 一并冒烟。
- MCP core/stdio/HTTP 及 Consul 本地协议由独立 Experimental CI 实跑，含 `mcp.server`、`mcp.registry` 和两种传输。真实 Consul 后端与 MCP schema 仍是本地显式选配。
- Mongo worker 与 config watch 归聚焦/深度验证。
- 必选清单钉死：`scripts/ci/required_smoke.txt`；label 改动必须同步清单，
  契约测试（`scripts/ci/tests/run_tests.py` 的 `SmokeSelectionTests`）
  比对 CMakeLists `LABELS` 与清单一致性，漂移即 FATAL。
- 新增测试必须在注册时决定 label；缺 smoke 的模块在 PR 层没有保护。

## 3. 执行契约

统一入口 `scripts/ci/run_test_profile.sh`（三仓逐字节相同）：

```bash
run_test_profile.sh --build-dir <dir> --profile <smoke|focused|full> [选项]
```

| profile | 选集 |
|---|---|
| `smoke` | `-L smoke` |
| `focused` | 必须给 `--regex` 或 `--label-expr`（二者交集） |
| `full` | 默认 `-LE 'live\|perf'`；`--include-labels live` 可从排除集放回 |

通用选项：`--timeout`（默认 120）、`--junit`（缺省 `<build-dir>/junit-<profile>.xml`；
脚本会把相对 `--junit` 归一化到当前工作目录下的绝对路径，workflow 恒传绝对路径）、
`--require-count`、`--require-file`、`--repeat`。

执行契约：查询注册集 → 选集非空 → `ctest -j1 --no-tests=error
--output-on-failure` → JUnit → 校验注册集=实跑集 →
skipped/failure/error 一律 FATAL（live 在选集阶段经 `-LE live` 排除，
不靠事后容忍）。退出码：0 全过；1 选集/一致性/用例判定失败；2 参数错误；
其余=ctest 退出码。

## 4. CI 触发矩阵（普通入口 `.github/workflows/ci.yml`）

| 触发 | test-depth | build-and-gates | live | result expected_skips |
|---|---|---|---|---|
| `pull_request`/`push` | 恒 `smoke` | deps + Release 构建 + smoke profile + 必要 focused（见下） | skipped | `["live"]` |
| `workflow_dispatch` | `smoke` | 同 PR 路径 | skipped | `["live"]` |
| `workflow_dispatch` | `live` | 同 PR 路径（构建供 bundle 锚定） | 实跑 | `[]` |
| `workflow_dispatch` | `extended` | + release_gate full（全量 ctest + RPC/HTTP + HTTP-only + 符号 + ldd）+ debug_gate + network_gate + redis_net_gate | skipped | `["live"]` |
| `workflow_dispatch` | `full` | 同 extended | 实跑 | `[]` |

分类为 `docs-only` 时 build-and-gates 与 live 均 skipped；`code`/`unknown`
禁止 build-and-gates 跳过（unknown 保守执行 smoke 深度以上即全部默认路径）。
`result` 是唯一 required check；`expected_skips` 在 `result.py` 显式声明
计划内跳过的 optional job——只放行显式 `skipped` 状态，结果键缺失一律判失败，
非计划 skipped 同样判失败。

**必要 focused（PR 入口）**：`changed_files.py` 把本次变更路径经仓内
`FOCUS_MAP`（路径前缀 → 测试名正则）归并为 focused 正则输出；非空时
`build-and-gates` 在同一构建树追加一次
`run_test_profile.sh --profile focused --label-expr "unit|integration" --regex <focused>`（junit 落
`<build>/junit-focused.xml`）；无映射命中（纯 docs/scripts 等）不追加。
映射表以活动 `bbt/infra/` 路径维护：net 同时覆盖 HTTP/Redis/RPC；HTTP 同时覆盖 RPC；config/Mongo 私有 helper 各自覆盖本模块。普通 focused 只选 Stable 的 unit/integration，Experimental 契约单独实跑，真实 Redis 项由独占 live 门禁完整实跑。`test_changed_files.py` 校验映射。

深度门禁（debug STRINGENT_DEBUG 契约、network-only ≥111 项、redis-net 容器
实跑、Redis/Mongo live）没有删除，只移出普通 PR 默认路径，由 `test-depth`
手动入口完整保留。

## 5. 必要性判定与风险覆盖

新增测试必须回答：保护哪条公共行为/错误语义/状态转换/资源生命周期；输入或
事件序列；断言观察的结果/状态/副作用；能区分哪种具体错误。

必须新增或修改：修复真实 bug；新增公共 API/错误语义/状态转换；改动取消、
超时、关闭、回收、并发、重入；改协议/wire/跨模块边界；改测试选择逻辑。

不新增：只为凑数；重复已有输入断言；只断言 mock 被调用；只断言进程返回 0；
复制 fixture；无新风险的复杂代码。

风险覆盖矩阵（替代行覆盖率门禁）：正常 API→unit/focused；错误返回→
unit/focused；状态转换→unit/integration；取消超时→focused/integration；
并发重入→integration；跨模块协议→integration；外部服务→live；性能→perf。
代码覆盖率不作门禁，本仓也没有 gcov/lcov/llvm-cov 配置。

## 6. 本地等价

共享变体的公开消费者在 `variant-smoke` 标签下，各进程只加载一种变体；完整 Linux
模块回归使用原有 smoke/focused。闭包检查用 `cmake --graphviz=...` 生成目标图，再以
`scripts/ci/check_shared_variant.py` 检查目标图、链接闭包、ELF/PE 动态依赖及代表符号。
参见 [平台矩阵](shared-variants.md#验证边界)。

```bash
flock /tmp/bbt-build.lock bash scripts/ci/run_test_profile.sh \
    --build-dir <build> --profile smoke \
    --require-file scripts/ci/required_smoke.txt \
    --junit "$PWD/<build>/junit-smoke.xml"

# focused：本次改动相关用例
flock /tmp/bbt-build.lock bash scripts/ci/run_test_profile.sh \
    --build-dir <build> --profile focused --regex '<affected>'

# full（本地默认不含 live/perf）
flock /tmp/bbt-build.lock bash scripts/ci/run_test_profile.sh \
    --build-dir <build> --profile full
```

本地约束不变：`flock /tmp/bbt-build.lock` 串行；增量 `--target` 构建
`--parallel 2`；本地默认不跑全量。

### 网络关闭交错复现

按 [开发指南](development.md) 锁定 `cmake/coroutine.sha` 对应的依赖，在启用
`BBT_INFRA_NETWORK_ONLY` 的 Debug 构建中编译 `Test_net_contract_regressions`。
以下两条各在独立进程中复跑，首错即停止，不提高用例自己的等待上限：

```bash
timeout 15m ctest --test-dir <build> -j1 --no-tests=error \
    -R '^net\.staged_recv_busy_close$' --repeat until-fail:100 --output-on-failure
timeout 15m ctest --test-dir <build> -j1 --no-tests=error \
    -R '^net\.request_close_write_readiness$' --repeat until-fail:100 --output-on-failure
```

记录编译与依赖身份、已跑次数、首个失败的断言和退出状态。复跑未失败不是根因证据。
读侧区分已入库的长度快照与持锁读取；写侧区分普通 owner 唤醒与实际写就绪回调。

### 网络插桩对照

在仓库根目录用 Bash 执行。`COROUTINE_DIR` 指向干净的 coroutine 源码检出，`BOOST_PREFIX` 指向 CI 锁定版本的 Boost 安装前缀；不使用浮动分支代替 pin。两档分别用全新或同档已初始化的构建目录：

```bash
pin=$(<cmake/coroutine.sha)
test "$(git -C "$COROUTINE_DIR" rev-parse HEAD)" = "$pin"
test -z "$(git -C "$COROUTINE_DIR" status --porcelain)"

BUILD_DIR="$PWD/build-net-asan" COROUTINE_DIR="$COROUTINE_DIR" BOOST_PREFIX="$BOOST_PREFIX" \
    timeout --kill-after=5s 15m bash scripts/ci/sanitizer_gate.sh asan-ubsan
BUILD_DIR="$PWD/build-net-tsan" COROUTINE_DIR="$COROUTINE_DIR" BOOST_PREFIX="$BOOST_PREFIX" \
    timeout --kill-after=5s 15m bash scripts/ci/sanitizer_gate.sh tsan
```

正常收发、TLS 和关闭用例必须全部通过。已知错误对照独立运行，必须由相应工具检出
预期诊断，普通非零、超时和崩溃不算通过。各构建目录保留 JUnit 和诊断日志。
对照验证的是在真实协程挂起并恢复后执行的测试访问，不证明工具覆盖所有替换栈错误。
测试进程使用 `_Exit`，不能用退出时没有 LSan 报告证明无泄漏。

### 网络状态化验证与回放

Linux Debug 网络闭包显式开启 `BBT_INFRA_NET_STATEFUL=ON`。沿用上文的 `pin`、`COROUTINE_DIR` 和 `BOOST_PREFIX`，从全新构建目录生成一条固定历史，再原样回放：

```bash
build="$PWD/build-net-stateful"
cmake -S . -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Debug \
    -DBUILD_TESTING=ON -DBBT_INFRA_NETWORK_ONLY=ON -DBBT_INFRA_NET_STATEFUL=ON \
    -DBBT_COROUTINE_SOURCE_DIR="$COROUTINE_DIR" -DBBT_COROUTINE_PINNED_SHA="$pin" \
    -DCMAKE_PREFIX_PATH="$BOOST_PREFIX" -DCMAKE_CXX_COMPILER_LAUNCHER=ccache
timeout --kill-after=5s 15m flock /tmp/bbt-build.lock \
    cmake --build "$build" --parallel 2 --target Test_net_stateful
ctest --test-dir "$build" -j1 --no-tests=error -R '^net\.stateful_seed$' --output-on-failure

binary="$build/tests/net/Test_net_stateful"
timeout --kill-after=2s 5s "$binary" --seed 42 > "$build/seed-42.log"
trace=$(sed -n 's/^STATEFUL_TRACE //p' "$build/seed-42.log")
test -n "$trace"
timeout --kill-after=2s 5s "$binary" --replay "$trace" > "$build/replay-42.log"
diff -u <(grep '^STATEFUL_' "$build/seed-42.log") <(grep '^STATEFUL_' "$build/replay-42.log")
```

CTest 只跑一个固定代表 seed；批跑与缩减要显式调用：

```bash
python3 -B scripts/ci/run_stateful.py --binary <build>/tests/net/Test_net_stateful \
    --out <new-evidence-dir> --seed 1 --count 64 --timeout 5 --shrink-trials 16
```

`result.json` 记录二进制摘要、执行参数、完成步数与首个失败；原始日志不会被缩减覆盖。
缩减只接受退出码与失败签名均相同的历史。固定 seed 重建输入，不承诺重放线程调度。
直接回放也必须有进程级超时：引擎卡死时线程回收可能阻塞。
TCP 场景覆盖部分发送、截止于关闭的写责任、尾读、首因与 owner 回收。未包含 `stop` 的合法前缀只用于定位问题，不能作为完整场景通过的证据。

TLS 使用同一套 seed、回放及缩减协议；`Test_net_tls` 已在上述网络闭包中提供，不依赖 TCP 的 opt-in 开关。用偶数 seed 验证客户端握手取消、奇数 seed 验证客户端握手超时：

```bash
timeout --kill-after=5s 15m flock /tmp/bbt-build.lock \
    cmake --build "$build" --parallel 2 --target Test_net_tls
tls_binary="$build/tests/net/Test_net_tls"
timeout --kill-after=2s 5s "$tls_binary" --seed 43 > "$build/tls-seed-43.log"
trace=$(sed -n 's/^STATEFUL_TRACE //p' "$build/tls-seed-43.log")
test -n "$trace"
timeout --kill-after=2s 5s "$tls_binary" --replay "$trace" > "$build/tls-replay-43.log"
diff -u <(grep '^STATEFUL_' "$build/tls-seed-43.log") <(grep '^STATEFUL_' "$build/tls-replay-43.log")
python3 -B scripts/ci/run_stateful.py --binary "$tls_binary" \
    --out "$build/tls-seeds" --seed 40 --count 16 --timeout 5 --shrink-trials 16
```

`--out` 必须不存在。完整 TLS 历史以 `reclaim_good` 结束：真实 ClientHello 发出后打断握手，验证无客户端交付且失败连接回收，再在同一对 Engine 建立正常 TLS、核对数据并回收。该入口不覆盖服务端 TLS 握手取消或 TCP 拨号阶段取消；合法前缀通过也不证明完成恢复。

### TCP 与 TLS 混合短窗（本地 opt-in）

Linux 上用 Release 构建，沿用上文的 `pin`、`COROUTINE_DIR` 和 `BOOST_PREFIX`：

```bash
mixed_build="$PWD/build-net-mixed"
cmake -S . -B "$mixed_build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_TESTING=ON -DBBT_INFRA_NETWORK_ONLY=ON -DBBT_INFRA_NET_MIXED_WORKLOAD=ON \
    -DBBT_COROUTINE_SOURCE_DIR="$COROUTINE_DIR" -DBBT_COROUTINE_PINNED_SHA="$pin" \
    -DCMAKE_PREFIX_PATH="$BOOST_PREFIX" -DCMAKE_CXX_COMPILER_LAUNCHER=ccache
timeout --kill-after=5s 15m flock /tmp/bbt-build.lock \
    cmake --build "$mixed_build" --parallel 2 --target Test_net_mixed_workload Test_net_tls
ctest --test-dir "$mixed_build" -j1 --no-tests=error \
    -R '^net\.(tls\.)?mixed_workload_fast$' --output-on-failure
```

两个用例各有独立的约 8 秒窗口，包含持久往返与短连接轮换；超时、未命中容量或撤压不恢复均失败。TCP 使用慢读触发真实内核 `EAGAIN`；TLS 仅给选定连接注入 `EAGAIN`，检查未加密的额外写被拒、其他连接仍推进、原流恢复、带载关闭结算与物理回收。TLS 注入时在写锁内短暂节流以免空转，会扰动共享 owner 的调度；该压力段只验证功能进展，不用于性能比较，也不证明真实内核饱和。当前 Fast 自动入口按单一 Stable 模块路由；仅直接命中 net 时纳入 TCP 混合短测，TLS 压力仍只作本地验收，不把两个完整窗口串进同一个 Fast 模块预算。

若只验证 TLS 真实慢读，复用同一构建目录，只编 `Test_net_tls` 后选跑 `ctest --test-dir "$mixed_build" -j1 --no-tests=error -R '^net\.tls\.slow_reader_pressure$' --output-on-failure`，不跑两个固定窗口。它停止独立 OpenSSL 对端的读取，要求选定 socket 的真实 `sendmsg` 返回 `EAGAIN`；核对容量拒绝、其他连接的进展、原流积压和恢复。再次打到背压后带载关闭，核对写入的完整 TLS 记录对应的明文前缀、取消结果和对端仍活着时的本端 socket 回收。内核可能在整条记录边界阻塞；固定验证「末条仅部分发出、不计入明文前缀」由 `net.tls.partial` 注入发送失败覆盖。慢读用例不注入发送错误，不测吞吐上限，也不替代 Release 代表容量的阶梯压测。

同一构建中，`ctest --test-dir "$mixed_build" -j1 --no-tests=error -R '^net\.tls\.slow_reader_staircase$' --output-on-failure` 使用系统默认 socket 缓冲。用例先验证正常往返，再逐条写入直到内核返回 `EAGAIN` 并留下未发完的记录。慢端继续暂停读取，额外写必须被拒，健康连接继续收发。撤压后需要在 3 秒内排空并在同一连接重放正常往返，随后重新施压并验证带载关闭。每次填充或带载写的提交量上限为 8 MiB。实际缓冲大小、阻塞位置和恢复时间随环境变化。

普通 TCP 的对应入口是 `ctest --test-dir "$mixed_build" -j1 --no-tests=error -R '^net\.slow_reader_staircase$' --output-on-failure`，仅需构建 `Test_net_mixed_workload`。它保留默认 socket 缓冲和应用出站容量，确认真实 `EAGAIN` 与队首未完成写，再验证同尺寸合法请求被拒、同 owner 的另一条连接继续推进。撤压后对账逐笔数据及终态，并重放原往返；再次施压关停时，取消结果中的已发送前缀须与真实系统调用对账，在原生对端仍打开时确认 owner、driver 与 socket 回收。

两种阶梯分别运行，不混跑。首次 `EAGAIN` 后须确认同一笔尚未完成的写连续 250 ms 无发送进展；若这期间写完，仍在原升压限额内继续填充。进入超载后不再更换该笔写：10 个间隔至少 100 ms 的节拍，每个都要求额外写被拒、健康连接按字节往返成功。每个进程连续创建并销毁三代 Engine，运行时只启动一次；每代销毁后，FD 和线程数须在 500 ms 内连续两次回到启动后的基线。这里验证的是局部背压和跨代回收，不测整机吞吐上限或长时间老化。

### HTTP 流式慢读：超时与撤压

Linux 的 HTTP 测试构建可用 `-DBBT_INFRA_HTTP_STREAM_SLOW_READER_RECOVERY=ON` 显式开启撤压用例。只构建 `Test_http_net_streaming`，再用 `ctest --test-dir "$build" -j1 --no-tests=error -R '^http\.net\.stream_slow_reader(_recovery)?$' --output-on-failure` 分别验证两条路径。`stream_slow_reader` 要求超时后取消源；`stream_slow_reader_recovery` 要求先观测真实 `EAGAIN`，恢复读取后完整解析响应、在同一 socket 接续新请求，且 HTTP 逻辑责任结清、宿主物理回收。两项各自运行，不能互相替代。

### RPC 会话压力、取消与重连

RPC 的本地资格切片不启动外部服务，使用锁定的 `PROTOBUF_PREFIX`、`COROUTINE_DIR` 和 `pin`，关闭无关模块并只构建真实会话目标：

```bash
rpc_build="$PWD/build-rpc-qual"
cmake -S . -B "$rpc_build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_TESTING=ON -DBBT_INFRA_NETWORK_ONLY=OFF -DBBT_INFRA_NET=ON \
    -DBBT_INFRA_HTTP_NET=OFF -DBBT_INFRA_RPC_NET=ON \
    -DBBT_INFRA_CONFIG=OFF -DBBT_INFRA_MONGO=OFF \
    -DBBT_COROUTINE_SOURCE_DIR="$COROUTINE_DIR" -DBBT_COROUTINE_PINNED_SHA="$pin" \
    -DBBT_PROTOBUF_PREFIX="$PROTOBUF_PREFIX" \
    -DCMAKE_PREFIX_PATH="$BOOST_PREFIX" -DCMAKE_CXX_COMPILER_LAUNCHER=ccache
timeout --kill-after=5s 15m flock /tmp/bbt-build.lock \
    cmake --build "$rpc_build" --parallel 2 --target Test_rpc_v2_session
ctest --test-dir "$rpc_build" -j1 --no-tests=error --output-on-failure \
    -R '^rpc\.net\.(v2s_overload|v2s_lane_fairness|v2s_admission_inflight|v2s_disconnect|v2s_epoch_reconnect|v2s_queue_full_drain_stats)$'
```

六项分别验证 lane 满载隔离与公平、准入额度释放后的恢复、已提交调用超时的唯一责任结算、断开结果分类、epoch 单调重连，以及队列满并发关闭后的 `inflight/queue/write` 归零。它们是短的 RPC 会话 L2 复验，不替代 Redis/Mongo 的真实后端借还，也不宣称 Release 外服资格。

### Redis 池与会话收口

Redis 的 Fast L2 切片使用脚本化 loopback 对端，不启动外部 Redis。沿用锁定的 `COROUTINE_DIR`、`pin`、`BOOST_PREFIX` 和 `HIREDIS_PREFIX`，构建 `Test_redis_net_contract` 后串行运行：

```bash
redis_build="$PWD/build-redis-qual"
cmake -S . -B "$redis_build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_TESTING=ON -DBBT_INFRA_NETWORK_ONLY=OFF -DBBT_INFRA_NET=ON \
    -DBBT_INFRA_REDIS_NET=ON -DBBT_INFRA_HTTP_NET=OFF \
    -DBBT_INFRA_RPC_NET=OFF -DBBT_INFRA_CONFIG=OFF -DBBT_INFRA_MONGO=OFF \
    -DBBT_COROUTINE_SOURCE_DIR="$COROUTINE_DIR" -DBBT_COROUTINE_PINNED_SHA="$pin" \
    -DBBT_HIREDIS_PREFIX="$HIREDIS_PREFIX" \
    -DCMAKE_PREFIX_PATH="$BOOST_PREFIX" -DCMAKE_CXX_COMPILER_LAUNCHER=ccache
timeout --kill-after=5s 15m flock /tmp/bbt-build.lock \
    cmake --build "$redis_build" --parallel 2 --target Test_redis_net_contract
ctest --test-dir "$redis_build" -j1 --no-tests=error --output-on-failure \
    -R '^redis\.net\.(fragmented_reply|close_pending_command_once|connect_failure_owned|pool_overloaded|pool_close|pool_stages|pool_wait_exits|pool_repair_waiter|pool_connect_rollback|session_retire_and_repair)$'
```

这些用例分别覆盖分帧、连接失败 owner 回收、池满拒绝、等待退出、坏 session 退役修复、连接回滚和关闭收口；它们不替代真实 Redis 命令、Release 独占后端借还或 live 停止后恢复。

### Mongo 与 config 的本地收口

Mongo 的本地切片不连接 MongoDB，只验证 worker/句柄容量与关闭收口；需要成对锁定的 `MONGOCXX_PREFIX`、`MONGOC_PREFIX`：

```bash
mongo_build="$PWD/build-mongo-qual"
cmake -S . -B "$mongo_build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_TESTING=ON -DBBT_INFRA_NETWORK_ONLY=OFF -DBBT_INFRA_NET=OFF \
    -DBBT_INFRA_HTTP_NET=OFF -DBBT_INFRA_RPC_NET=OFF \
    -DBBT_INFRA_REDIS_NET=OFF -DBBT_INFRA_CONFIG=OFF -DBBT_INFRA_MONGO=ON \
    -DBBT_MONGOCXX_PREFIX="$MONGOCXX_PREFIX" -DBBT_MONGOC_PREFIX="$MONGOC_PREFIX" \
    -DBBT_COROUTINE_SOURCE_DIR="$COROUTINE_DIR" -DBBT_COROUTINE_PINNED_SHA="$pin" \
    -DCMAKE_PREFIX_PATH="$BOOST_PREFIX" -DCMAKE_CXX_COMPILER_LAUNCHER=ccache
timeout --kill-after=5s 15m flock /tmp/bbt-build.lock \
    cmake --build "$mongo_build" --parallel 2 --target Test_mongo_unit Test_mongo_live
ctest --test-dir "$mongo_build" -j1 --no-tests=error --output-on-failure \
    -R '^(mongo\.unit|mongo\.close_single_worker)$'
```

config 的本地切片关闭所有网络和外部后端，只保留内存源更新、慢回调、源失败恢复、回调内关闭及公开面：

```bash
config_build="$PWD/build-config-qual"
cmake -S . -B "$config_build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_TESTING=ON -DBBT_INFRA_NETWORK_ONLY=OFF -DBBT_INFRA_NET=OFF \
    -DBBT_INFRA_HTTP_NET=OFF -DBBT_INFRA_RPC_NET=OFF \
    -DBBT_INFRA_REDIS_NET=OFF -DBBT_INFRA_CONFIG=ON -DBBT_INFRA_MONGO=OFF \
    -DCMAKE_PREFIX_PATH="$BOOST_PREFIX" -DCMAKE_CXX_COMPILER_LAUNCHER=ccache
timeout --kill-after=5s 15m flock /tmp/bbt-build.lock \
    cmake --build "$config_build" --parallel 2 --target \
    Test_config_unit Test_config_watch Test_close_public_surface \
    Test_contract_basics Test_version Example_config_consume
ctest --test-dir "$config_build" -j1 --no-tests=error --output-on-failure \
    -R '^(config\.(unit|watch)|close\.public_surface|contract\.(basics|version)|example_config_consume)$'
```

这两组只证明本地 L2 与资源收口，不替代 Mongo 真实 CRUD、Redis 真实命令或外部服务停止后恢复。

### Redis/Mongo 真实后端切片

真实后端阶段必须使用独占编排，不复用宿主机上已有的 Redis/Mongo 容器。两个脚本都 fail-closed：缺少 Docker、live 二进制、健康检查或完整实跑结果时返回非零；退出路径负责清理本次 Compose project。

Redis 使用动态端口，并核对 `redis.net.*` 注册集与 JUnit 实跑集一致且没有 skipped；随后再跑公开消费示例：

```bash
redis_live_build="$PWD/build-redis-live"
# 先按上面的 Redis 本地切片配置并构建全部 live 目标，至少包括：
# Test_redis_net_contract Test_redis_resp2 Test_redis_net_tls redis_net_example
timeout --kill-after=15s 20m bash tests/redis/live/run.sh "$redis_live_build"
```

Mongo live 由三相位脚本编排：A 在线 CRUD/错误/并发/关闭，B 停止态命令必须有界失败，C 重启后新 client 恢复。容器上限为 0.75 CPU、512 MiB，WiredTiger cache 为 0.25 GB；脚本使用动态宿主端口并在结束时 `down -v`：

```bash
mongo_diag="$TMPDIR/bbt-mongo-live-diagnostics"
# 沿用上一段已配置且已构建 Test_mongo_live 的 mongo_build。
BUILD_DIR="$mongo_build" REPO_DIR="$PWD" \
BBT_MONGO_DIAG_DIR="$mongo_diag" \
timeout --kill-after=15s 15m bash scripts/ci/live_mongo_gate.sh
```

本轮资格复验的真实后端结果是 Redis `redis.net.*` **96/96** 加示例 **1/1**；Mongo A/B/C 各 **4/4**。这证明真实命令、借还/关闭责任和停止后恢复，不表示完整 Release gate、托管 runner 或副本集事务/Change Stream 资格已经通过。

### 模块矩阵、压力与恢复判据

以下矩阵是本仓的模块边界，不是跨模块组合压测；每个入口串行运行，所有压力窗口和恢复等待都有界。

| 模块 | 正常对照 | 压力/异常命中 | 恢复与资源收口 | 当前本地证据 |
|---|---|---|---|---|
| net/TLS | TCP 回显、TLS 往返、短连接轮换 | 系统默认 socket 缓冲；逐笔填充最多 8 MiB，真实 `EAGAIN`，TLS 首次无进展窗口 250 ms；三代阶梯 | 撤压后同连接排空/重放；带载关闭按实际已发送前缀；Engine、FD、线程基线恢复 | TCP/TLS 三代阶梯及 Fast 回归已通过；不宣称吞吐基线 |
| HTTP | `stream_wire`、pipeline 顺序、完整响应 | 120 ms 写超时；独立恢复用例命中真实 `sendmsg(EAGAIN)`，3×32 KiB chunked 响应 | 超时路径取消源；恢复路径 96 KiB 有序解析、同 socket 新请求；任务/会话/在途归零，peer 仍开时 server socket 物理回收 | 4/4 focused 通过，HTTP helper 独立复核通过 |
| RPC | 双向 loopback 会话 | lane 配额、队列满、`MaxInflight=1`、断开与 epoch 重连 | 准入释放后恢复；提交后断开分类 `OutcomeUnknown`；`inflight/queue/write` 归零 | 资格切片 6/6；无外服 |
| Redis | raw peer 命令与分帧；live 公开 consumer | Fast 池满/等待/坏连接退役；live 真实命令、事务、pubsub、TLS、sentinel 等注册项 | lease 归还或退役，连接/池关闭；live 注册集=实跑集且零 skipped，独占 project 清理 | 本地 10/10；live 96/96 + 示例 1/1 |
| Mongo | 本地 worker/句柄单元；live CRUD | 本地不可达/在途关闭；live 在线、停止态和重启态三相位 | worker join、client/lease 收口；A/B/C 各 4/4，独占容器清理 | 本地 2/2；live A/B/C 各 4/4 |
| config | 内存源初始值、更新去重、公开契约 | 慢回调、源失败/恢复、回调内关闭；不伪造网络背压 | 只等待已获准回调；轮询退出、源释放和 close 后不再回调 | 6/6；无外部服务 |

资源判据优先使用模块拥有的计数、owner/lease、worker join、Engine stop/join、FD/线程和物理 socket；不以整机 RSS 变化代替回收证明。当前矩阵不包含跨模块同进程 cohabitation 压测、长时 Soak 或未冻结的吞吐阈值。

### 同源 TCP 性能冒烟

在当前仓库根目录执行。每次将 `PRODUCT_SOURCE` 指向一侧被测源码（干净基线或候选），使用独立的 `BUILD_DIR`，两次均使用当前同一份 `tests/net/perf`。`COROUTINE_DIR` 指向与该侧 `cmake/coroutine.sha` 一致的源码；`BOOST_DIR` 指向锁定的 Boost package config 所在目录。

```bash
cmake -S tests/net/perf/baseline_consumer -B "$BUILD_DIR" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER_LAUNCHER=ccache \
    -DBBT_BASELINE_SOURCE_DIR="$PRODUCT_SOURCE" -DBBT_PERF_HARNESS_SRC="$PWD/tests/net/perf" \
    -DBBT_COROUTINE_SOURCE_DIR="$COROUTINE_DIR" \
    -DBBT_COROUTINE_PINNED_SHA="$(< "$PRODUCT_SOURCE/cmake/coroutine.sha")" \
    -DBoost_DIR="$BOOST_DIR" -DBBT_PERF_SMOKE=ON
flock /tmp/bbt-build.lock cmake --build "$BUILD_DIR" --parallel 2 \
    --target bbt_net_tcp_echo_server_b0 bbt_net_tcp_loadgen_b0
ctest --test-dir "$BUILD_DIR" -j1 --no-tests=error \
    -R '^b0\.perf_smoke_(raw|co)$' --output-on-failure
```

消费者链接每侧产品的 `bbt::infra_net`，不按目录猜测或手工拼接静态库。配置时先验证传入 SHA 等于该侧 `cmake/coroutine.sha`，再由产品核对实际 coroutine checkout。两项冒烟验证启动、回显对账与退出，不用于判定退化。基线状态见[性能基线与历史](../performance.md)。

同一构建可单独验证恒定到达率场景（`OUT_DIR` 指向本次运行的独立证据目录）：

```bash
timeout --kill-after=15s 90s python3 -B scripts/bench/driver.py \
    --mode co --workload open-loop --clients 2 --rate 1250 \
    --duration-ms 8000 --warmup-ms 200 \
    --server-bin "$BUILD_DIR/bbt_net_tcp_echo_server_b0" \
    --loadgen-bin "$BUILD_DIR/bbt_net_tcp_loadgen_b0" \
    --log-dir "$OUT_DIR" --out "$OUT_DIR/result.json"
```

`--rate` 是所有连接合计每秒计划到达数。每连接最多一个在途请求，计划时刻不因响应延后；从计划到开始尝试发送超过 1 ms 计 `late`，超过 10 ms 不再尝试，记 `missed`。`sent` 是本机内核接受了完整帧，不等于对端确认；尝试发送但未写全记 `send_failed`。窗内计划的末尾请求可在排空阶段发出，仍用原计划时刻算时延。驱动逐项对账计划量、发送、完成、两端字节与直方图；漏发、未完成、直方图溢出或连接未收口均不能作为有效跑分。

外层 `timeout` 的 15 秒宽限用于驱动接收 TERM 后结束自己启动的进程组，再写出无效报告；不要用无宽限的 SIGKILL 代替。组长退出码与 `process_groups_clean` 分开记录：即使组长先退出，仍等待原组消失，必要时对该组升级到 KILL。组未消失不能作为有效跑分。这不覆盖自行脱离原进程组的外部程序。上述 90 秒是含启动、预热、采样与收口的最大等待，不是负载持续时间。

开环将等到截止时间才记 `send_timeouts` 或 `recv_timeouts`；提前关闭为 `recv_eof`，读系统错误为 `recv_io_errors`，坏帧或回显不匹配为 `seq_bad`。每个完整发送的请求须计入正确完成量或上述一种接收终态；发送超时是 `send_failed` 的子集，不冒充已发送。闭环 `conns` 自带 500 ms 单轮预留，预热和测量各自必须大于该值，否则没有有效工作。

直方图 `binary-6-ns-v1` 记录从计划到完成的纳秒数：0–127 ns 精确计桶，此后每翻倍分 64 桶，桶宽不超过下界的 1/64，最大 `2^33−1` ns。各桶可逐项求和合并；分位数报告桶上边界，少于 10,000 个完成样本时 P99 为 `null`。闭环测量及其旧抽样口径不变。
