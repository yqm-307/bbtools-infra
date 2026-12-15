# ADR 0027：Redis Session 与原始执行

状态：已决策；Session、原始执行、Pipeline 与 Transaction 已在 feat-redis 工作区实现，未合入。RESP3 协商与 Push/Pub/Sub、TLS、Sentinel 与 framework Session API 不属于本 ADR（见[非目标](#非目标)）。

本文代码片段保留决策时的协程语法。现行签名和调用方式见 [Redis net 指南](../guides/redis-net.md)。

## 决定

Redis 的物理连接所有权由 `RedisSession` 表达。普通 `IRedisCli` 继续提供单命令 typed API，raw command、Pipeline 与 Transaction 只允许在 `RedisSession` 上运行。

`RedisSession` 是一次不可复制、可移动的物理连接 lease。单连接 client 和连接池都能创建 Session。池 Session 固定占用一个 slot，直到 Session 释放、连接退役或 owner 关闭。普通池命令不能借用 Session 占用的 slot。

每次请求都经过同一条 owning RESP value、写出结算、回复解析和连接退役路径。Redis 服务端 Error 是协议回复值的一种，raw Execute 保留它，typed API 再把它映射为现有的远端错误类别。传输错误、协议错误、关闭和本地拒绝仍通过 `result<T>::err(Error)` 表达。

基础设施不自动重试或重放任何已接纳命令。调用方只有在 `Error::request_phase` 明确表示请求字节未完整写出时，才可以结合命令自身语义决定是否重新发起一次新的操作。`OutcomeUnknown` 表示请求可能已经生效，不能由 Redis adapter 自动重试。

## 依据与关系

本决定补充 [Redis 客户端公共接口](0021-redis-client-interface.md)，并沿用 [Redis 客户端 hiredis 依赖](0003-redis-client-hiredis-dependency.md) 的第三方隔离、单 reader 和连接退役约束。错误阶段沿用 [出站请求阶段与 OutcomeUnknown 分界](0008-request-phase-outcome-unknown.md)，关闭入口沿用 [单一公开关闭操作](0023-single-close.md) 与 [CloseOptions 契约](../architecture/close-options-contract.md)。使用与验证入口见 [Redis net 指南](../guides/redis-net.md) 和 [测试策略](../guides/testing.md)。

## 公共值模型

### `RespValue`

`RespValue` 放在 `bbt/infra/redis/RedisTypes.hpp`，是 Redis 回复的 owning、递归、二进制安全值。公共头不包含 hiredis、socket、TLS 或第三方异常类型。一个值拥有其所有字符串和子值，调用方保存结果后不依赖 reader、连接或 hiredis 内存。

当前 RESP2 形态固定为以下 6 种。

| 类型 | 负载 | 说明 |
|---|---|---|
| `Status` | 字符串 | `OK`、`PONG` 等状态文本，按字节保存 |
| `Error` | 字符串 | Redis 服务端错误文本，仍是成功结果中的回复值 |
| `Integer` | `std::int64_t` | Redis 整数回复 |
| `Bulk` | 字符串 | 二进制安全，允许 NUL 和空字符串 |
| `Nil` | 无 | Redis nil 回复 |
| `Array` | `std::vector<RespValue>` | 按服务端顺序递归拥有子值 |

值访问必须先检查类型。无效类型访问属于调用方逻辑错误，不能把未初始化字段当成协议值。`Array` 的递归深度、节点数和总字节数有实现上限。超限或畸形输入会退役连接，不能截断、扁平化后继续使用。

RESP3 的 Map、Set、Double、Boolean、Big Number、Verbatim String、Attribute 和 Push 将扩展同一 owning value 与 reader owner。RESP3 类型、协商选项和 Push 路由由后续决定另行冻结。本 ADR 不把 RESP2 `Array` 的扁平表示延续为新的公共模型。

### Redis Error 的所有权

Redis Error 回复的完整文本由 `RespValue::Error` 拥有。其文本不进入 hiredis 生命周期，也不因为 typed 映射而丢失。typed 映射产生的 `Error` 保留服务端文本、错误首词 `domain_code` 和后端类别 `redis`，不改变连接同步状态。

## Session 公共边界

### 创建与取得

两个 owner 增加同名入口。

```cpp
bbt_co_async(result<RedisSession>)
CoRedisCli::AcquireSession(const CallOptions& options);

bbt_co_async(result<RedisSession>)
CoRedisPool::AcquireSession(const CallOptions& options);
```

`RedisSession` 不暴露 `CoRedisCli`、池 slot、hiredis context、socket 或 Engine。它只通过 owner 创建，不能直接构造。取得成功时底层连接已经属于该 lease，调用方不需要也不能再次 `Connect`。

单连接 client 没有排队。其 typed command 或 Session 已占用活动位置时，另一次取得立即返回 `Overloaded`。池取得遵守同一 `max_waiters` 有界 FIFO 队列，排队、取消、deadline 和池关闭分别返回 `TimedOut`、`Cancelled`、`Closed` 或 `Overloaded`。取得使用的 `CallOptions::deadline` 只约束排队和取得连接，不改变之后每个 Execute 的独立 deadline。

### `RedisSession` 的所有权和状态

`RedisSession` 是 move-only 类型。复制构造和复制赋值删除。移动只转移一次 lease 释放责任，移动源变成无效句柄。析构等价于 `Close(CloseOptions{})`，析构不等待物理回收。

Session 状态是单向的。

```text
Leased
  ├─ Execute → Leased
  ├─ 协议/传输退役 → Retired
  └─ Close → Closing → Released 或 Retired

Leased → Executing → Leased
Executing → Closing → Released 或 Retired
```

公开只读状态枚举固定为 `RedisSession::State`，包含 `Leased`、`Executing`、`Closing`、`Released` 和 `Retired`。

- `Leased` 表示 Session 独占连接且可以接纳一个操作。
- `Executing` 表示该 Session 正在执行一个请求、Pipeline 或 Transaction 步骤。
- `Closing` 表示不再接纳新操作，已有责任仍由 owner 结算。
- `Released` 是终态，lease 已归还 owner 或已完成退役。句柄不能重新取得连接。
- `Retired` 是终态，连接流已不可复用。池 slot 保留为坏 slot，等待 owner 显式 `Connect` 修复。

```cpp
RedisSession::State RedisSession::GetState() const noexcept;
bool RedisSession::IsClosed() const noexcept;
bool RedisSession::Released() const noexcept;
result<void> RedisSession::Close(const CloseOptions& options = {});
```

`Close` 的等待能力与 owner 物理回收边界见下文。

同一 Session 在任一时刻最多有一个活动请求。Session 不提供并行 reader、隐式排队或跨连接迁移。需要并行操作时，调用方取得多个 Session 或使用多个普通池命令。

### `Execute`

raw 边界固定为以下形态。

```cpp
bbt_co_async(result<RespValue>)
RedisSession::Execute(std::vector<std::string> args, const CallOptions& options);
```

调用时立即接管 `args` 的拥有内容。命令名、参数和 NUL 字节都按二进制长度编码。`args` 为空、命令名为空、参数数量超过编码器可表达范围或编码后超过单次写入上限时，在接纳前返回 `InvalidArgument` 或 `Overloaded`，`transferred_bytes` 为 0，连接保持可用。

`Execute` 不解析命令名称来筛选预期回复。`PING` 收到 Integer、`GET` 收到 Array 或任意未来支持的 RESP 类型，都作为 raw `RespValue` 返回。它只负责参数拥有、RESP 编码、完整写出、回复解析和连接状态结算。

完整 Redis Error 回复返回 `result<RespValue>::ok(RespValue{Error, ...})`。调用方必须检查 `RespValue::type()` 后读取错误文本。服务端 Error 不退役连接，下一条 Execute 或 typed command 可以继续使用同一 Session。

解析失败、回复超出预算、非法 RESP、读取到无法归属的额外回复字节或连接同步状态被破坏时，Execute 返回 `result<RespValue>::err(ErrorCode::ProtocolError)` 或对应物理错误，并把连接置为 `Retired`。迟到回复不能进入下一次操作。

raw Execute 不属于 `IRedisCli`。不能在 `IRedisCli&`、`CoRedisPool` 普通命令入口或一次性 pool borrow 上增加 `Execute` 重载。这个边界阻止 `SELECT`、`WATCH`、`MULTI`、`SUBSCRIBE`、blocking command 和其他改变连接状态的命令污染普通池。

## Typed API 映射

现有 `IRedisCli` 方法和 Session 上的同名 typed helper 使用同一条 raw reply 路径。typed helper 只负责参数校验、预期类型检查和 owning value 到公共类型的映射，不复制 decoder、错误分类或重试策略。

| typed 方法 | 合法回复和映射 |
|---|---|
| `Ping` | `Status("PONG")` → `result<void>::ok()` |
| `Get`、`HGet` | `Bulk` → `std::string`，`Nil` → `std::nullopt` |
| 无条件 `Set` | `Status("OK")` → `result<void>::ok()` |
| 带 `SetOptions` 的 `Set` | `Status("OK")` → `true`，条件失败的 `Nil` → `false` |
| `Exists`、`HExists` | `Integer` 的 0/1 → `bool` |
| `Delete`、`HDel` | 非负 `Integer` → 无符号删除数量 |
| `Expire` | `Integer` 的 0/1 → `bool` |
| `Ttl` | -2 → `KeyMissing`，-1 → `NoExpiry`，非负值 → `Expires` 与剩余时长 |
| `Incr`、`Decr`、`IncrBy`、`DecrBy` | `Integer` → `std::int64_t` |
| `HSet` | `Integer` 的 0/1 → 覆盖或新建字段的 `bool` |
| `HGetAll` | 偶数长度的一维 `Array` → 按顺序的 `HashEntries` |

完整 Redis Error 在 typed helper 中映射为现有 Redis 远端错误类别。错误保留服务端文本、`domain_code`、`backend_category` 和 `backend_code`。该错误属于 `ReplyTerminal`，连接保持可用。

typed helper 收到不符合该方法契约的 `RespValue` 时返回 `ProtocolError` 并退役连接。`HGetAll` 的奇数数组、nil 元素、嵌套数组和超出数组预算都属于该路径。参数错误在接纳前返回 `InvalidArgument`，不产生请求和连接退役。

## 请求阶段与错误结算

Redis 操作复用 `Error::request_phase` 和 `Error::transferred_bytes`。阶段枚举固定为 `NotStarted`、`Connecting`、`Writing`、`RequestCommitted` 和 `ReplyTerminal`。

| 结算点 | 对外阶段 | 错误或结果 | 连接动作 |
|---|---|---|---|
| 参数、上下文、关闭、活动位置检查 | 无阶段 | `InvalidArgument`、`InvalidContext`、`Closed` 或 `Overloaded` | 不退役 |
| 尚未开始 I/O 或连接未建立 | `NotStarted` 或 `Connecting` | `TransportError`、`Unavailable`、`TimedOut`、`Cancelled` 或 `Closed` | 按连接建立事实处理 |
| 写入中，未确认完整请求 | `Writing` | 保留底层确定错误，记录已交给 transport 的字节数 | 退役当前连接，不重发 |
| 全部请求字节已交给 transport，尚未得到可信回复 | `RequestCommitted` | `OutcomeUnknown`，保留物理原因和完整写入字节数 | 退役当前连接 |
| 已获得完整 RESP 值 | `ReplyTerminal` | raw 返回值，或 typed helper 的值/Redis 远端错误 | Redis Error 保持连接，其余按协议规则处理 |

`Writing` 不升级为 `OutcomeUnknown`。即使已经写出部分字节，也没有达到 Redis 请求完整提交的线性化点。只有编码请求的全部字节由 transport 接收后，才进入 `RequestCommitted`。

完整写出后发生 EOF、读超时、连接错误、owner Immediate Close 或其他无法取得可信回复的事件，必须返回 `OutcomeUnknown`，并保留 `request_phase=RequestCommitted`。`Error::transferred_bytes` 等于完整编码请求的字节数。取消仍可保留 `Cancelled` 的优先级时，也必须保留已提交阶段事实，并由具体错误契约明确该例外。

已经收到字节但 RESP framing 或预算检查失败，是对已收到数据的确定 `ProtocolError`。它不伪装成回复丢失，也不把连接留给下一次操作。完整 Redis Error 是可信 `ReplyTerminal`，不能升级为 `OutcomeUnknown`。

连接退役后，Session 进入 `Retired`。单连接 client 只能通过显式 `Connect` 修复，池只能通过显式 `Connect` 重建坏 slot。失败操作不迁移到新连接，迟到回复不覆盖已发布错误。

## Retry 与未知结果

- adapter 不自动重试 `Connect` 以外的命令。
- adapter 不自动重放 raw Execute、Pipeline、Transaction 或任何 typed command。
- `OutcomeUnknown` 禁止基础设施重试。调用方可记录、查询或执行业务补偿，但这些策略不属于 Redis infra。
- `Writing` 阶段的确定失败可以让调用方在确认命令语义后重新发起新操作。这个判断不能只依赖 `message` 或 errno。
- `ReplyTerminal` 的 Redis Error 不是连接失败，也不触发重试。
- Transaction 不提供自动 retry。`WATCH` 冲突是 Redis 语义结果，不能由 infra 偷换成重新执行。
- Pipeline 只提交一次。部分提交后不得从未知边界开始重放剩余或已提交命令。

## Pool isolation

普通 `CoRedisPool` 命令维持现有模式。每个命令从健康空闲 slot 借用一个 `CoRedisCli`，在同一绝对 deadline 内完成一次请求，再由 RAII lease 按流健康状态归还或退役。池满时进入有界 FIFO 队列，队列满立即 `Overloaded`。

`AcquireSession` 取得 slot 后立即从 `available` 集合移除，并增加借用责任。该 slot 在 Session 终态前不能被普通命令、另一个 Session、池修复或后台重连使用。Session 的 `SELECT`、认证上下文、WATCH/MULTI 状态、blocking 状态和订阅状态因此只留在它自己的物理连接上。

Session 正常关闭且连接健康时，slot 由 lease 归还并按现有 handoff 规则交给 FIFO 队首或 `available`。Session 执行期间发生写入不完整、回复未知、协议错误或 Close 介入时，slot 只标记为 retired，不回到空闲队列。显式 `CoRedisPool::Connect` 只重建已退役且没有活动 Session lease 的 slot，不抢占或迁移仍在 Closing 的 Session。

池关闭会封口、唤醒所有等待者并阻止新的 Session。Immediate 会请求关闭池内全部 client，已提交操作仍依照请求阶段返回确定错误或 `OutcomeUnknown`。Graceful 等待已借出的普通命令和 Session 归还，到期返回 `TimedOut` 并保留借用责任。`wait_release=true` 在同一绝对 deadline 内继续等待池 slot 和其 owned client 的真实释放。共享 Engine 不由池或 Session 关闭。

## Pipeline 与 Transaction 的依赖边界

这两个对象都是 Session 的子 lease，不能脱离 Session，也不能持有第二条连接。它们的公共边界固定在此，具体实现复用 Execute 的 owning value 和请求阶段。

### Pipeline

```cpp
result<RedisPipeline> RedisSession::BeginPipeline();
result<void> RedisPipeline::Append(std::vector<std::string> args);
bbt_co_async(result<RedisPipelineResult>)
RedisPipeline::Execute(const CallOptions& options);
result<void> RedisPipeline::Close(const CloseOptions& options = {});
```

`Append` 只复制和校验命令参数，不访问网络。`Execute` 在同一 Session 上按追加顺序编码、写出和读取回复，结果顺序与提交顺序一致。Pipeline 在 `Execute` 终态后不可再次执行。每个 item 必须保留其 `RequestPhase`、`transferred_bytes` 和以下状态之一。

- `Reply` 携带一个 owning `RespValue`，其中 Redis Error 仍是 `RespValue::Error`。
- `Writing` 表示当前命令未完整写出，携带确定的写入错误和已传输字节数。
- `Unknown` 表示该命令已完整写出但没有可信回复。
- `NotStarted` 表示该命令尚未开始提交。

`RedisPipelineResult` 还携带整体 terminal error，用于说明连接为何停止。调用一旦通过接纳，部分结果以 `RedisPipelineResult` 返回，即使整体 terminal error 非空。接纳前失败仍返回顶层 `result` 错误。Pipeline 不跳过未知项，不压缩未发送项，也不自动重放。

### Transaction

```cpp
result<RedisTransaction> RedisSession::BeginTransaction();
bbt_co_async(result<void>) RedisTransaction::Watch(
    std::vector<std::string> keys, const CallOptions& options);
bbt_co_async(result<void>) RedisTransaction::Multi(const CallOptions& options);
bbt_co_async(result<void>) RedisTransaction::Queue(
    std::vector<std::string> args, const CallOptions& options);
bbt_co_async(result<RespValue>) RedisTransaction::Exec(const CallOptions& options);
bbt_co_async(result<void>) RedisTransaction::Discard(const CallOptions& options);
result<void> RedisTransaction::Close(const CloseOptions& options = {});
```

`BeginTransaction` 只在空闲 Session 上成功，并在 Transaction 终止前独占 Session。`Watch`、`Multi`、`Queue`、`Exec` 和 `Discard` 全部运行在同一物理连接。`Queue` 只接受 Redis 返回的 `QUEUED` 状态，`Exec` 的数组按顺序返回 owning `RespValue`，数组中的 Redis Error 不提升为顶层 transport error。`EXEC` 的 nil 是合法的 WATCH abort 结果。

`Exec` 完整写出后丢失回复返回 `OutcomeUnknown`，Transaction 和底层 Session 一起退役。Transaction 未经 `Exec` 或 `Discard` 结束时，Session 不能回到普通池。关闭、取消、协议错误和连接丢失都不能自动重做事务。

## Close 行为

所有 owner 和 lease 仍使用 `Close(CloseOptions)`。Session 的关闭能力如下。

- `Immediate` 允许任意线程调用。它先封口并拒绝新操作，再请求当前连接关闭。没有活动操作时，健康 lease 直接归还 owner。已有操作按其当前阶段结算，完整写出后回复丢失返回 `OutcomeUnknown`。
- `Graceful` 要求有限绝对 deadline 和受管协程上下文。它停止接纳新操作，等待当前 Execute、Pipeline 或 Transaction 完成，再把健康连接归还 owner。到期返回 `TimedOut`，保留 Session lease 和底层责任，不自动升级。
- Session 不支持 `wait_release=true`。物理连接由 `CoRedisCli` 或 `CoRedisPool` owner 持有，调用方需要物理回收凭据时在 owner 上使用同一期限的 `Close(wait_release=true)`。Session 的 `Released()` 只表示 lease 已结算。
- 关闭中的 Session 不允许 `Connect`、再次 `Acquire` 或恢复为 `Leased`。重复 Close 幂等，首个关闭原因固定。`Graceful` 可以由后续 `Immediate` 升级，不能反向恢复。
- Session 内当前执行协程调用等待型 Close 属于自等待，副作用前返回 `InvalidContext`。同一协程调用 Immediate 不等待当前操作，但操作终态仍由 owner 唯一结算。

`CoRedisCli` 继续只支持当前已冻结的 Immediate Close，不支持 `Graceful` 和 `wait_release`。`CoRedisPool` 保持现有 Immediate、`Graceful` 和 `wait_release` 能力。所有 Close 返回值只表达本次关闭动作或等待的结果，物理回收仍以 `Released()`、slot 责任归零和 Engine 宿主的 `Stopped` 观察为准。

## 兼容性

### 保持的消费面

- `IRedisCli` 不增加 `Execute`、`AcquireSession` 或连接借还方法，现有 typed 方法签名、参数校验、绝对 deadline、二进制安全和 `Close` 语义保持不变。
- `CoRedisCli::Create`、`CoRedisPool::Create`、`Connect`、`Close`、`IsClosed` 和现有 KV、TTL、Counter、Hash 方法继续可用。
- 现有普通池命令仍是一次借用、一次请求、按流状态归还或退役。Session 是新增的连接亲和能力，不改变普通命令的并发额度和排队策略。
- framework 继续消费现有 typed client。framework 的 Session 暴露、Pipeline/Transaction 业务封装和生命周期接缝需要独立跨仓决定，本 ADR 不改变 framework 头文件。

### 有意收敛的内部面

- 现有 `RawReply`、扁平数组元素和 hiredis reader 类型属于 Redis 私有实现。T2 以公共 `RespValue` 取代它们，外部代码不能依赖 `redis_detail`。
- `CoRedisPool::Borrow` 是当前实现和测试使用的 lease 细节。新公共连接亲和能力统一使用 `RedisSession`。不为 `Borrow` 保留 raw command、状态重置或跨线程转交的兼容承诺。
- 新增 `RedisSession` 不改变 `IRedisCli` 的虚函数集合，因此现有外部实现和 typed test double 不需要实现 Session 方法。
- 本仓不承诺旧二进制 ABI。公共头、vtable 或值类型发生变化时，库与消费者必须重新编译。

## 非目标

- 不把 raw command 加入普通 `IRedisCli` 或普通池借用。
- 不自动重试、重放或猜测未知结果，不实现幂等键、业务补偿或 Redis 命令语义分析。
- 不定义 Redis Cluster 路由、跨 slot 策略或多 key 自动拆分。
- 不在本 ADR 冻结 RESP3 协商、Push/Pub/Sub 路由、TLS transport、Sentinel 拓扑或 framework Session API。
- 不把 Pipeline 或 Transaction 扩展为跨 Session、跨连接或后台队列。
- 不把 Session `Released()`、池 `Close()` 或 Engine `Run` 返回任意一项单独解释为所有物理资源已经回收。
- 不允许未结束的 Transaction、订阅或 blocking command 返回普通 pool availability。
