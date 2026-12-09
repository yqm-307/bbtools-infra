# Redis 的 net 窄入口（已合入，默认关闭）

公共消费接口为 `<bbt/infra/redis/interface/IRedisCli.hpp>` 中的 `bbt::infra::redis::IRedisCli`；具体实现仍由 `<bbt/infra/redis/CoRedisCli.hpp>` 与 `<bbt/infra/redis/CoRedisPool.hpp>` 提供，CMake 目标均为 `bbt::infra_redis_net`。具体类的公共头与实现同目录置于 `bbt/infra/redis/`（对齐 `bbt/infra/net` 布局；原 include 路径与 namespace 不变），hiredis 编解码共享层在 `bbt/infra/redis/detail/`（模块私有，不公开）。固定大小连接池 `CoRedisPool` 的语义见[池](#池coredispool)一节。该独立入口经审查后由 [PR #95](https://github.com/yqm-307/bbtools-infra/pull/95) 合入，合并提交 `7401099b16741d67f88a64807dd086a3ea0996ae`；旧 `bbt::infra::CoRedisCli` / `bbt::infra_redis` 已移除，不保留转发。默认构建不启用新入口（`BBT_INFRA_REDIS_NET` 默认 OFF）。framework 仓的 `RedisNetResource`（`bbt/framework/RedisNetResource.hpp/.cc`）已消费本入口的 `CoRedisCli`，仅在 `BBT_INFRA_REDIS_NET=ON` 时构建；framework 的 `deps.lock` 固定的 infra 提交 `2588c170` 不是本工作区，framework 切换到本工作区实现属于跨仓工作，见[兼容性](#兼容性)。

## 当前状态

| 范围 | 状态 |
|---|---|
| PR #95 基线：单连接、有界池、KV/Hash、AUTH/SELECT（RESP2） | 已合入 |
| 物理 Session、原始 `Execute`、Pipeline、Transaction（[ADR 0027](../decisions/0027-redis-session-and-raw-execution.md)） | feat-redis 工作区实现，未合入 |
| 拥有型 RESP2 值、typed 错误结算、Session 上的 typed 数据族 | 同上 |
| RESP3 协商（`RedisHandshake::protocol`）、Push 路由、RESP3 Pub/Sub 订阅 | 同上；RESP3 协议契约尚无独立 ADR |
| TLS（`net::TlsSource`，[ADR 0028](../decisions/0028-redis-tls-transport.md)） | 同上 |
| Sentinel 主节点发现（`PoolOptions::sentinel`，[ADR 0029](../decisions/0029-redis-sentinel-topology.md)） | 同上 |
| Cluster、RESP2 Pub/Sub、模式/分片订阅、后台回调 | 未实现 |

「未提交」指改动尚未进入提交历史；本表不代表 CI 或远端结果。

## 公共客户端接口

业务可只包含 `<bbt/infra/redis/interface/IRedisCli.hpp>` 并持有 `IRedisCli&` 或 `std::shared_ptr<IRedisCli>`。`CoRedisCli` 与 `CoRedisPool` 直接实现该接口，工厂和配置保留在具体类；切换实现只改装配，不改业务命令调用。命令值类型定义在 `RedisTypes.hpp`，旧的 `CoRedisCli.hpp` 包含方式仍可用。

```cpp
// 由装配方传入 CoRedisCli 或 CoRedisPool；options 仍携带绝对 deadline。
bbt_co_async(result<std::optional<std::string>>)
LoadValue(redis::IRedisCli& client, std::string_view key, const CallOptions& options)
{
    return client.Get(key, options);
}
```

接口包括现有命令与 Connect/Close/IsClosed，不暴露 Engine 或池借还，不增加自动重试。`IRedisCli` 的签名不因工作区改动变化；物理连接相关能力只在 `RedisSession` 上（`CoRedisCli::AcquireSession`、`CoRedisPool::AcquireSession`，见下节）。单连接和池仍有不同的并发额度及排队策略；Close 只表示逻辑封口。引入虚接口后须重新编译库和消费者，不兼容旧二进制对象布局。当前没有 CoRedisCluster 实现，集群特有的多 key/路由语义须单独裁定，不能凭统一接口宣称支持；职责与演进边界见 [Redis 客户端公共接口](../decisions/0021-redis-client-interface.md)。

## 物理 Session 与原始执行

`AcquireSession` 返回 move-only 的 `RedisSession`，独占一条物理连接，直到 Session 释放、连接退役或 owner 关闭；池 Session 占用一个 slot，普通池命令不借用它。Session 提供：

- `Execute(args, options) -> result<RespValue>`：原始命令，参数二进制安全；Redis 错误回复作为 `RespValue` 的 Error 值返回，连接继续可用。
- 类型化数据族（List、Set、Sorted Set、Bitmap、HyperLogLog、单流 Stream 读写与 XACK、SCAN 族、Script、Function）按命令映射合法 RESP2/RESP3 回复。例如 `SMEMBERS` 接受 Set，`ZSCORE` 接受 Double，`ZRANGE WITHSCORES` 接受成员与分数成对的数组，`XREAD`/`XREADGROUP` 接受单流 Map。类型化投影忽略回复及其元素的 Attribute 元数据，返回 `RespValue` 的成功回复保留 Attribute。顶层 Redis 错误映射为 `RemoteError`。
- `BeginPipeline`（返回 `RedisPipeline`）在消费惰性 `Execute` 时封口并取走整批，写前检查和编码，再一次写出并按序读取回复。每项的 `Reply`、`Error`、`Writing`、`Unknown` 或 `NotStarted` 及 `transferred_bytes` 按本项编码范围结算。整体 `terminal_error` 记录批次累计字节数。Pipeline 的 `Close` 仅支持非等待 Immediate，丢弃尚未接纳的批次，已接纳操作由 Session 结算。
- `BeginTransaction`（经 `RedisTransaction`）：WATCH/MULTI/EXEC/DISCARD 期间独占该 Session；未完成的 WATCH/MULTI 在归还前退役连接。
- `NextPush`：RESP3 下读取 Push，单读者、无后台线程；Push 队列上限 64 帧、32 MiB（账面值），溢出退役连接。
- `Subscribe(topics)`（仅 RESP3，`&&` 转移 Session）：返回 `RedisSubscription`，提供 `NextPush`、`Execute` 与 `Unsubscribe`；`Unsubscribe` 等全部确认后才结算 Session，未确认清理的关闭退役连接，不自动重订阅。

`Released()` 只表示逻辑结算，不是物理回收证据，与[关闭与宿主收尾](#关闭与宿主收尾)一致。

普通一问一答入口在写前以 `InvalidArgument` 拒绝可能破坏请求与回复对应关系的命令，包括 `MONITOR`、`CLIENT REPLY`、订阅控制、复制流及切换 RESP 版本的 `HELLO`。Pipeline 中任一命令触发该限制时，整批零写入。订阅控制由专用订阅入口负责。

池 Session 发出可能改变身份、库号或其他连接级状态的命令后，归还时退役该槽，包括通过 Pipeline 或 Transaction 发出的命令。典型命令有 `AUTH`、`SELECT`、携带选项的同版本 `HELLO`、RESP2 `RESET` 与 `CLIENT TRACKING`。这项保护按实际写出判定，`QUEUED` 或远端错误不会清除退役标记。显式 `CoRedisPool::Connect` 重建槽位，并重新应用连接级握手。

## 构建和消费

需要 Boost 1.90、coroutine 源码、hiredis 私有前缀和 net 所需的 OpenSSL（CMake 下限 1.1.1）。`BBT_INFRA_REDIS_NET=ON` 选择 net 与 Redis 的依赖闭包，不接入其它协议依赖；默认 HTTP 可经 `BBT_INFRA_HTTP_NET=OFF` 关闭。Redis 不再维护独立的 TLS 构建选项或 OpenSSL 前缀，TLS 由宿主装配时显式选择。未提供 hiredis 前缀时配置失败，默认不开启 Redis 目标。

```bash
cmake -S . -B <private-build> \
  -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_COMPILER_LAUNCHER=ccache \
  -DBBT_INFRA_REDIS_NET=ON \
  -DBBT_COROUTINE_SOURCE_DIR=<coroutine-source-at-cmake/coroutine.sha> \
  -DBBT_HIREDIS_PREFIX=<hiredis-private-prefix> -DBUILD_TESTING=ON
cmake --build <private-build> --target Test_redis_net_contract redis_net_example \
  bbt_infra_redis_net_header_selfcheck --parallel 2  # target 定义在 bbt/infra/redis/CMakeLists.txt
ctest --test-dir <private-build> -j1 -R '^redis\.net\.' --output-on-failure
```

父工程可显式设置上述选项并 `add_subdirectory(<infra-source> <private-binary-dir>)`，业务目标只需：

```cmake
target_link_libraries(my_app PRIVATE bbt::infra_redis_net)
```

hiredis 用于 RESP2 reader 和命令编码；锁定版本不能正确解析 RESP3 属性，因此 RESP3 使用自有增量解码器。公共头不含 hiredis 类型，TLS 不走 hiredis SSL。

可运行示例是 [examples/redis_net/main.cc](../../examples/redis_net/main.cc)，执行 `ctest --test-dir <private-build> -R '^example_redis_net_consumer$' --output-on-failure`。运行前须提供允许写入测试 key 的自有 loopback Redis，通过 `BBT_REDIS_PORT` 注入端口（未设置默认 6379；设置值须为 1–65535 的十进制整数）；示例只写入强唯一 key，删除并用 EXISTS 读回确认。数据面新增的契约用例同样只认显式注入的 `BBT_REDIS_PORT`，缺失即拒跑（不回落 6379、不 skip），见[验证边界](#验证边界)。运行时只有一个 worker；Engine 的 Run 在自有 native 控制线程推进。

## 调用语义

`Create(source, address)` 只装配，不拨号；空 `ISource`、无效地址或 Unix 地址返回 InvalidArgument。单连接和池都由宿主注入 `std::shared_ptr<net::ISource>`；TCP 装配使用 `net::TcpClient`，其 Engine 由宿主以 `RuntimeProgress::Independent` 启动且不得带 RawHandler。Redis 通过角色交付的 `IConnection` 读写、关闭并观察物理回收，不接管宿主 handler。地址由 `net::Address::Ip` 注入，接受数值 IPv4/IPv6，不执行 DNS。参见 [TCP 连接角色层](../architecture/tcp-role-layer.md)。

`Create(source, address, RedisHandshake)` 可配置 Redis 握手。`password` 为空时不发 AUTH；`username` 为空时用单参数 AUTH。`database` 为 -1 时不发 SELECT，其他合法值为 0..`kMaxDatabase`（1000000）。每次物理建连后按 AUTH、`HELLO 3`（仅 `protocol=Resp3`）、SELECT 顺序进行，共用同一绝对 deadline；AUTH 和 SELECT 要求 `+OK`，`HELLO 3` 要求包含整数 `proto=3` 的 map，不回退 RESP2。任一步失败均不发布可用连接，服务端握手拒绝不回显原文。并发 `Close` 胜出时 `Connect` 不返回成功。

使用 TLS 时可直接注入 [`net::TlsSource`](tls-net.md)，或给普通 TCP source 配置 `RedisHandshake::tls`，由 Redis 装配同一个 TLS 角色实现。两种方式不要同时使用。TLS 验证完成后才发送 Redis 握手，不回退明文。

由 `RedisHandshake::tls` 提供的本地 TLS 配置无效时，`Connect` 在拨号前返回 `InvalidArgument`（`NotStarted`）；直接注入的来源保留其自身错误契约。

`Connect` 与全部命令入口返回惰性操作：创建时持有共享状态和参数快照（包括 `string_view` 的内容），不接纳命令、不执行 I/O。调用方在受管协程内用 `bbt_co_await` 取得 `result<T>`；在协程域外使用 `bbt_co_await` 会抛 `std::logic_error`。调用方式：

```cpp
auto reply = bbt_co_await client->Get(key, options);
if (reply) {
    if (reply.value()) { Consume(*reply.value()); } // 缺失 key 为 nullopt
} else {
    Handle(reply.error());
}
```

key/value 二进制安全；拒绝空 key 和空 DEL 列表。PING 只接受 PONG，SET 只接受 OK（带 `SetOptions` 的重载另接受条件不满足的 nil，见下），EXISTS 只接受 0/1，DEL 返回非负数量。普通 TCP 的编码命令须适合单次全量写容量，超限返回 Overloaded、零接纳；TLS 可在角色层拆成多条记录。Redis 不做隐式流水线或重试；显式 Pipeline 只在 `RedisSession` 上。

新增数据面命令的调用语义与返回值含义：

- `Set(key, value, SetOptions, CallOptions) -> result<bool>`：`SetOptions.expire` 为可选过期，`std::chrono::milliseconds`，须 >0 且不超 `kMaxSetExpire`（365 天），线上以 PX 发送（EX 语义由毫秒表达）；`SetOptions::Condition` 取 `None`/`NX`/`XX`。写入成功 `ok(true)`；NX/XX 条件不满足（服务端 nil 回复）为 `ok(false)`，不是错误。expire 越界或空 key 在接纳前返回 InvalidArgument（零接纳，什么都不发）。既有 `Set(key, value, CallOptions) -> result<void>` 签名与行为不变。
- `Expire(key, ttl, CallOptions) -> result<bool>`：PEXPIRE。`ok(true)` 已设置过期；key 不存在 `ok(false)`；ttl≤0 InvalidArgument 零接纳。
- `Ttl(key, CallOptions) -> result<TtlResult>`：PTTL 映射为 `TtlResult::State` 三态——`KeyMissing`（key 不存在）/`NoExpiry`（存在但无过期）/`Expires`（`remaining` 为剩余毫秒，其余态不读）；服务端 -1/-2 魔数不进入公共 API。
- `Incr`/`Decr`/`IncrBy`/`DecrBy -> result<std::int64_t>`：返回服务端整数结果。非整数值或溢出时，完整 Redis 错误回复映射为 `RemoteError`，同一连接仍可继续 `Ping`/`Get`。
- Hash（key/field/value 二进制安全；空 key、空 field、`HDel` 空 fields 一律 InvalidArgument 零接纳）：`HSet` 返回 `ok(true)` 新建字段、`ok(false)` 覆盖已有字段；`HGet` 字段缺失或 key 不存在为 `ok(nullopt)`；`HDel` 返回实际删除数量；`HExists` 字段存在为 true；`HGetAll` 返回按服务端顺序排列、二进制安全的 field/value 对序列（`HashEntries`）。

PEXPIRE 只接受 0/1，PTTL、INCR 族与 HSET 只接受整数，握手 AUTH/SELECT 只接受 +OK。共享解码层 `bbt/infra/redis/detail/` 生成拥有型、保序的递归 `RespValue`。深度上限为 `kMaxReplyDepth`（32，根为 0），非根节点上限为 `kMaxArrayElements`（65536），字节合计上限为 `kMaxArrayBytes`（16 MiB）。解码器在复制前校验字节预算，并拒绝空元素指针或 str/len 不一致的回复。`IRedisCli` 的 HGETALL 接受 Array 或 RESP3 Map，两者都要求偶数个 Bulk/Status/Integer 元素。Session 的其他类型化命令各自校验回复形状。

一个 client 只有一个活动位置，实际拨号的 `Connect` 和命令竞争该位置时立即返回 `Overloaded`。已健康连接上的 `Connect` 是例外：即使有命令在途，也幂等成功，不占活动位置、不触碰 reader；第二条争用中的命令仍返回 `Overloaded`。短锁保护接纳/封口/连接发布，不跨挂起。reader 由活动操作独占，Close 不抢先释放活动 reader。

## 错误与流同步

| 事实 | 结果与后续动作 |
|---|---|
| 非协程 / 未连接 / 已封口 | InvalidContext / RuntimeUnavailable / Closed，零提交 |
| `ISource::Connect` 拒连 / deadline / 已接纳后的取消 | TransportError / TimedOut / Cancelled，不发布连接；失败不代表 fd 已回收 |
| TCP 出站域不可用、提交前取消或 Engine 带 RawHandler | RuntimeUnavailable，保留 net 原始错误码 |
| 编码后、调用 Write 前已过 deadline | TimedOut，零提交，已有连接仍可复用 |
| 写返回 n=0 且有错误（含已接纳后零发送即撤销） | 按原因 Closed、TimedOut、Cancelled、Overloaded 或 TransportError，不一概映射 Overloaded |
| 部分写入 | `Writing`，保留实际前缀和底层错误，退役该流 |
| 请求已完整写出，因等待或传输失败没有可信回复 | `RequestCommitted` + `OutcomeUnknown`，`details["cause"]` 保存原因类别，保留后端错误码，不推断 Redis 未执行 |
| 完整 Redis ERROR | RemoteError，`domain_code` 为 WRONGTYPE 等首词，`backend_category="redis"`；连接继续同步 |
| 握手 AUTH/HELLO/SELECT 失败 | 保留请求阶段；服务端拒绝为 `RemoteError`，不回显服务端原文。连接退役，须显式 `Connect`，client 仍可 `Close` |
| RESP3 `HELLO` 被拒或回复不含整数 `proto=3` | `Connect` 失败并退役连接，不回退 RESP2 |
| TLS 建连、握手、证书、身份或客户端认证失败 | `Connect` 返回固定阶段的错误（不含证书主题、路径、PEM、OpenSSL 错误栈或凭据）；候选连接关闭，不发送 AUTH/HELLO/SELECT，不降级为明文 |
| 分帧回复 | 同一绝对 deadline 循环读和 Feed/解析，空 reply 继续等待 |
| RESP 帧畸形、超出预算或出现意外帧 | `ProtocolError`，保留实际请求阶段并退役连接。hiredis OOM 按内部错误结算 |
| 完整 RESP 回复与类型化命令的形状不符 | `ReplyTerminal` + `ProtocolError`，退役连接 |

未知结果或后端故障后，命令持续返回 TransportError，只有显式 Connect 才恢复；不会消费迟到回复或重发旧命令。收到完整 ERROR 后同一流仍可 Ping/Get。

## 池（CoRedisPool）

`CoRedisPool::Create(source, address, {connections, max_waiters, handshake})` 只装配；`connections` 是固定数据槽数，须大于零；`max_waiters=0` 时无空槽即拒绝排队。显式 `Connect` 把所有目标槽建好后才发布，部分失败关闭本次新建客户端；并发 `Connect` 返回 Overloaded，无坏槽且未配置 Sentinel 时重复调用幂等。每个数据槽（含修复、重建）使用 `PoolOptions::handshake`。同一槽的新拨号须等前一次未交付拨号或旧 fd 物理回收，且沿用 `Connect` 的绝对 deadline。`PoolOptions` 保持聚合类型，支持 `{}`、`{connections}`、`{connections, max_waiters}` 及默认构造后赋值。

每个命令（与单连接同签名，含 SET 选项重载、Expire/Ttl、INCR 族与 Hash 全部命令）内部借一条连接执行后 RAII 归还，业务无需手动 Acquire；借与命令执行共用同一绝对 deadline。池满时有界 FIFO 排队：归还方锁内 handoff 连接并 Notify 队首等待者；超时、协程取消与 Close 分别可区分（TimedOut/Cancelled/Closed），等待者不遗失；离场时已收到的 handoff 连接转交回池。

命令退出后按单连接实际流状态判断：传输/协议等破坏流的失败关闭该连接并退役归属 slot，坏流不回池；完整 RemoteError、参数错误及零接纳且流仍健康的失败正常归还；slot 由显式 `Connect` 重建（只建坏 slot），无自动重发命令或后台重连。`Close` 并发安全幂等不可重开：立即逻辑封口、唤醒全部等待者并关闭持有 client，不关 source 背后的共享网络执行域，不假装物理排空；in-flight 命令按单连接语义保留 OutcomeUnknown。

Sentinel（[ADR 0029](../decisions/0029-redis-sentinel-topology.md)）：`PoolOptions::sentinel` 配置按顺序尝试的地址列表、master 名和独立握手配置。每次显式 `Connect` 先经 `SENTINEL get-master-addr-by-name` 重新发现数据地址；master 变化时关闭所有旧槽（含在借槽），重建完整后才发布新 generation。控制 client 不参与借用，最多单独占用一个物理额度。数据与控制面需要不同 TLS 身份或一侧为明文时，注入普通 TCP source，分别设置各自的 `RedisHandshake::tls`。不后台监听、自动重连或重放命令。

## 关闭与宿主收尾

- 唯一关闭签名是接口的 `result<void> Close(const CloseOptions& options = {})`（单连接与池同签名，没有 `Close(Immediate)`/`Close(wait_release=true)` 形式的重载）。池：`Immediate` 封口、唤醒排队者并同步请求关闭池内全部连接（`_CloseConnections` 交换 `slots`，含在借 slot 的 client），但不 join 在途命令、不假称物理回归；`Graceful` 封口并拒绝排队者，等已借出连接全部归还后才关闭持有连接，到期只返回 `TimedOut` 并保留借出责任，不自动升级；后续或并发 Graceful 使用各自新的有限绝对期限继续等待，不覆盖首因；`wait_release=true` 在同一调用内以同一绝对期限继续等池槽与池自有 client 真实 `Released()`。
- 单连接 `CoRedisCli` 消费同一 `CloseOptions`，但只支持 `Immediate` 且不支持 `wait_release`：`Graceful`/`wait_release` 在副作用前返回 `InvalidArgument`。`Close()` 无参等价 `CloseOptions{}`（Immediate）；`_CloseConnection` 只做逻辑封口并请求已发布连接关闭，返回不证明 fd、在途拨号或命令任务已回收，物理事实仍由 `Released()` 与宿主排空证明。
- 借出连接的协程内调用 `Close`（Graceful 或 wait_release=true）是自等待，在副作用前返回 `InvalidContext`；首因固定，`Graceful → Immediate` 升级由任一次 Immediate（同一 `Close(CloseOptions)` 入口）触发。
- `IsClosed` 在池与单连接上都只表示逻辑封口；任何 `Close` 返回都不替代物理回收证据。

单连接和池均要求来源实现 `IPhysicalDialSource`，不支持时在拨号前返回映射后的 `operation_not_supported`。未交付的失败拨号由 net owner 持有预留至实际回收；交付后 Redis 先记下 `IConnection`，再归还预留，并通过 `IsReleased()` 确认回收。同一额度不会因逻辑关闭提前复用。关闭可中断已拿到 TCP transport 的 TLS 握手；尚未交付的 TCP 拨号可能继续到原 deadline 或 owner 完成，迟到连接由封口检查关闭。库没有后台 owner 协程；宿主须登记并排空所有 API 任务。

最终收尾由普通 native 宿主执行：停止接纳业务、Close 所有 client、整体 Engine Close(Immediate)、等待 Run 返回并 join，确认 Phase 是 Stopped 及检查错误；运行时继续推进直至全部登记任务完成、任务捕获与 client 释放，随后核对 fd/driver/未交付拨号等资源。Run 返回但仍 Closing 不构成排空；CountConnections==0 和 IsClosed 也不能单独证明完成。没有 coroutine Stop/restart。示例在所有局部业务资源收口后以 `_Exit` 结束进程寿命 runtime，不验证全局静态析构；测试统一复用 `tests/net/ProcessRuntimeTestMain.hpp` 的退出边界。

## 兼容性

- `IRedisCli` 命令签名与工厂返回类型不变；两个具体工厂的首参改为 `std::shared_ptr<net::ISource>`。默认协议仍为 RESP2；RESP3、TLS、Sentinel 只在显式配置时启用。
- `CoRedisPool::PoolOptions` 保持聚合类型：`PoolOptions{}`、`PoolOptions{n}` 和先声明再赋值均可用。可选的 `sentinel` 追加在 `handshake` 之后，不改变原有字段顺序。默认连接数为 0，调用 `Create` 前须设为正数。
- 工作区改动相对 PR #95 基线的可见行为变化（未合入）：
  - 数组回复改为拥有型递归 `RespValue`（见上文「数组回复」）；HGETALL 的形状约束（偶数个 Bulk/Status/Integer 元素）与嵌套数组、奇数元素、nil 的 fail-close 与基线文档一致。
  - RESP2 下若读取缓冲中仍有未消费的数据，发送下一条命令前以 `ProtocolError` 拒绝；RESP3 下先排出缓冲中的 Push。
  - 物理 lease 只能经 `AcquireSession` 显式获得；普通池命令不借用被 Session 占用的 slot。
  - 启用 Sentinel 时，每次显式 `Connect` 都重新发现 master。
- 跨仓消费者使用旧 `Create(engine, address)` 时，切换本版本须先装配 `net::TcpClient` 并传入工厂；framework 的迁移和验证不在本仓范围。

## 验证边界

### 当前注册与验收口径

- 以 `ctest --test-dir <private-build> -N -R '^redis\.net\.'` 查看当前配置的注册集；真实 Redis 与 Sentinel 用例仍须按测试夹具要求提供本地工具或隔离服务。
- `redis.net.sentinel_topology` 与 `redis.net.sentinel_discovery_failure` 无条件注册，运行时依赖宿主 `redis-server` 与 `redis-cli`；CI 宿主是否具备未核实。
- 工作区各切片的验收是本机运行结果（隔离回环、Redis 8.0.5 或受控对端），未在 CI 运行，未做全量回归，未经独立审查。
- 未验收：IPv6 端到端、其他平台、sanitizer、Cluster；Sentinel 的 `ERR unknown master name` 分支；TLS 的跨平台 OpenSSL 包来源。RESP3 协议层用例以受控对端为主；真实 Redis 覆盖见 `live` 标签用例（如 `redis.net.pubsub_live`、`redis.net.typed_family_live`、`redis.net.tls_live`）。

`tests/redis_net` 按注册计划维护稳定契约名称（原有九个之外，数据面增量新增九个，见下），另有分帧、断连、解析/Feed/意外帧/取消/超限回归及公开示例。真实 Redis 用例通过同步 hiredis helper 只对本次唯一 key 做 LPUSH，再用公开 Get 观察 WRONGTYPE，同流 Ping/Get 验证继续同步；同时验证二进制数据和 256 KiB 回复。受控 TCP 只补充分帧、断连和生命周期时序。

数据面增量在 [tests/redis_net/DataPlaneCases.hpp](../../tests/redis_net/DataPlaneCases.hpp) 新增九个契约用例（经 `Test_redis_net_contract.cc` 分发、CMakeLists.txt 注册）：`set_options_contract`（SET NX/XX/PX、nil→false、零接纳）、`expire_ttl_contract`（PEXPIRE/PTTL 三态、-1/-2 不泄漏）、`incr_family_contract`（INCR 族、非整数/溢出→RemoteError 且连接保留）、`hash_contract`（HSet/HGet/HDel/HExists/HGetAll 顺序与二进制、WRONGTYPE→RemoteError、空参零接纳）、`handshake_auth_select`（AUTH/SELECT 顺序、失败退役、错误不含密码、非法库号、CLIENT KILL 后重连重握手）、`pool_new_commands`（池镜像全部新命令）、`pool_handshake_auth`（PoolOptions.handshake 对每条连接含修复重建生效、握手失败归还预算）、`hgetall_protocol_faults`（受控 Peer：分帧、嵌套数组/元素数超限/单元素与累计字节超限/奇数元素/nil 元素/非数组→ProtocolError 并退役连接）、`close_during_handshake`（AUTH 已到对端后 Close 胜出，Connect 不返回成功、后续命令 Closed）。真实后端用例一律要求显式注入 `BBT_REDIS_PORT` 指向自起无鉴权实例，缺失即拒跑（不回落 6379、不 skip）；鉴权用例复用同一实例，由管理连接现场创建本用例唯一 ACL 用户（pid+随机、临时密码、`~prefix*` 键域与所需命令授权），RAII 清理 DELUSER 并以 GETUSER 返回 nil 读回，CLIENT KILL 只按 CLIENT LIST 中归属本用例用户的连接 ID 定点执行；不改 default 用户密码、不 CONFIG SET requirepass、不动共享全局鉴权。单参数 AUTH 的线上编码（`{AUTH,password}` 与 `{AUTH,user,pass}` 两种形式）及 AUTH→SELECT 顺序由进程内受控 Peer 断言覆盖。

测试使用真实出站连接提交屏障、真实完整请求接收、被扣留的回复、owner 回收屏障、weak 句柄、reader 分配/释放计数、完整任务集、Run/Stopped、总 fd/socket 基线。每例有有限 watchdog，成功失败都清理自有 keys。原始日志、机器结果与本机绝对路径留在私有交接目录，不进入仓库。

PR #95 的本地独立验收限于 Linux/WSL、IPv4 RESP2：新 Redis 测试、公开示例及直接耦合 net 选集合计 25/25，通过且零跳过；仓外只链接公开目标的消费程序完成真实命令、清键读回和宿主排空。验证按进入目标阶段、触发事件、检查结果与资源收口构造，方法见[开发指南](development.md#测试要证明什么)。

历史口径（数据面增量，已被后续切片取代）：本机 redis-server 8.0.5（动态端口、显式 `BBT_REDIS_PORT`、单实例）下 `redis.net.*` + 示例全集 34/34 通过且零跳过（32 个契约/回归用例 + `example_redis_net_consumer` 公开示例 + async_compile），与基线 25/25 同口径无回退；鉴权覆盖另有自有 `--requirepass` 实例上的真实 AUTH+SELECT 冒烟（全部命令落目标库、清理后 dbsize 0）与错误密码 RemoteError 路径（错误文本不含密码），在私有交接目录、不入仓。CI 编排的历史只读核对：`redis-net` job 选择器 `-R '^redis\.net\.'` 覆盖全部注册名，compose 起无鉴权 `redis:7-alpine` 并注入 `BBT_REDIS_PORT`；当时 34 项可跑。当前注册集未在 CI 实跑。

PR #95 的 CI run 没有启用 `BBT_INFRA_REDIS_NET`。当前 workflow 已接入独立 `redis-net` job：`BBT_INFRA_REDIS_NET=ON` Debug 构建公开头自检、`Test_redis_net_contract`（含池用例）与 `redis_net_example`，经 `tests/redis-live/compose.yml` 起临时 Redis 容器（动态项目名/端口，`BBT_REDIS_PORT` 注入），`redis.net.*` 注册集与 JUnit 实跑集合必须精确一致且零跳过，示例跑真实命令冒烟，结束 `down -v` 清理本 job 独占容器；该 job 与 release/debug/network 一起进入 result 汇聚。现有 Redis live 临时容器机制的编排细节在对应 workflow 与 PR/Issue 验收评论维护（运行证据不入仓）。

连接级 AUTH/SELECT 握手已在真实服务端与受控 Peer 上验收（限明文 TCP、RESP2）。仍开放的限制与 CI 未覆盖项：单参数 AUTH 的真实服务端路径在 CI 只经受控 Peer 编码断言覆盖（CI 不改 default 用户全局鉴权，属有意的覆盖限制；如需真实单参 AUTH 的 CI 覆盖须另起 `--requirepass` 实例并接线，未决）；鉴权用例的定点 CLIENT KILL 仅按 user 过滤连接 ID，未用 TYPE normal/SKIPME no 范围选项；HGetAll 顺序断言沿用「管理连接同次 HGETALL 序列对拍」，不做跨连接顺序假设；`Ttl` 低于 -2 的负值分支与服务端 `databases` 上限精确值依赖实例配置，未断言；HDEL/HGETALL 之外的数组命令（LRANGE 等）未开放入口，遇数组仍按协议错误退役。本机验证用 redis 8.0.5，CI 用 `redis:7-alpine`，SELECT/ACL/PTTL/EX/PX/NX/XX 等相关语义两版一致。IPv6 端到端、Cluster、其他平台、sanitizer 尚未验收；TLS、RESP3、Sentinel 的本机验收见[验证边界](#验证边界)，未进入 CI；framework 消费侧见[兼容性](#兼容性)；readerCreate OOM 与真实同代 Engine driver unbind failure 未动态注入。旧 `net.request_close_write_readiness`（原 `net.b4_request_close_write_readiness`）偶发失败根因仍未知，拆分断言只改善归因能力；一次通过不宣称已根治。
