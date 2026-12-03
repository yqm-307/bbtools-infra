# Redis 的 net 窄入口（已合入，默认关闭）

公共消费接口为 `<bbt/infra/redis/interface/IRedisCli.hpp>` 中的 `bbt::infra::redis::IRedisCli`；具体实现仍由 `<bbt/infra/redis/CoRedisCli.hpp>` 与 `<bbt/infra/redis/CoRedisPool.hpp>` 提供，CMake 目标均为 `bbt::infra_redis_net`。具体类的公共头与实现同目录置于 `bbt/infra/redis/`（对齐 `bbt/infra/net` 布局；原 include 路径与 namespace 不变），hiredis 编解码共享层在 `bbt/infra/redis/detail/`（模块私有，不公开）。固定大小连接池 `CoRedisPool` 的语义见[池](#池coredispool)一节。该独立入口经审查后由 [PR #95](https://github.com/yqm-307/bbtools-infra/pull/95) 合入，合并提交 `7401099b16741d67f88a64807dd086a3ea0996ae`；旧 `bbt::infra::CoRedisCli` / `bbt::infra_redis` 已移除，不保留转发。默认构建不启用新入口（`BBT_INFRA_REDIS_NET` 默认 OFF）。framework 仓的 `RedisNetResource`（`bbt/framework/RedisNetResource.hpp/.cc`）已消费本入口的 `CoRedisCli`，仅在 `BBT_INFRA_REDIS_NET=ON` 时构建；framework 的 `deps.lock` 固定的 infra 提交 `2588c170` 不是本工作区，framework 切换到本工作区实现属于跨仓工作，见[兼容性](#兼容性)。

## 当前状态

| 范围 | 状态 |
|---|---|
| PR #95 基线：单连接、有界池、KV/Hash、AUTH/SELECT（RESP2） | 已合入 |
| 物理 Session、原始 `Execute`、Pipeline、Transaction（[ADR 0025](../decisions/0025-redis-session-and-raw-execution.md)） | feat-redis 工作区实现，未提交、未合入、未独立审查 |
| 拥有型 RESP2 值、typed 错误结算、Session 上的 typed 数据族 | 同上 |
| RESP3 协商（`RedisHandshake::protocol`）、Push 路由、RESP3 Pub/Sub 订阅 | 同上；RESP3 协议契约尚无独立 ADR |
| TLS（`BBT_INFRA_REDIS_TLS=ON`，[ADR 0026](../decisions/0026-redis-tls-transport.md)） | 同上 |
| Sentinel 主节点发现（`PoolOptions::sentinel`，[ADR 0027](../decisions/0027-redis-sentinel-topology.md)） | 同上 |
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
- 类型化数据族（List、Set、Sorted Set、Bitmap、HyperLogLog、单流 Stream 读写与 XACK、SCAN 族、Script、Function）：返回形状由各方法固定；顶层 Redis 错误映射为远端错误类别，连接保留。
- `ExecutePipeline`（经 `RedisPipeline`）：整批编码后一次写出，按序读取回复；每项状态为 `Reply`、`Error`、`Writing`、`Unknown` 或 `NotStarted` 之一，不重放。
- `BeginTransaction`（经 `RedisTransaction`）：WATCH/MULTI/EXEC/DISCARD 期间独占该 Session；未完成的 WATCH/MULTI 在归还前退役连接。
- `NextPush`：RESP3 下读取 Push，单读者、无后台线程；Push 队列上限 64 帧、32 MiB（账面值），溢出退役连接。
- `Subscribe(topics)`（仅 RESP3，`&&` 转移 Session）：返回 `RedisSubscription`，提供 `NextPush`、`Execute` 与 `Unsubscribe`；`Unsubscribe` 等全部确认后才结算 Session，未确认清理的关闭退役连接，不自动重订阅。

`Released()` 只表示逻辑结算，不是物理回收证据，与[关闭与宿主收尾](#关闭与宿主收尾)一致。

## 构建和消费

只需既有 Boost 1.90、固定 coroutine 源码和决策 0003 对应的 hiredis 私有前缀。开启 TLS 另需 OpenSSL 3 显式前缀（`-DBBT_INFRA_REDIS_TLS=ON -DBBT_OPENSSL_PREFIX=<绝对路径>`，见 [ADR 0026](../decisions/0026-redis-tls-transport.md)）；默认关闭时 TLS 用例只注册 `redis.net.tls_unavailable`。`BBT_INFRA_REDIS_NET=ON` 选择新 net 与 Redis 的依赖闭包，不接入其它协议依赖；默认 HTTP 可经 `BBT_INFRA_HTTP_NET=OFF` 关闭。未提供 hiredis 前缀时明确配置失败，默认不开启这个目标。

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

hiredis 用于 RESP2 的 reader 与共享的 `bbt/infra/redis/detail/RedisDetail`；所锁定的 hiredis 把 RESP3 属性当作计数元素，因此 RESP3 使用自有增量解码器。公共头不含 hiredis 类型；TLS 不走 hiredis SSL，见 ADR 0026。实现放在编译单元中以隔离连接、锁和解析状态。

可运行示例是 [examples/redis_net/main.cc](../../examples/redis_net/main.cc)，执行 `ctest --test-dir <private-build> -R '^example_redis_net_consumer$' --output-on-failure`。运行前须提供允许写入测试 key 的自有 loopback Redis，通过 `BBT_REDIS_PORT` 注入端口（未设置默认 6379；设置值须为 1–65535 的十进制整数）；示例只写入强唯一 key，删除并用 EXISTS 读回确认。数据面新增的契约用例同样只认显式注入的 `BBT_REDIS_PORT`，缺失即拒跑（不回落 6379、不 skip），见[验证边界](#验证边界)。运行时只有一个 worker；Engine 的 Run 在自有 native 控制线程推进。

## 调用语义

`Create(engine, address)` 只装配，不拨号；空 Engine、无效地址或 Unix 地址返回 InvalidArgument。地址由 `net::Address::Ip` 注入，接受数值 IPv4/IPv6，不执行 DNS。Engine 必须由宿主以 `RuntimeProgress::Independent` 合法启动，且没有 RawHandler；不会替换或接管宿主 handler。

装配可携带连接级握手配置：`Create(engine, address, RedisHandshake)`。`RedisHandshake{username, password, database}` 中 username 为空时 AUTH 走单参数 legacy 形式，password 为空不发送 AUTH，database<0（默认 -1）不 SELECT，合法值 0..`kMaxDatabase`（1000000），越界在装配时返回 InvalidArgument；原两参重载保留，等价于不握手。握手发生在每次 `Connect` 成功建连后的同一活动位置、同一绝对 deadline 内，按 AUTH 再 SELECT 顺序各等待一次 +OK，不流水线、不缓存终态；`protocol=Resp3` 时在 AUTH 与 SELECT 之间插入 `HELLO 3`，回复须为含整数 `proto=3` 的 map，否则退役且不回退 RESP2；配置 TLS 时先完成 TLS 握手，再发送任何 Redis 命令。握手 I/O 使用发布锁内快照的本地连接句柄，挂起期间不读写共享成员，不与并发 `Close` 产生数据竞争；握手成功后以同一状态锁复查封口，`Close` 胜出时 `Connect` 不返回成功。任一步失败：`Connect` 返回映射后的错误（服务端拒绝为 RemoteError），连接退役，后续命令按「显式 Connect required」处理，client 仍可 `Close`；错误消息与 details 由服务端原文组成，不含密码。未配置握手（password 空且 database<0）时握手零动作，行为与原先完全一致。

`Connect` 与全部命令入口返回惰性操作：创建时持有共享状态和参数快照（包括 `string_view` 的内容），不接纳命令、不执行 I/O。调用方在受管协程内用 `bbt_co_await` 取得 `result<T>`；在协程域外使用 `bbt_co_await` 会抛 `std::logic_error`。调用方式：

```cpp
auto reply = bbt_co_await client->Get(key, options);
if (reply) {
    if (reply.value()) { Consume(*reply.value()); } // 缺失 key 为 nullopt
} else {
    Handle(reply.error());
}
```

key/value 二进制安全；拒绝空 key 和空 DEL 列表。PING 只接受 PONG，SET 只接受 OK（带 `SetOptions` 的重载另接受条件不满足的 nil，见下），EXISTS 只接受 0/1，DEL 返回非负数量。整条编码命令必须适合 Engine 的单次全量写容量，超限返回 Overloaded、零接纳；无分块发送、隐式流水线、后台队列或隐式重试；显式 Pipeline 只在 `RedisSession` 上。

新增数据面命令的调用语义与返回值含义：

- `Set(key, value, SetOptions, CallOptions) -> result<bool>`：`SetOptions.expire` 为可选过期，`std::chrono::milliseconds`，须 >0 且不超 `kMaxSetExpire`（365 天），线上以 PX 发送（EX 语义由毫秒表达）；`SetOptions::Condition` 取 `None`/`NX`/`XX`。写入成功 `ok(true)`；NX/XX 条件不满足（服务端 nil 回复）为 `ok(false)`，不是错误。expire 越界或空 key 在接纳前返回 InvalidArgument（零接纳，什么都不发）。既有 `Set(key, value, CallOptions) -> result<void>` 签名与行为不变。
- `Expire(key, ttl, CallOptions) -> result<bool>`：PEXPIRE。`ok(true)` 已设置过期；key 不存在 `ok(false)`；ttl≤0 InvalidArgument 零接纳。
- `Ttl(key, CallOptions) -> result<TtlResult>`：PTTL 映射为 `TtlResult::State` 三态——`KeyMissing`（key 不存在）/`NoExpiry`（存在但无过期）/`Expires`（`remaining` 为剩余毫秒，其余态不读）；服务端 -1/-2 魔数不进入公共 API。
- `Incr`/`Decr`/`IncrBy`/`DecrBy -> result<std::int64_t>`：返回服务端整数结果。非整数值或溢出时，完整 Redis 错误回复映射为 `RemoteError`，同一连接仍可继续 `Ping`/`Get`。
- Hash（key/field/value 二进制安全；空 key、空 field、`HDel` 空 fields 一律 InvalidArgument 零接纳）：`HSet` 返回 `ok(true)` 新建字段、`ok(false)` 覆盖已有字段；`HGet` 字段缺失或 key 不存在为 `ok(nullopt)`；`HDel` 返回实际删除数量；`HExists` 字段存在为 true；`HGetAll` 返回按服务端顺序排列、二进制安全的 field/value 对序列（`HashEntries`）。

对应回复接纳规则扩充：PEXPIRE 只接受 0/1；PTTL、INCR 族与 HSET 只接受整数；AUTH/SELECT 只接受 +OK。数组回复由共享解码层 `bbt/infra/redis/detail/` 解成拥有型、保序的递归 `RespValue`：深度上限 `detail::kMaxReplyDepth`（32，根为 0），非根节点上限 `detail::kMaxArrayElements`（65536），字节合计上限 `detail::kMaxArrayBytes`（16 MiB）；字节预算在复制每个负载前按剩余额度校验（checked-add，无回绕），空指针与 str/len 不一致同样拒绝。超限或不支持的形状按现有协议错误规则退役连接，已接纳命令为 OutcomeUnknown、cause 为 ProtocolError。RESP3 专有类型（Map、Set、Double、Boolean、Big Number、Verbatim String、Attribute、Push、Blob Error）只在 RESP3 连接上出现。HGETALL 在 Array 之外还要求元素数为偶数且不含 nil 元素（field/value 对契约），奇数或含 nil 的完整数组同样退役为 ProtocolError。当前只有 HGETALL 放行数组回复（RESP3 下同时放行 Map 形状，元素仍须为偶数个 Bulk/Status/Integer），其余命令收到数组仍按协议错误退役；LRANGE 等数组命令未开放入口。Session 上的 typed 数据族另行接收其形状，不改变 `IRedisCli` 的范围。

一个 client 只有一个活动位置，实际拨号的 `Connect` 和命令竞争该位置时立即返回 `Overloaded`。已健康连接上的 `Connect` 是例外：即使有命令在途，也幂等成功，不占活动位置、不触碰 reader；第二条争用中的命令仍返回 `Overloaded`。短锁保护接纳/封口/连接发布，不跨挂起。reader 由活动操作独占，Close 不抢先释放活动 reader。

## 错误与流同步

| 事实 | 结果与后续动作 |
|---|---|
| 非协程 / 未连接 / 已封口 | InvalidContext / RuntimeUnavailable / Closed，零提交 |
| `Engine::CoDial` 拒连 / deadline / 取消 | TransportError / TimedOut / Cancelled，不发布连接；失败不代表 fd 已回收 |
| Engine 不可用或有 RawHandler | RuntimeUnavailable，保留 net 原始错误码 |
| 编码后、调用 Write 前已过 deadline | TimedOut，零提交，已有连接仍可复用 |
| 写返回 n=0 且有错误（含已接纳后零发送即撤销） | 按原因 Closed、TimedOut、Cancelled、Overloaded 或 TransportError，不一概映射 Overloaded |
| 写返回 n>0，没有可信完整回复 | OutcomeUnknown，`details["cause"]` 保存物理错误类别，`backend_category/backend_code` 保留后端原因；不填 request_phase，不推断 Redis 未执行 |
| 完整 Redis ERROR | RemoteError，`domain_code` 为 WRONGTYPE 等首词，`backend_category="redis"`；连接继续同步 |
| 握手 AUTH/HELLO/SELECT 失败 | `Connect` 返回原样错误（服务端拒绝为 RemoteError，消息不含密码），连接退役；后续命令按「显式 Connect required」处理，client 仍可 Close |
| RESP3 `HELLO` 被拒或回复不含整数 `proto=3` | `Connect` 失败并退役连接，不回退 RESP2 |
| TLS 建连、握手、证书、身份或客户端认证失败 | `Connect` 返回固定阶段的错误（不含证书主题、路径、PEM、OpenSSL 错误栈或凭据）；候选连接关闭，不发送 AUTH/HELLO/SELECT，不降级为明文 |
| 分帧回复 | 同一绝对 deadline 循环读和 Feed/解析，空 reply 继续等待 |
| 解析/Feed 错误、不支持的回复或意外帧 | 退役连接并丢弃 reader；已接纳命令仍为 OutcomeUnknown，cause 为 ProtocolError 或 InternalError（hiredis OOM） |

未知结果或后端故障后，命令持续返回 TransportError，只有显式 Connect 才恢复；不会消费迟到回复或重发旧命令。收到完整 ERROR 后同一流仍可 Ping/Get。

## 池（CoRedisPool）

`CoRedisPool::Create(engine, address, {connections, max_waiters, handshake{}})` 只装配不联网；`connections` 固定池大小且大于零，`max_waiters=0` 表示池满立即返回 Overloaded、拒绝排队。`Connect(CallOptions)` 显式把全池建好才 Ready；部分失败回滚本次建连，不发布半就绪状态；已就绪且无坏 slot 时重复 Connect 幂等零动作；并发 Connect 竞争返回 Overloaded。`PoolOptions.handshake` 为可选连接级握手配置，语义与单连接一致，对池开的每条连接（含修复/重建）在其 `Connect` 内生效；握手失败按现有部分失败回滚归还预算，不泄漏连接，后续命令报 not connected，显式 `Connect` 可再修复；既有 `{connections, max_waiters}` 两元素花括号初始化继续可用（`PoolOptions` 已改为带构造函数的类型，见[兼容性](#兼容性)）。

每个命令（与单连接同签名，含 SET 选项重载、Expire/Ttl、INCR 族与 Hash 全部命令）内部借一条连接执行后 RAII 归还，业务无需手动 Acquire；借与命令执行共用同一绝对 deadline。池满时有界 FIFO 排队：归还方锁内 handoff 连接并 Notify 队首等待者；超时、协程取消与 Close 分别可区分（TimedOut/Cancelled/Closed），等待者不遗失；离场时已收到的 handoff 连接转交回池。

命令退出后按单连接实际流状态判断：传输/协议等破坏流的失败关闭该连接并退役归属 slot，坏流不回池；完整 RemoteError、参数错误及零接纳且流仍健康的失败正常归还；slot 由显式 `Connect` 重建（只建坏 slot），无自动重发命令或后台重连。`Close` 并发安全幂等不可重开：立即逻辑封口、唤醒全部等待者并关闭持有 client，不关共享 Engine，不假装物理排空；in-flight 命令按单连接语义保留 OutcomeUnknown。

Sentinel（工作区，未合入，[ADR 0027](../decisions/0027-redis-sentinel-topology.md)）：`PoolOptions::sentinel` 配置 Sentinel 地址列表（按声明顺序尝试）与 master 名。启用后每次显式 `Connect` 都先经 `SENTINEL get-master-addr-by-name` 重新发现 master，重复 `Connect` 也不再是零动作；数据槽只连接发现到的地址，构造参数 `address` 不作为数据连接目标。master 变化时，所有槽位的客户端（含在借的）被退役并关闭，之后由显式 `Connect` 重建。Sentinel 控制连接是按次创建的临时 client，不占数据槽，也不会由 `Acquire` 或 `AcquireSession` 返回。未实现后台监听、自动重连或命令重放。

## 关闭与宿主收尾

- 唯一关闭签名是接口的 `result<void> Close(const CloseOptions& options = {})`（单连接与池同签名，没有 `Close(Immediate)`/`Close(wait_release=true)` 形式的重载）。池：`Immediate` 封口、唤醒排队者并同步请求关闭池内全部连接（`_CloseConnections` 交换 `slots`，含在借 slot 的 client），但不 join 在途命令、不假称物理回归；`Graceful` 封口并拒绝排队者，等已借出连接全部归还后才关闭持有连接，到期只返回 `TimedOut` 并保留借出责任，不自动升级；后续或并发 Graceful 使用各自新的有限绝对期限继续等待，不覆盖首因；`wait_release=true` 在同一调用内以同一绝对期限继续等池槽与池自有 client 真实 `Released()`。
- 单连接 `CoRedisCli` 消费同一 `CloseOptions`，但只支持 `Immediate` 且不支持 `wait_release`：`Graceful`/`wait_release` 在副作用前返回 `InvalidArgument`。`Close()` 无参等价 `CloseOptions{}`（Immediate）；`_CloseConnection` 只做逻辑封口并请求已发布连接关闭，返回不证明 fd、在途拨号或命令任务已回收，物理事实仍由 `Released()` 与宿主排空证明。
- 借出连接的协程内调用 `Close`（Graceful 或 wait_release=true）是自等待，在副作用前返回 `InvalidContext`；首因固定，`Graceful → Immediate` 升级由任一次 Immediate（同一 `Close(CloseOptions)` 入口）触发。
- `IsClosed` 在池与单连接上都只表示逻辑封口；任何 `Close` 返回都不替代物理回收证据。

在途 Connect 可能继续到原 deadline/owner 完成；迟到成功在同一锁内复查封口，Close 已胜就请求回收局部连接并返回 Closed。库没有后台 owner 协程或捕获公开句柄的 net 回调。宿主须从提交时就登记所有 API 任务，注册失败也必须明确记为终态。

最终收尾由普通 native 宿主执行：停止接纳业务、Close 所有 client、整体 Engine Close(Immediate)、等待 Run 返回并 join，确认 Phase 是 Stopped 及检查错误；运行时继续推进直至全部登记任务完成、任务捕获与 client 释放，随后核对 fd/driver/未交付拨号等资源。Run 返回但仍 Closing 不构成排空；CountConnections==0 和 IsClosed 也不能单独证明完成。没有 coroutine Stop/restart。示例在所有局部业务资源收口后以 `_Exit` 结束进程寿命 runtime，不验证全局静态析构；测试统一复用 `tests/net/ProcessRuntimeTestMain.hpp` 的退出边界。

## 兼容性

- `IRedisCli`、`CoRedisCli` 与 `CoRedisPool` 的既有方法签名和工厂返回类型未变。默认协议仍为 RESP2；RESP3、TLS、Sentinel 只在显式配置时生效（`RedisHandshake::protocol`、`RedisHandshake::tls`、`PoolOptions::sentinel`）。
- API 变化（未合入）：`CoRedisPool::PoolOptions` 由聚合改为带构造函数的类型，`{connections, max_waiters}`、`{connections, max_waiters, handshake}`、`{connections, max_waiters, handshake, sentinel}` 可用；默认构造已删除，`PoolOptions{}` 与无参声明不再编译。
- 工作区改动相对 PR #95 基线的可见行为变化（未合入）：
  - 数组回复改为拥有型递归 `RespValue`（见上文「数组回复」）；HGETALL 的形状约束（偶数个 Bulk/Status/Integer 元素）与嵌套数组、奇数元素、nil 的 fail-close 与基线文档一致。
  - RESP2 下若读取缓冲中仍有未消费的数据，发送下一条命令前以 `ProtocolError` 拒绝；RESP3 下先排出缓冲中的 Push。
  - 物理 lease 只能经 `AcquireSession` 显式获得；普通池命令不借用被 Session 占用的 slot。
  - 启用 Sentinel 时，每次显式 `Connect` 都重新发现 master。
- framework 消费侧：`bbt/framework/RedisNetResource.hpp/.cc` 所用的 `Create(engine, address)`、`Connect`、`Ping`、`Get`、`Set(key, value, options)`、`Exists`、`Delete` 与 `Close` 在本工作区均存在且签名一致。在 `BBT_INFRA_REDIS_NET=ON`、coroutine pin `3ebcd96` 下，framework 的 `bbt_framework_redis_net_header_selfcheck` 与 `RedisNetResource.cc` 编译通过，`framework.component_resource`、`framework.resource_lifecycle` 与 `framework.resource_live_redis`（接 loopback Redis 8.0.5，覆盖 Connect/Ping/Get/Set/Exists/Delete）通过。framework 仓源码未修改。
- 跨仓（不在本仓验收范围）：framework 的 `deps.lock` 固定 infra `2588c170`、coroutine `d11679b3`，与本工作区基线 `4cc5540` 及 coroutine pin `3ebcd96`（`cmake/coroutine.sha`）不同。framework 切换到本工作区实现，须先在 framework 仓更新 pin 并跑其 CI；本次未做。

## 验证边界

### 当前注册与验收口径

- CMake 注册（`ctest -N -R '^redis\.net\.'`，`BBT_INFRA_REDIS_NET=ON`，Debug，本机配置）：`BBT_INFRA_REDIS_TLS=OFF` 时共 **70** 项，其中 `live` 28、`unit` 41、`integration` 1（`async_compile`）；`smoke` 3 项属于 `unit`。`BBT_INFRA_REDIS_TLS=ON` 时共 **84** 项，新增 15 项 `redis.net.tls_*`。`tls_live` 仅在宿主 PATH 同时有 `redis-server`、`redis-cli`、`python3` 时注册。
- `redis.net.sentinel_topology` 与 `redis.net.sentinel_discovery_failure` 无条件注册，运行时依赖宿主 `redis-server` 与 `redis-cli`；CI 宿主是否具备未核实。
- 工作区各切片的验收是本机运行结果（隔离回环、Redis 8.0.5 或受控对端），未在 CI 运行，未做全量回归，未经独立审查。
- 未验收：IPv6 端到端、其他平台、sanitizer、Cluster；Sentinel 的 `ERR unknown master name` 分支；TLS 的跨平台 OpenSSL 包来源。RESP3 协议层用例以受控对端为主；真实 Redis 覆盖见 `live` 标签用例（如 `redis.net.pubsub_live`、`redis.net.typed_family_live`、`redis.net.tls_live`）。

`tests/redis_net` 按注册计划维护稳定契约名称（原有九个之外，数据面增量新增九个，见下），另有分帧、断连、解析/Feed/意外帧/取消/超限回归及公开示例。真实 Redis 用例通过同步 hiredis helper 只对本次唯一 key 做 LPUSH，再用公开 Get 观察 WRONGTYPE，同流 Ping/Get 验证继续同步；同时验证二进制数据和 256 KiB 回复。受控 TCP 只补充分帧、断连和生命周期时序。

数据面增量在 [tests/redis_net/DataPlaneCases.hpp](../../tests/redis_net/DataPlaneCases.hpp) 新增九个契约用例（经 `Test_redis_net_contract.cc` 分发、CMakeLists.txt 注册）：`set_options_contract`（SET NX/XX/PX、nil→false、零接纳）、`expire_ttl_contract`（PEXPIRE/PTTL 三态、-1/-2 不泄漏）、`incr_family_contract`（INCR 族、非整数/溢出→RemoteError 且连接保留）、`hash_contract`（HSet/HGet/HDel/HExists/HGetAll 顺序与二进制、WRONGTYPE→RemoteError、空参零接纳）、`handshake_auth_select`（AUTH/SELECT 顺序、失败退役、错误不含密码、非法库号、CLIENT KILL 后重连重握手）、`pool_new_commands`（池镜像全部新命令）、`pool_handshake_auth`（PoolOptions.handshake 对每条连接含修复重建生效、握手失败归还预算）、`hgetall_protocol_faults`（受控 Peer：分帧、嵌套数组/元素数超限/单元素与累计字节超限/奇数元素/nil 元素/非数组→ProtocolError+退役+OutcomeUnknown）、`close_during_handshake`（AUTH 已到对端后 Close 胜出，Connect 不返回成功、后续命令 Closed）。真实后端用例一律要求显式注入 `BBT_REDIS_PORT` 指向自起无鉴权实例，缺失即拒跑（不回落 6379、不 skip）；鉴权用例复用同一实例，由管理连接现场创建本用例唯一 ACL 用户（pid+随机、临时密码、`~prefix*` 键域与所需命令授权），RAII 清理 DELUSER 并以 GETUSER 返回 nil 读回，CLIENT KILL 只按 CLIENT LIST 中归属本用例用户的连接 ID 定点执行；不改 default 用户密码、不 CONFIG SET requirepass、不动共享全局鉴权。单参数 AUTH 的线上编码（`{AUTH,password}` 与 `{AUTH,user,pass}` 两种形式）及 AUTH→SELECT 顺序由进程内受控 Peer 断言覆盖。

测试使用真实 `CoDial` 提交屏障、真实完整请求接收、被扣留的回复、owner 回收屏障、weak 句柄、reader 分配/释放计数、完整任务集、Run/Stopped、总 fd/socket 基线。每例有有限 watchdog，成功失败都清理自有 keys。原始日志、机器结果与本机绝对路径留在私有交接目录，不进入仓库。

PR #95 的本地独立验收限于 Linux/WSL、IPv4 RESP2：新 Redis 测试、公开示例及直接耦合 net 选集合计 25/25，通过且零跳过；仓外只链接公开目标的消费程序完成真实命令、清键读回和宿主排空。验证按进入目标阶段、触发事件、检查结果与资源收口构造，方法见[开发指南](development.md#测试要证明什么)。

历史口径（数据面增量，已被后续切片取代）：本机 redis-server 8.0.5（动态端口、显式 `BBT_REDIS_PORT`、单实例）下 `redis.net.*` + 示例全集 34/34 通过且零跳过（32 个契约/回归用例 + `example_redis_net_consumer` 公开示例 + async_compile），与基线 25/25 同口径无回退；鉴权覆盖另有自有 `--requirepass` 实例上的真实 AUTH+SELECT 冒烟（全部命令落目标库、清理后 dbsize 0）与错误密码 RemoteError 路径（错误文本不含密码），在私有交接目录、不入仓。CI 编排的历史只读核对：`redis-net` job 选择器 `-R '^redis\.net\.'` 覆盖全部注册名，compose 起无鉴权 `redis:7-alpine` 并注入 `BBT_REDIS_PORT`；当时 34 项可跑。当前注册集未在 CI 实跑。

PR #95 的 CI run 没有启用 `BBT_INFRA_REDIS_NET`。当前 workflow 已接入独立 `redis-net` job：`BBT_INFRA_REDIS_NET=ON` Debug 构建公开头自检、`Test_redis_net_contract`（含池用例）与 `redis_net_example`，经 `tests/redis-live/compose.yml` 起临时 Redis 容器（动态项目名/端口，`BBT_REDIS_PORT` 注入），`redis.net.*` 注册集与 JUnit 实跑集合必须精确一致且零跳过，示例跑真实命令冒烟，结束 `down -v` 清理本 job 独占容器；该 job 与 release/debug/network 一起进入 result 汇聚。现有 Redis live 临时容器机制的编排细节在对应 workflow 与 PR/Issue 验收评论维护（运行证据不入仓）。

连接级 AUTH/SELECT 握手已在真实服务端与受控 Peer 上验收（限明文 TCP、RESP2）。仍开放的限制与 CI 未覆盖项：单参数 AUTH 的真实服务端路径在 CI 只经受控 Peer 编码断言覆盖（CI 不改 default 用户全局鉴权，属有意的覆盖限制；如需真实单参 AUTH 的 CI 覆盖须另起 `--requirepass` 实例并接线，未决）；鉴权用例的定点 CLIENT KILL 仅按 user 过滤连接 ID，未用 TYPE normal/SKIPME no 范围选项；HGetAll 顺序断言沿用「管理连接同次 HGETALL 序列对拍」，不做跨连接顺序假设；`Ttl` 低于 -2 的负值分支与服务端 `databases` 上限精确值依赖实例配置，未断言；HDEL/HGETALL 之外的数组命令（LRANGE 等）未开放入口，遇数组仍按协议错误退役。本机验证用 redis 8.0.5，CI 用 `redis:7-alpine`，SELECT/ACL/PTTL/EX/PX/NX/XX 等相关语义两版一致。IPv6 端到端、Cluster、其他平台、sanitizer 尚未验收；TLS、RESP3、Sentinel 的本机验收见[验证边界](#验证边界)，未进入 CI；framework 消费侧见[兼容性](#兼容性)；readerCreate OOM 与真实同代 Engine driver unbind failure 未动态注入。旧 `net.request_close_write_readiness`（原 `net.b4_request_close_write_readiness`）偶发失败根因仍未知，拆分断言只改善归因能力；一次通过不宣称已根治。
