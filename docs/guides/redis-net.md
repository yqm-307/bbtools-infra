# Redis 的 net 窄入口（已合入，默认关闭）

公共消费接口为 `<bbt/infra/redis/interface/IRedisCli.hpp>` 中的 `bbt::infra::redis::IRedisCli`；具体实现仍由 `<bbt/infra/redis/CoRedisCli.hpp>` 与 `<bbt/infra/redis/CoRedisPool.hpp>` 提供，CMake 目标均为 `bbt::infra_redis_net`。具体类的公共头与实现同目录置于 `bbt/infra/redis/`（对齐 `bbt/infra/net` 布局；原 include 路径与 namespace 不变），hiredis 编解码共享层在 `bbt/infra/redis/detail/`（模块私有，不公开）。固定大小连接池 `CoRedisPool` 的语义见[池](#池-coredispool)一节。该独立入口经审查后由 [PR #95](https://github.com/yqm-307/bbtools-infra/pull/95) 合入，合并提交 `7401099b16741d67f88a64807dd086a3ea0996ae`；旧 `bbt::infra::CoRedisCli` / `bbt::infra_redis` 保留原契约。默认构建不启用新入口，framework 消费者尚未切换。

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

接口包括现有命令与 Connect/Close/IsClosed，不暴露 Engine 或池借还，不增加自动重试。单连接和池仍有不同的并发额度及排队策略；Close 只表示逻辑封口。引入虚接口后须重新编译库和消费者，不兼容旧二进制对象布局。当前没有 CoRedisCluster 实现，集群特有的多 key/路由语义须单独裁定，不能凭统一接口宣称支持；职责与演进边界见 [Redis 客户端公共接口](../decisions/0021-redis-client-interface.md)。

## 构建和消费

只需既有 Boost 1.90、固定 coroutine 源码和决策 0003 对应的 hiredis 私有前缀。`BBT_INFRA_REDIS_NET=ON` 选择新 net 与 Redis 的依赖闭包，不接入其它协议依赖；默认 HTTP 可经 `BBT_INFRA_HTTP_NET=OFF` 关闭。未提供 hiredis 前缀时明确配置失败，默认不开启这个目标。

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

hiredis 仅用于实现的 RESP2 编码/reader 和共享的 `bbt/infra/redis/detail/RedisDetail`；公共头不含 hiredis 类型。实现放在编译单元中以隔离连接、锁和解析状态。

可运行示例是 [examples/redis_net/main.cc](../../examples/redis_net/main.cc)，执行 `ctest --test-dir <private-build> -R '^example_redis_net_consumer$' --output-on-failure`。运行前须提供允许写入测试 key 的自有 loopback Redis，通过 `BBT_REDIS_PORT` 注入端口（未设置默认 6379；设置值须为 1–65535 的十进制整数）；示例只写入强唯一 key，删除并用 EXISTS 读回确认。数据面新增的契约用例同样只认显式注入的 `BBT_REDIS_PORT`，缺失即拒跑（不回落 6379、不 skip），见[验证边界](#验证边界)。运行时只有一个 worker；Engine 的 Run 在自有 native 控制线程推进。

## 调用语义

`Create(source, address)` 只装配，不拨号；空 `ISource`、无效地址或 Unix 地址返回 InvalidArgument。单连接和池都由宿主注入 `std::shared_ptr<net::ISource>`；TCP 装配使用 `net::TcpClient`，其 Engine 由宿主以 `RuntimeProgress::Independent` 启动且不得带 RawHandler。Redis 只使用角色交付的通用连接和回收凭据，不替换或接管宿主 handler。地址由 `net::Address::Ip` 注入，接受数值 IPv4/IPv6，不执行 DNS。参见 [TCP 连接角色层](../architecture/tcp-role-layer.md)。

装配可携带连接级握手配置：`Create(source, address, RedisHandshake)`。`RedisHandshake{username, password, database}` 中 username 为空时 AUTH 走单参数 legacy 形式，password 为空不发送 AUTH，database<0（默认 -1）不 SELECT，合法值 0..`kMaxDatabase`（1000000），越界在装配时返回 InvalidArgument；原两参重载保留，等价于不握手。握手发生在每次 `Connect` 成功建连后的同一活动位置、同一绝对 deadline 内，按 AUTH 再 SELECT 顺序各等待一次 +OK，不流水线、不缓存终态。握手 I/O 使用发布锁内快照的本地连接句柄，挂起期间不读写共享成员，不与并发 `Close` 产生数据竞争；握手成功后以同一状态锁复查封口，`Close` 胜出时 `Connect` 不返回成功。任一步失败：`Connect` 返回映射后的错误（服务端拒绝为 RemoteError），连接退役，后续命令按「显式 Connect required」处理，client 仍可 `Close`；错误消息与 details 由服务端原文组成，不含密码。未配置握手（password 空且 database<0）时握手零动作，行为与原先完全一致。

`Connect` 与全部命令入口返回惰性操作：创建时持有共享状态和参数快照（包括 `string_view` 的内容），不接纳命令、不执行 I/O。调用方在受管协程内用 `bbt_co_await` 取得 `result<T>`；在协程域外使用 `bbt_co_await` 会抛 `std::logic_error`。调用方式：

```cpp
auto reply = bbt_co_await client->Get(key, options);
if (reply) {
    if (reply.value()) { Consume(*reply.value()); } // 缺失 key 为 nullopt
} else {
    Handle(reply.error());
}
```

key/value 二进制安全；拒绝空 key 和空 DEL 列表。PING 只接受 PONG，SET 只接受 OK（带 `SetOptions` 的重载另接受条件不满足的 nil，见下），EXISTS 只接受 0/1，DEL 返回非负数量。整条编码命令必须适合 Engine 的单次全量写容量，超限返回 Overloaded、零接纳；无分块发送、流水线、后台队列或隐式重试。

新增数据面命令的调用语义与返回值含义：

- `Set(key, value, SetOptions, CallOptions) -> result<bool>`：`SetOptions.expire` 为可选过期，`std::chrono::milliseconds`，须 >0 且不超 `kMaxSetExpire`（365 天），线上以 PX 发送（EX 语义由毫秒表达）；`SetOptions::Condition` 取 `None`/`NX`/`XX`。写入成功 `ok(true)`；NX/XX 条件不满足（服务端 nil 回复）为 `ok(false)`，不是错误。expire 越界或空 key 在接纳前返回 InvalidArgument（零接纳，什么都不发）。既有 `Set(key, value, CallOptions) -> result<void>` 签名与行为不变。
- `Expire(key, ttl, CallOptions) -> result<bool>`：PEXPIRE。`ok(true)` 已设置过期；key 不存在 `ok(false)`；ttl≤0 InvalidArgument 零接纳。
- `Ttl(key, CallOptions) -> result<TtlResult>`：PTTL 映射为 `TtlResult::State` 三态——`KeyMissing`（key 不存在）/`NoExpiry`（存在但无过期）/`Expires`（`remaining` 为剩余毫秒，其余态不读）；服务端 -1/-2 魔数不进入公共 API。
- `Incr`/`Decr`/`IncrBy`/`DecrBy -> result<std::int64_t>`：返回服务端整数结果。非整数值或溢出时，完整 Redis 错误回复映射为 `RemoteError`，同一连接仍可继续 `Ping`/`Get`。
- Hash（key/field/value 二进制安全；空 key、空 field、`HDel` 空 fields 一律 InvalidArgument 零接纳）：`HSet` 返回 `ok(true)` 新建字段、`ok(false)` 覆盖已有字段；`HGet` 字段缺失或 key 不存在为 `ok(nullopt)`；`HDel` 返回实际删除数量；`HExists` 字段存在为 true；`HGetAll` 返回按服务端顺序排列、二进制安全的 field/value 对序列（`HashEntries`）。

对应回复接纳规则扩充：PEXPIRE 只接受 0/1；PTTL、INCR 族与 HSET 只接受整数；AUTH/SELECT 只接受 +OK。数组回复由共享解码层 `bbt/infra/redis/detail/` 解成一维扁平快照：元素只接受 Bulk/Status/Nil/Integer（Integer 转十进制文本），元素数与元素字节合计上限为 `detail::kMaxArrayElements`（65536）与 `detail::kMaxArrayBytes`（16 MiB）；字节预算在复制每个元素负载前按剩余额度校验（checked-add，无回绕），空元素指针与 str/len 不一致同样拒绝。超限、嵌套数组或其他元素类型按现有协议错误规则退役连接，已接纳命令为 OutcomeUnknown、cause 为 ProtocolError。HGETALL 在 Array 之外还要求元素数为偶数且不含 nil 元素（field/value 对契约），奇数或含 nil 的完整数组同样退役为 ProtocolError。当前只有 HGETALL 放行数组回复，其余命令收到数组仍按协议错误退役；LRANGE 等数组命令未开放入口。

一个 client 只有一个活动位置，实际拨号的 `Connect` 和命令竞争该位置时立即返回 `Overloaded`。已健康连接上的 `Connect` 是例外：即使有命令在途，也幂等成功，不占活动位置、不触碰 reader；第二条争用中的命令仍返回 `Overloaded`。短锁保护接纳/封口/连接发布，不跨挂起。reader 由活动操作独占，Close 不抢先释放活动 reader。

## 错误与流同步

| 事实 | 结果与后续动作 |
|---|---|
| 非协程 / 未连接 / 已封口 | InvalidContext / RuntimeUnavailable / Closed，零提交 |
| `ISource::Connect` 拒连 / deadline / 已接纳后的取消 | TransportError / TimedOut / Cancelled，不发布连接；失败不代表 fd 已回收 |
| TCP 出站域不可用、提交前取消或 Engine 带 RawHandler | RuntimeUnavailable，保留 net 原始错误码 |
| 编码后、调用 Write 前已过 deadline | TimedOut，零提交，已有连接仍可复用 |
| 写返回 n=0 且有错误（含已接纳后零发送即撤销） | 按原因 Closed、TimedOut、Cancelled、Overloaded 或 TransportError，不一概映射 Overloaded |
| 写返回 n>0，没有可信完整回复 | OutcomeUnknown，`details["cause"]` 保存物理错误类别，`backend_category/backend_code` 保留后端原因；不填 request_phase，不推断 Redis 未执行 |
| 完整 Redis ERROR | RemoteError，`domain_code` 为 WRONGTYPE 等首词，`backend_category="redis"`；连接继续同步 |
| 握手 AUTH/SELECT 失败 | `Connect` 返回原样错误（服务端拒绝为 RemoteError，消息不含密码），连接退役；后续命令按「显式 Connect required」处理，client 仍可 Close |
| 分帧回复 | 同一绝对 deadline 循环读和 Feed/解析，空 reply 继续等待 |
| 解析/Feed 错误、不支持的回复或意外帧 | 退役连接并丢弃 reader；已接纳命令仍为 OutcomeUnknown，cause 为 ProtocolError 或 InternalError（hiredis OOM） |

未知结果或后端故障后，命令持续返回 TransportError，只有显式 Connect 才恢复；不会消费迟到回复或重发旧命令。收到完整 ERROR 后同一流仍可 Ping/Get。

## 池（CoRedisPool）

`CoRedisPool::Create(source, address, {connections, max_waiters, handshake{}})` 只装配不联网；`connections` 固定池大小且大于零，`max_waiters=0` 表示池满立即返回 Overloaded、拒绝排队。`Connect(CallOptions)` 显式把全池建好才 Ready；部分失败回滚本次建连，不发布半就绪状态；已就绪且无坏 slot 时重复 Connect 幂等零动作；并发 Connect 竞争返回 Overloaded。`PoolOptions.handshake` 为可选连接级握手配置，语义与单连接一致，对池开的每条连接（含修复/重建）在其 `Connect` 内生效；握手失败按现有部分失败回滚归还预算，不泄漏连接，后续命令报 not connected，显式 `Connect` 可再修复；既有 `{connections, max_waiters}` 两元素聚合初始化继续可用。

每个命令（与单连接同签名，含 SET 选项重载、Expire/Ttl、INCR 族与 Hash 全部命令）内部借一条连接执行后 RAII 归还，业务无需手动 Acquire；借与命令执行共用同一绝对 deadline。池满时有界 FIFO 排队：归还方锁内 handoff 连接并 Notify 队首等待者；超时、协程取消与 Close 分别可区分（TimedOut/Cancelled/Closed），等待者不遗失；离场时已收到的 handoff 连接转交回池。

命令退出后按单连接实际流状态判断：传输/协议等破坏流的失败关闭该连接并退役归属 slot，坏流不回池；完整 RemoteError、参数错误及零接纳且流仍健康的失败正常归还；slot 由显式 `Connect` 重建（只建坏 slot），无自动重发命令或后台重连。`Close` 并发安全幂等不可重开：立即逻辑封口、唤醒全部等待者并关闭持有 client，不关 source 背后的共享网络执行域，不假装物理排空；in-flight 命令按单连接语义保留 OutcomeUnknown。

## 关闭与宿主收尾

- 唯一关闭签名是接口的 `result<void> Close(const CloseOptions& options = {})`（单连接与池同签名，没有 `Close(Immediate)`/`Close(wait_release=true)` 形式的重载）。池：`Immediate` 封口、唤醒排队者并同步请求关闭池内全部连接（`_CloseConnections` 交换 `slots`，含在借 slot 的 client），但不 join 在途命令、不假称物理回归；`Graceful` 封口并拒绝排队者，等已借出连接全部归还后才关闭持有连接，到期只返回 `TimedOut` 并保留借出责任，不自动升级；后续或并发 Graceful 使用各自新的有限绝对期限继续等待，不覆盖首因；`wait_release=true` 在同一调用内以同一绝对期限继续等池槽与池自有 client 真实 `Released()`。
- 单连接 `CoRedisCli` 消费同一 `CloseOptions`，但只支持 `Immediate` 且不支持 `wait_release`：`Graceful`/`wait_release` 在副作用前返回 `InvalidArgument`。`Close()` 无参等价 `CloseOptions{}`（Immediate）；`_CloseConnection` 只做逻辑封口并请求已发布连接关闭，返回不证明 fd、在途拨号或命令任务已回收，物理事实仍由 `Released()` 与宿主排空证明。
- 借出连接的协程内调用 `Close`（Graceful 或 wait_release=true）是自等待，在副作用前返回 `InvalidContext`；首因固定，`Graceful → Immediate` 升级由任一次 Immediate（同一 `Close(CloseOptions)` 入口）触发。
- `IsClosed` 在池与单连接上都只表示逻辑封口；任何 `Close` 返回都不替代物理回收证据。

在途 Connect 可能继续到原 deadline/owner 完成；迟到成功在同一锁内复查封口，Close 已胜就请求回收局部连接并返回 Closed。池通过 `DialAccess::Connect` 要求来源实现 `IPhysicalDialSource`，并显式传递 `PhysicalDialReservation`；不支持时在拨号前返回 `operation_not_supported`。未交付时预留由 net owner 持有到实际回收，成功交棒后由 pool 归还；池的 `wait_release` 继续等待自身条目真实退役。库没有后台 owner 协程或捕获公开句柄的 net 回调。宿主须从提交时就登记所有 API 任务，注册失败也必须明确记为终态。

最终收尾由普通 native 宿主执行：停止接纳业务、Close 所有 client、整体 Engine Close(Immediate)、等待 Run 返回并 join，确认 Phase 是 Stopped 及检查错误；运行时继续推进直至全部登记任务完成、任务捕获与 client 释放，随后核对 fd/driver/未交付拨号等资源。Run 返回但仍 Closing 不构成排空；CountConnections==0 和 IsClosed 也不能单独证明完成。没有 coroutine Stop/restart。示例在所有局部业务资源收口后以 `_Exit` 结束进程寿命 runtime，不验证全局静态析构；测试统一复用 `tests/net/ProcessRuntimeTestMain.hpp` 的退出边界。

## 验证边界

`tests/redis_net` 按注册计划维护稳定契约名称（原有九个之外，数据面增量新增九个，见下），另有分帧、断连、解析/Feed/意外帧/取消/超限回归及公开示例。真实 Redis 用例通过同步 hiredis helper 只对本次唯一 key 做 LPUSH，再用公开 Get 观察 WRONGTYPE，同流 Ping/Get 验证继续同步；同时验证二进制数据和 256 KiB 回复。受控 TCP 只补充分帧、断连和生命周期时序。

数据面增量在 [tests/redis_net/DataPlaneCases.hpp](../../tests/redis_net/DataPlaneCases.hpp) 新增九个契约用例（经 `Test_redis_net_contract.cc` 分发、CMakeLists.txt 注册）：`set_options_contract`（SET NX/XX/PX、nil→false、零接纳）、`expire_ttl_contract`（PEXPIRE/PTTL 三态、-1/-2 不泄漏）、`incr_family_contract`（INCR 族、非整数/溢出→RemoteError 且连接保留）、`hash_contract`（HSet/HGet/HDel/HExists/HGetAll 顺序与二进制、WRONGTYPE→RemoteError、空参零接纳）、`handshake_auth_select`（AUTH/SELECT 顺序、失败退役、错误不含密码、非法库号、CLIENT KILL 后重连重握手）、`pool_new_commands`（池镜像全部新命令）、`pool_handshake_auth`（PoolOptions.handshake 对每条连接含修复重建生效、握手失败归还预算）、`hgetall_protocol_faults`（受控 Peer：分帧、嵌套数组/元素数超限/单元素与累计字节超限/奇数元素/nil 元素/非数组→ProtocolError+退役+OutcomeUnknown）、`close_during_handshake`（AUTH 已到对端后 Close 胜出，Connect 不返回成功、后续命令 Closed）。真实后端用例一律要求显式注入 `BBT_REDIS_PORT` 指向自起无鉴权实例，缺失即拒跑（不回落 6379、不 skip）；鉴权用例复用同一实例，由管理连接现场创建本用例唯一 ACL 用户（pid+随机、临时密码、`~prefix*` 键域与所需命令授权），RAII 清理 DELUSER 并以 GETUSER 返回 nil 读回，CLIENT KILL 只按 CLIENT LIST 中归属本用例用户的连接 ID 定点执行；不改 default 用户密码、不 CONFIG SET requirepass、不动共享全局鉴权。单参数 AUTH 的线上编码（`{AUTH,password}` 与 `{AUTH,user,pass}` 两种形式）及 AUTH→SELECT 顺序由进程内受控 Peer 断言覆盖。

测试使用真实出站连接提交屏障、真实完整请求接收、被扣留的回复、owner 回收屏障、weak 句柄、reader 分配/释放计数、完整任务集、Run/Stopped、总 fd/socket 基线。每例有有限 watchdog，成功失败都清理自有 keys。原始日志、机器结果与本机绝对路径留在私有交接目录，不进入仓库。

PR #95 的本地独立验收限于 Linux/WSL、IPv4 RESP2：新 Redis 测试、公开示例及直接耦合 net 选集合计 25/25，通过且零跳过；仓外只链接公开目标的消费程序完成真实命令、清键读回和宿主排空。验证按进入目标阶段、触发事件、检查结果与资源收口构造，方法见[开发指南](development.md#测试要证明什么)。

数据面增量的本地验收：本机 redis-server 8.0.5（动态端口、显式 `BBT_REDIS_PORT`、单实例）下 `redis.net.*` + 示例全集 34/34 通过且零跳过（32 个契约/回归用例 + `example_redis_net_consumer` 公开示例 + async_compile），与基线 25/25 同口径无回退；鉴权覆盖另有自有 `--requirepass` 实例上的真实 AUTH+SELECT 冒烟（全部命令落目标库、清理后 dbsize 0）与错误密码 RemoteError 路径（错误文本不含密码），在私有交接目录、不入仓。CI 编排按现状只读核对：`redis-net` job 选择器 `-R '^redis\.net\.'` 覆盖全部 34 个注册名，compose 起无鉴权 `redis:7-alpine` 并注入 `BBT_REDIS_PORT`，现有编排下全部 34 项可跑；本轮改动尚未提交，未在 CI 实跑。

PR #95 的 CI run 没有启用 `BBT_INFRA_REDIS_NET`。当前 workflow 已接入独立 `redis-net` job：`BBT_INFRA_REDIS_NET=ON` Debug 构建公开头自检、`Test_redis_net_contract`（含池用例）与 `redis_net_example`，经 `tests/redis-live/compose.yml` 起临时 Redis 容器（动态项目名/端口，`BBT_REDIS_PORT` 注入），`redis.net.*` 注册集与 JUnit 实跑集合必须精确一致且零跳过，示例跑真实命令冒烟，结束 `down -v` 清理本 job 独占容器；该 job 与 release/debug/network 一起进入 result 汇聚。现有 Redis live 临时容器机制的编排细节在对应 workflow 与 PR/Issue 验收评论维护（运行证据不入仓）。

连接级 AUTH/SELECT 握手已在真实服务端与受控 Peer 上验收（限明文 TCP、RESP2）。仍开放的限制与 CI 未覆盖项：单参数 AUTH 的真实服务端路径在 CI 只经受控 Peer 编码断言覆盖（CI 不改 default 用户全局鉴权，属有意的覆盖限制；如需真实单参 AUTH 的 CI 覆盖须另起 `--requirepass` 实例并接线，未决）；鉴权用例的定点 CLIENT KILL 仅按 user 过滤连接 ID，未用 TYPE normal/SKIPME no 范围选项；HGetAll 顺序断言沿用「管理连接同次 HGETALL 序列对拍」，不做跨连接顺序假设；`Ttl` 低于 -2 的负值分支与服务端 `databases` 上限精确值依赖实例配置，未断言；HDEL/HGETALL 之外的数组命令（LRANGE 等）未开放入口，遇数组仍按协议错误退役。本机验证用 redis 8.0.5，CI 用 `redis:7-alpine`，SELECT/ACL/PTTL/EX/PX/NX/XX 等相关语义两版一致。IPv6 端到端、TLS、RESP3、Cluster/Sentinel、其他平台、sanitizer 及 framework 消费切换尚未验收；readerCreate OOM 与真实同代 Engine driver unbind failure 未动态注入。旧 `net.request_close_write_readiness`（原 `net.b4_request_close_write_readiness`）偶发失败根因仍未知，拆分断言只改善归因能力；一次通过不宣称已根治。
