# RPC core 指南（bbt::infra_rpc_net）

> 状态：**现行公共面（已落地）**。公共入口是 `bbt/infra/rpc/Client.hpp` 与 `bbt/infra/rpc/Server.hpp`，不保留旧路径转发头。分层、状态归属与线上格式见 [RPC 分层现状](../architecture/rpc-layered-protocol.md)。
>
> `rpc::CoRpcClient` 与 `rpc::CoRpcServer` 都是 `CoRuntimeOnly`。创建、使用、关闭以及最后一个公开句柄的释放均在受管协程内；网络物理回收由原生宿主负责。

## 职责

- 提供 `tcp://` 长连接上的 Call/Send、单 FIFO 入站接纳、请求/回复关联、deadline 预算与会话 owner 生命周期。
- 不负责业务路由、授权策略、业务 payload 语义、服务发现、DNS/TLS、重试与逐 peer 观测。
- 只装配不联网：角色背后的网络执行域由应用运行和关闭；RPC 不关闭共享 Engine。

## 公共接口

`bbt/infra/rpc/Client.hpp`：

```cpp
static result<std::shared_ptr<CoRpcClient>> Create(std::shared_ptr<net::ISource> source, ClientOptions options);
bbt_co_async result<Response> Call(std::string_view target, Request request, const CallOptions& options);
bbt_co_async result<void> Send(std::string_view target, Request message, const SendOptions& options);
result<void>                   Close(std::optional<Error> reason = std::nullopt);
bbt_co_async result<void> Shutdown(Deadline deadline, std::optional<Error> reason = std::nullopt);
```

`bbt/infra/rpc/Server.hpp`：

```cpp
static result<std::shared_ptr<CoRpcServer>> Create(std::shared_ptr<net::IAcceptor> acceptor,
                                                   std::shared_ptr<CoRpcClient> session_owner,
                                                   AdmissionHandler admission_handler, ServerOptions options);
result<void> RegisterRpc(std::string rpc_name, RpcHandler handler);
result<void> RegisterRpc(std::string rpc_name, RpcHandler handler, RouteOptions options);
result<void> Start();
result<void>               Close(std::optional<Error> reason = std::nullopt);
bbt_co_async result<void> Shutdown(Deadline deadline, std::optional<Error> reason = std::nullopt);
```

`RegisterRpc` 可选，只接 `Required` 请求。其余接口（`IsClosed`、`CloseReason`、`Stats`、`LocalAddress`、`UnregisterRpc`、`Hooks` 等）见头文件。

## 调用约定

- `Call` 和 `Send` 只能在受管协程中执行。域外调用在入口抛出 `std::logic_error`，早于工作接纳；`bbt_co_await` 只是标记，不拦截实参求值。
- `target` 只接受 `tcp://<numeric-ip>:<port>`（IPv6 用方括号）。无 DNS，不接受 scheme 之外的路径、查询或主机名。
- `Call` 要求 `Request::Reply() == Required`，且 `Traffic` 为 Service/Actor；`Send` 要求 `Reply() == None`。
- 每次传输尝试使用新的关联 ID：`Call` 用 `request_id`，`Send` 用 `message_id`（包括不等远端确认的 Send）。留空由 RPC 自动生成；合法的显式值原样发出，`Response` / `SendAccepted` 原样回显。
- 显式 ID 由调用方负责：同一发送方的同一对端会话代内，相同类型的另一笔尝试不得复用同一 ID，即使上一笔已取消或超时。当前只拒绝仍登记的同名等待；重复使用已摘除的 ID 时，迟到终态可能与新尝试无法区分。Call 与 Send 是两个关联空间。唯一性按实际关联值判断：显式值与自动生成值相同也属于复用。自动生成不保留显式 ID 的历史，也不保证与任意显式值不碰撞。
- 业务重试用独立的业务幂等键，并由业务层判重；新的关联 ID 不保证业务只执行一次。沿用 framework 有序票据时不要擅自改写其显式 ID，也不要在同一会话代重发该票据并期待 RPC 区分终态；独立的票据标识与传输尝试关联需要 framework 协同迁移。
- 同 session 同 `ordering_key` 且 `sequence != 0` 的入站帧必须连续递增（首帧即台账基值）；重复、逆序或缺口按 `ProtocolError` 退役该 link。出站方保证同 key 按序入队。
- 入站 `AdmissionHandler` 不得挂起，也不得运行业务。业务在协程中完成后回写回复，`Complete` 等到真实写终态：

```cpp
auto response = rpc::Response::FromRequest(item.request);
response.SetPayload(item.request.Payload());
auto completed = bbt_co_await item.reply->Complete(std::move(response));
```

改错关联字段仍会被判 `ProtocolError`，`FromRequest` 不能用来绕过校验（见 [ADR 0017](../decisions/0017-rpc-response-from-request.md)）。

- payload 是不透明字节。需要位置参数编码时，直接包含 `bbt/infra/common/PositionalCodec.hpp`。
- 错误语义：
  - 输入非法 → `InvalidArgument`；
  - 接纳前 deadline 已过期 → `TimedOut`，不发请求；
  - 传输、排队、取消错误原样透传（`TransportError` / `Overloaded` / `Closed` / `Cancelled`）；
  - 请求已提交后失联或超时 → `OutcomeUnknown`，`Error.request_phase` 保留阶段事实。
- RPC 只在 fencing 导致本地接纳失败时最多重选一次 link，不重发已入队帧，也不做业务重试、协议升级或降级。无序 Call 提交前取消可撤回；已入队的有序 Call 和等待远端确认的 Send 在取消后仍由 writer 结算，取消不会撤销对端业务。
- 有序 Call 入队后，调用方超时只结束等待；writer 在自己的有限写期限内继续处理该帧，以免后继帧出现序号缺口。
- 如果等待先结束而 writer 仍可能写完整帧，错误不带 `request_phase`，不能推断未提交。已知帧未写完整且连接退休时，写错误保留原分类并标记 `Writing`。
- 等待基础设施失败返回 `RuntimeUnavailable`；错误等待域返回 `InvalidContext`；私有单等待位冲突为 `InternalError`。已提交时保留 `RequestCommitted` 阶段，不能据此断言远端未执行。

## 装配与启动

- 宿主用同一个 Engine 装配 `TcpClient`（`ISource`）和 `TcpServer`（`IAcceptor`），分别注入 `CoRpcClient::Create` 和 `CoRpcServer::Create`。RPC 拒绝不同或无效的角色域身份；协议会话不持有具体 Engine 或 TCP 连接。
- 在 `Engine::Run` 前由宿主配置监听地址和 `TcpServer::EnableAcceptHandoff(capacity)`。可沿用 `min(MaxConnections(), 64)` 作为交付队列容量；RPC 的 `MaxConnections()` 仍独立限制握手与已登记链的逻辑责任。见 [TCP 连接角色层](../architecture/tcp-role-layer.md)及 [RPC 示例](../../examples/rpc/session_main.cc)。
- 在受管协程内调用 `Create`，待 acceptor 执行域就绪后在受管协程内调用 `CoRpcServer::Start()`。原生线程调用 `Create` 或 `Start` 返回 `InvalidContext`，不登记对象或启动接纳。
- 启动先在状态锁内认领启动权并校验封口态，再在**锁外**创建 admission worker、登记 accept 任务。协程任务登记在 Co 域可能因栈池未命中而挂起，因此这段窗口不得持 server 状态锁；挂起期间 `Close`、`Shutdown` 和 `Stats` 都可进入。
- 启动窗口内 `Close` 胜出时 `Start` 返回 `Closed`，不再发布新接纳；accept 任务若已登记仍计为收口责任，`Shutdown` 等其退出后才完成。
- accept 任务登记失败返回 `RuntimeUnavailable`：新 admission 队列与启动权全部回滚，不发布 `started`/queue，可重试。成功后重复 `Start` 幂等返回 ok；已封口返回 `Closed`；并发重复启动返回 `InvalidContext`（不静默成功）。

## 关闭

- 在受管协程内用 `bbt_co_await` 调用 `Shutdown(deadline, reason)`。它拒新并发布首因，等待各自的逻辑责任结算（Server 包括 admission、已授权 reply/lease 与回复写）。到期只返回 `TimedOut` 并保留责任，不自动升级。
- `Shutdown` 必须给有限绝对期限；`Deadline::max()` 返回 `InvalidArgument`，已授权 handler 或已接纳调用不得自等待（`InvalidContext`）。两者均在副作用前拒绝。
- `Close(reason)` 在受管协程内同步封口，可打断正在进行的排空，首因不变。原生 `Close` / `Shutdown` 返回 `InvalidContext`（使用有限期限），不改变封口状态。
- 正例：协程所有者创建 client 和 server、启动 server，在 Engine 继续推进时排空，按 server、client 的顺序释放最后一个公开引用。原生宿主关闭 Engine 并在 `Run()` 返回后检查 `Phase() == Stopped`；RPC 不等待 socket 或 listener 物理回收。
- 反例：把 `CoRpcServer` 交给原生宿主直接 `Start` 或 `Close`，或在宿主释放最后一个 `CoRpcClient` 引用。给域外调用添 `bbt_co_await` 也不会把调用切换到受管协程。

## 诊断统计

`CoRpcClient::Stats()` 和 `CoRpcServer::Stats()` 在受管协程内可读，也可由原生线程在借用有效对象期间采样，不改变对象的所有权约束。队列、在途请求和 `open_replies` 按条计当前量；每 lane 的 `dequeued` 按条、`bytes_transferred` 按完整线帧字节（含长度前缀）单调累计。字段独立取样，`closed` 不证明网络资源已回收。

客户端 lane 的 `TrafficStats::dropped` 只计因 lane 过载、link 关闭清队或写前撤回而丢弃的出站帧；`TrafficStats::finished` 则计已入队且调用方已结束的操作。调用失败和超时由 `ClientStats::failed_total` 和 `timed_out_total` 报告，不另计为帧丢弃。

两类对象的静态 `LifecycleStats()` 可在任意线程读取，不依赖 `CoObjectManager`。创建、实际销毁和峰值按对象数在进程内单调累计，`alive` 是当前存活对象数，不因逻辑关闭而减少。

编入 `BBT_INFRA_ENABLE_DIAGNOSTICS` 后，`AdmissionItem::local_attempt_id` 是进程内单调分配的非持有型尝试标识，不会保活资源，也不同于线协议 `request_id`；线协议不变。开启采集窗口后，可用 `QueryOptions::local_attempt_id_filter` 按该 ID 查询活跃关系和近期终态（`0` 表示不过滤）。

`RpcInboundAttempt` 从 `Queued` 进入 `Handling`；移交 framework 时 `coroutine_id == 0`，`RegisterRpc` 路由则记录实际 handler 协程。`Replying` 表示正在结算回复或租约已释放但回复尚未结清，`LeaseHeld` 表示回复已结清、仍持有租约，`Completed` 表示所有适用的责任均已结清。

## 构建与配置

RPC 固定纳入 [lite/full 共享变体](shared-variants.md)，不要求消费者接触 protobuf 类型。
Windows 生成工具与 runtime 由同一来源的 MSVC 构建提供，详见
[protobuf 版本与来源](../dependencies/protobuf-3.21.12.provenance.md#windows-x64--msvc)。

```bash
flock /tmp/bbt-build.lock cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_COMPILER_LAUNCHER=ccache \
  -DBBT_COROUTINE_SOURCE_DIR=<coroutine 源码目录> -DBBT_PROTOBUF_PREFIX=<protobuf 3.21.12 前缀> \
  -DBBT_INFRA_RPC_NET=ON -DBUILD_TESTING=ON
flock /tmp/bbt-build.lock cmake --build build --parallel 2 \
  --target bbt_infra_rpc_net_header_selfcheck Test_rpc_v2_wire Test_rpc_v2_session Test_rpc_co_lifecycle rpc_v2_session_example
ctest --test-dir build -j1 --output-on-failure -R '^rpc\.net\.'
```

- `BBT_INFRA_RPC_NET=ON` 时，`cmake/RpcNet.cmake` 要求显式 `BBT_PROTOBUF_PREFIX`。protoc 与 runtime 必须是锁定的 3.21.12，来源与 SHA256 核验见 `docs/dependencies/protobuf-3.21.12.provenance.md`。
- RPC 不要求 `BBT_INFRA_HTTP_NET`，`rpc_net` 不链接 HTTP 栈。
- 自检目标：`bbt_infra_rpc_net_header_selfcheck` 验证公开头可独立编译；`bbt_infra_rpc_public_header_leak_check` 要求 core 头不拉入 HTTP/net 物理栈或 protobuf。

RPC 的本地设计检查见 [设计检查指南](design-lint.md)。

## 测试入口

- 测试位于 `tests/rpc/`，CTest 名为 `rpc.net.*`。
- 必选清单为 `scripts/ci/required_rpc_http_net.txt`（文件名沿用历史，内容是 `rpc.net.*` 注册名）。
- 覆盖范围与最近一次运行结果见 [RPC 分层现状 §6](../architecture/rpc-layered-protocol.md)。

## 边界

- 无 DNS、TLS、代理、重定向、自动重试；`target` 只接受数值 IP。
- 逐 peer/epoch 观测缺口见 [ADR 0014](../decisions/0014-app-session.md)；`Stats()` 只是 owner 汇总，不是完整 AppSession 监控。
- 跨机器、压力与故障注入不在本模块门禁内。framework 真实服务调用与跨语言闭环见 bbt-framework 验证集。
