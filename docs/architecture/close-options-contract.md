# 关闭控制面与 HTTP 请求责任契约

`Close` 立即封口、非阻塞；有排空或线程收口职责的上层类型另提供 `Shutdown(deadline, reason)`。网络关闭按 [ADR 0030](../decisions/0030-split-close-and-shutdown.md) 分离停接纳与宿主收口，共享 Engine 归[宿主管理](native-lifecycle-seam-contract.md)。

## 1. 输入与执行域

- `Close` 拒绝新工作，可主动中断在途责任，不等待 handler 或 worker。只在对象支持的执行域调用；重复调用不改首因，也不重开。
- `Shutdown` 在任何副作用前校验有限绝对期限、执行域与自等待。无有限期限返回 `InvalidArgument`；不允许等待的域或等待自身返回 `InvalidContext`。Co 域挂起等待，不退回阻塞 native worker 的方式；明确支持的 native 宿主域可做有界等待。
- `http::Server`、`http::Client`、`rpc::CoRpcServer`、`rpc::CoRpcClient`、`config::Watcher`、`consul::Client` 和 `mcp::McpHttpTransport` 是 `CoRuntimeOnly`：创建、使用、关闭和释放最后一个公开句柄均在受管协程内。原生宿主只发布停止请求，不持有这些对象。`Shutdown` 可能挂起，调用处用 `bbt_co_await`。
- 两个入口都发布首因。省略 `reason` 由模块补默认 `Closed`；显式提供的原因原样保留。逻辑排空到期只返回 `TimedOut`，保留封口与未结算责任，不自动升级。排空中被 `Close` 打断返回首因；`Close` 之后新发起的 `Shutdown` 仍可限时等待剩余责任。

## 2. 三种事实

| 事实 | 含义 | 凭据 |
|---|---|---|
| 封口 | 不再接纳，首因已发布 | 后续操作返回 Closed；CloseReason 只读 |
| 用户责任结算 | 既有责任写终态、结果已发布或明确放弃 | `Shutdown` 成功及模块责任谓词 |
| 物理回收 | 本对象连接、监听、worker 或 lease 已真实释放 | 网络宿主以 `Engine::Run()` 返回且状态为 `Stopped` 确认本代回收。Mongo 由 `MongoClient::Shutdown` 成功确认 worker 已 join；MCP stdio 由 transport 的 `Shutdown` 成功确认读写收尾和 fd 标志还原。 |

三者不可互相替代。`Close` 成功只说明封口及关闭动作已提交；逻辑排空不证明 fd/worker 已释放。超时不得清台账冒充回收。

## 3. 模块职责与能力

| 对象 | `Shutdown` / 等待责任 | 物理回收与支持域 |
|---|---|---|
| `http::Server` / `http::Client` | 受管协程内停接纳、等待本对象逻辑责任结算；不支持原生 `Close` / `Shutdown` | 句柄由协程所有者释放，网络由宿主收口 |
| `rpc::CoRpcServer` / `rpc::CoRpcClient` | 受管协程内等各自的逻辑责任结算；原生 `Create` / 服务端 `Start` / `Close` / `Shutdown` 返回 `InvalidContext` | 句柄由协程所有者释放，网络由宿主收口 |
| `redis::CoRedisCli` / `redis::CoRedisPool` / `redis::RedisSession` / `redis::RedisSubscription` | 阶段 3 暂未迁为 `CoRuntimeOnly`；只有池、会话、订阅提供 `Shutdown`，需要受管协程，域外拒绝，不回落到原生等待 | 句柄按各自契约释放；网络由宿主收口 |
| `config::Watcher` | 只在受管协程内等待已获准的回调完成；原生 `Create` / `Close` / `Shutdown` 返回 `InvalidContext` | 协程所有者释放句柄；在途轮询持有本拍的实现，`IsClosed()` 不证明轮询已退出 |
| `consul::Client` | 等已登记操作和专属 HTTP Client 的逻辑结算；原生 `Close` / `Shutdown` 返回 `InvalidContext` | 协程所有者释放 Consul 句柄，它负责关闭并释放专属 HTTP Client；不等待 socket 回收 |
| `mcp::McpHttpTransport` | 受管协程内委托 `http::Server` | 协程所有者释放 transport，网络由宿主收口 |
| `mcp::McpStdioTransport` | 等待已接纳请求和输出结算；Co/native | 调用方释放 transport；`Shutdown` 成功也确认其 reader/writer 收尾、sink 卸载和 fd 标志还原，fd 仍由调用方关闭 |
| mongo::MongoClient | 封口、通知 worker 退出并限时等待 native finalizer；Co/native | 成功确认 worker 已 join、lease 已归还；重复 `Close` 不打断此等待，等待取消不会取消回收 |
| mongo::Cursor / Session / ChangeStream | 只提供 `Close(reason)`，异步请求所属 worker 释放句柄 | 不等待释放 |
| mongo::Collection | `Close()` 只封本句柄；新操作在准入检查时返回 `Closed`，不取消已提交的操作 | 不影响同集合的其他句柄或客户端，不等待 worker |
| net::IAcceptor / TcpServer / TlsAcceptor | 无排空；`Close()` 停新接纳并唤醒等待者 | 不关闭已交付连接，也不等待 listener 回收 |
| net::IConnection / Connection | 无排空；`Close(std::error_code reason = {})` 立即请求封口 | 状态仅观察逻辑终态；不等待 fd 回收 |
| net::Engine | `Shutdown()` 只停监听与接纳；`Close()` 请求整代引擎封口 | `Run()` 返回后检查 `Stopped`；若仍为 `Closing`，由原生宿主按[宿主契约](native-lifecycle-seam-contract.md#4-关闭与回收)重试 |
| net::ISource / TcpClient / TlsSource | 不拥有已交付连接；不提供 `Close` 或 `Shutdown` | 未交付拨号与交付后的网络资源最终由 net owner 收口 |

连接关闭接受 `std::error_code` 并保留首因，协议对象接受 `Error`，两者不隐式映射。连接关闭不新增 TCP/TLS 半关闭；只在独占原语 `NativeSocket::Shutdown(ShutdownDirection)` 上提供方向关闭。MCP core 的 `Close()` 只封自身入口。

RPC 拨号与握手在逻辑任务收尾时撤销登记：未移交的连接先请求关闭，已移交的连接由会话负责。握手移交不代表任务已退出，关闭也不免除已接纳的写责任。失败的出站建立任务撤销登记后，同址调用可重新尝试建立连接，不等旧 socket 回收，也不自动重放业务请求。

## 4. HTTP 请求与响应所有权

- 每连接唯一 reader/parser，拥有 pending 字节与解析状态；接纳前同时保留连接内槽位和全局额度，不足则背压。
- 每个已接纳请求一个执行任务，拥有 IncomingRequest、Response/ResponseBody 与序号。handler 可重叠执行，不直接写 socket。
- 每连接唯一 writer/sequencer，按读序写响应，是唯一拉取流式 ResponseBody 的角色；不承诺 handler 副作用执行顺序。
- inflight 从接纳开始，直到回复写终态或明确放弃才结算；handler 返回本身不减 inflight。放弃时仍存活的任务保留额度到退出。
- 写失败、断连或 `Close()` 令所有未写序号明确失败/放弃并唤醒等待者，不重试、不重排；流源至少保活至写终态或取消，Cancel 恰好一次。
- 请求数、队列、字节与流时长均有界；完成响应发布入队前校验字节上限，writer 保留防御性校验。
- `Shutdown` 到期保留连接、响应与任务责任；组件不把逻辑结算冒充物理回收。

## 5. 验证与消费

分别验证封口、用户责任结算和物理回收。上层排空覆盖非法期限、域拒绝、自等待、首因、并发打断与超时保留责任；网络最终回收在宿主确认 `Stopped` 后验证。真实后端未运行时不可标为通过。

- 正例：受管协程内 `bbt_co_await rpc_server->Shutdown(deadline)` 后，由同一执行域释放 server 句柄；原生宿主随后收口 Engine。`Watcher` 也在协程中排空并释放，但在途读取可以继续到本拍退出。
- 反例：从原生宿主调用 `rpc_server->Close()`、`watcher->Shutdown(deadline)` 或 `consul_client->Close()`；这些调用在封口前返回 `InvalidContext`。从配置回调内调用所属 `Watcher::Shutdown` 同样先拒绝，不能等待自己。