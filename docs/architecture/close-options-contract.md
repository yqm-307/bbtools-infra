# 关闭控制面与 HTTP 请求责任契约

上层模块的 `Close(reason)` 立即封口、非阻塞；有排空或线程收口职责的类型另提供 `Shutdown(deadline, reason)`。net 暂沿用 [ADR 0023](../decisions/0023-single-close.md) 的 `CloseOptions`；默认 Immediate、不等待物理回收。共享 Engine 归[宿主管理](native-lifecycle-seam-contract.md)。

## 1. 输入与执行域

- `Close` 拒绝新工作，可主动中断在途责任，不等待 handler 或 worker。合法线程均可调用；重复调用不改首因，也不重开。
- `Shutdown` 在任何副作用前校验有限绝对期限、执行域与自等待。无有限期限返回 `InvalidArgument`；不允许等待的域或等待自身返回 `InvalidContext`。Co 域挂起等待，不退回阻塞 native worker 的方式；明确支持的 native 宿主域可做有界等待。
- 两个入口都发布首因。省略 `reason` 由模块补默认 `Closed`；显式提供的原因原样保留。逻辑排空到期只返回 `TimedOut`，保留封口与未结算责任，不自动升级。排空中被 `Close` 打断返回首因；`Close` 之后新发起的 `Shutdown` 仍可限时等待剩余责任。

## 2. 三种事实

| 事实 | 含义 | 凭据 |
|---|---|---|
| 封口 | 不再接纳，首因已发布 | 后续操作返回 Closed；CloseReason 只读 |
| 用户责任结算 | 既有责任写终态、结果已发布或明确放弃 | `Shutdown` 成功及模块责任谓词 |
| 物理回收 | 本对象连接、监听、worker 或 lease 已真实释放 | 网络宿主以 `Engine::Run()` 返回且状态为 `Stopped` 确认本代回收；net 连接另有 `Close(wait_release=true)` / `IsReleased()`。Mongo 由 `MongoClient::Shutdown` 成功确认 worker 已 join；MCP stdio 由 transport 的 `Shutdown` 成功确认读写收尾和 fd 标志还原。 |

三者不可互相替代。`Close` 成功只说明封口及关闭动作已提交；逻辑排空不证明 fd/worker 已释放。超时不得清台账冒充回收。

## 3. 模块职责与能力

| 对象 | `Shutdown` / 等待责任 | 物理回收与支持域 |
|---|---|---|
| HTTP、RPC、Redis | 等待本对象逻辑责任结算；仅有排空职责的类型提供 `Shutdown` | 网络由宿主收口；RPC 的 `Shutdown` 需要协程消费 |
| config::Watcher | 已获准的当前回调完成；Co/native | 不等待源读取或轮询协程退出 |
| consul::Client | 等已登记操作和专属 HTTP Client 的逻辑结算；Co/native | 不等待 socket 回收 |
| MCP HTTP transport | 完全委托 `http::Server` | 不关闭共享 Engine |
| MCP stdio transport | 等待已接纳请求和输出结算；Co/native | 成功也确认本 transport 的 reader/writer 收尾、sink 卸载和 fd 标志还原，不关闭调用方 fd |
| mongo::MongoClient | 封口、通知 worker 退出并限时等待 native finalizer；Co/native | 成功确认 worker 已 join、lease 已归还；重复 `Close` 不打断此等待，等待取消不会取消回收 |
| mongo::Cursor / Session / ChangeStream | 只提供 `Close(reason)`，异步请求所属 worker 释放句柄 | 不等待释放；`Collection::Close()` 仍仅封本句柄 |
| net::IAcceptor / net::TcpServer | `StopAccepting()` 停接纳；不承载 `CloseOptions` | `AcceptingStopped()` 只确认接纳侧收口 |
| net::Connection / net::IConnection | 无业务排空责任，不支持 Graceful | Immediate 可选 `wait_release`；等待限受管协程 |
| net::Engine | 只支持 Immediate、不等待 | `Run()` 返回后由宿主检查 `Stopped`，若仍为 `Closing` 则按[宿主契约](native-lifecycle-seam-contract.md#4-关闭与回收)重试 |

net 返回 `std::error_code`，协议 adapter 返回 `result<void>`；不强行合并错误层。连接 `Close(options, native_reason)` 保留原生首因；连接和 Engine 在副作用前拒绝任何显式 `options.reason`（即使消息为空），返回 `invalid_argument`。Engine 无业务排空或独立 runner；`wait_release` 与现有「主任务完成才关闭宿主」存在自依赖，因此在副作用前明确拒绝该参数，不创建 reaper/runner 或隐式等待 HostGate。此能力限制须由集成方独立确认，不能把 Engine 非等待成功当作物理回收。

要求物理记账的 adapter 使用 `net::DialAccess::Connect(ISource&, Address const&, WaitOptions const&, PhysicalDialBudget const&)`。来源必须通过 `IPhysicalDialSource::ConnectPhysical(Address const&, WaitOptions const&, PhysicalDialReservation)` 显式接管 move-only 预留，并在成功结果中提供真实 owner `Connection` 的 `transport`。`SupportsTransportHandoff()` 是 TLS 拨号前的能力门，返回 false 时不发起内层拨号。TCP/TLS 与显式实现该 capability 的包装器沿调用链转交预留。普通 `ISource::Connect` 保持原二元结果和行为。

未交付时，预留到 net owner 实际回收才归还；失败只返回错误和空连接。物理 capability 的最外层成功交棒通过 `PhysicalDialResult::reservation` 明确归还，连接物理状态仍由 `IConnection::IsReleased()` 确认。没有 capability 的自定义来源仍可用于普通 Connect，要求物理保证的 adapter 则在拨号前拒绝，不推断包装器归属。

测试可通过 detail `EngineTestAccess::ArmFault(engine, FaultPoint::ConnectOwnerAllocation)` 在 owner 已取得连接 fd、尚未构造并登记 `Connection` 时注入一次 `std::bad_alloc`。该点只匹配出站 `ConnectOp`，由 `AdoptFdOnOwner` 的同一异常出口关闭 fd、发布一次失败并完成 pending 回收，accept 不消费此故障。

### TCP/TLS 连接：一次调用指定是否等待

`IConnection` 不单独暴露 `WaitClosed` 成员。请求者和观察者都使用 `Close(options)`，但不能因为观察者在等，就替它发起关闭：

| 调用 | 发起关闭？ | 成功返回说明什么？ |
|---|---|---|
| `conn.Close()` | 是 | 已请求封口，不等终态 |
| `conn.Close(net::ConnectionCloseOptions::WaitClosed(wait))` | 是 | 已观察到逻辑关闭；无需先 `Close()` 再等待 |
| `conn.Close(net::ConnectionCloseOptions::ObserveClosed(wait))` | 否 | 已观察到其他调用方或 owner 导致的逻辑关闭；超时不封口，不改首因 |
| `conn.Close(options)`，其中 `options.wait_release = true` | 是 | 在原有有限绝对期限内确认底层资源已回收 |

同一次主动调用等待超时或取消，不撤回已发出的关闭请求。`IsClosed()` 仍是不挂起、无副作用的状态采样；逻辑关闭不等价于物理回收。上述连接专用选项不改变 HTTP、RPC、Redis 等上层模块的关闭合同。

旧 `legacy client` 与 `mongo::Collection` 保留各自的 `Close()` / `IsClosed()`，不是 owner 的第二条控制面。旧客户端仅在原生宿主等待已发布资源的物理回收，集合句柄只封自己的接纳；以各自头文件的执行域和状态承诺为准。socket `Shutdown` 是读写半关闭，不释放 fd，不替换为 Close。

移除公共基类 `ICoCloseable`：同一签名不能保证不同资源在相同执行域、相同时机完成回收。直接调用具体类型的方法不变；原来接收该基类的代码改用具体类型，框架组件通过自身生命周期钩子收口。依赖旧公共头或继承关系的代码须迁移，并重新编译受影响的使用方。

## 4. HTTP 请求与响应所有权

- 每连接唯一 reader/parser，拥有 pending 字节与解析状态；接纳前同时保留连接内槽位和全局额度，不足则背压。
- 每个已接纳请求一个执行任务，拥有 IncomingRequest、Response/ResponseBody 与序号。handler 可重叠执行，不直接写 socket。
- 每连接唯一 writer/sequencer，按读序写响应，是唯一拉取流式 ResponseBody 的角色；不承诺 handler 副作用执行顺序。
- inflight 从接纳开始，直到回复写终态或明确放弃才结算；handler 返回本身不减 inflight。放弃时仍存活的任务保留额度到退出。
- 写失败、断连或 Immediate 令所有未写序号明确失败/放弃并唤醒等待者，不重试、不重排；流源至少保活至写终态或取消，Cancel 恰好一次。
- 请求数、队列、字节与流时长均有界；完成响应发布入队前校验字节上限，writer 保留防御性校验。
- `Shutdown` 到期保留连接、响应与任务责任；组件不把逻辑结算冒充物理回收。

## 5. 验证与消费

仍承诺本对象物理等待的旧入口使用 `wait_release=true` 和有限 deadline；已迁移的 adapter 由网络宿主确认物理回收。非法组合、副作用前域拒绝、自等待、首因、显式升级、超时保留责任与真实物理终态分别验证；并发用例先用屏障证明进入目标阶段。真实 Redis/Mongo/Consul 后端未运行时不可标为 Passed。