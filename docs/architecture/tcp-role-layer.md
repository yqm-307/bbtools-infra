# TCP 连接角色层

协议代码只依赖 `ISource` 或 `IAcceptor`，不以低层 `Engine`、raw `Connection` 或 Engine-local 连接 ID 表达业务会话。

`ISource::IsRunning()` 和 `IsStopped()` 只提供执行域状态观察，用于保持协议错误分类，不交付执行设施或改变连接责任。

```text
宿主 ──装配并推进──> Engine ──owner──> Reactor / listener / NativeSocket
  └──装配──> TcpClient / TcpServer ──复用──> 同一代 Engine
协议会话 ──依赖──> ISource / IAcceptor ──交付──> ICoConnection + ReclaimReceipt
```

| 层 | 责任 |
| --- | --- |
| 资源与执行 | `NativeSocket` 持有 fd；`Engine` 和 Reactor owner 推进 I/O、管理 listener 与有界 handoff，并负责物理清理。宿主配置并运行唯一的 Engine，负责最终 `Close` 和收口。 |
| 连接 | `ICoConnection` 提供可靠字节流、背压、关闭和状态观察。TCP 实现 `CoTcpConnection` 只转发到原有连接状态。 |
| 角色 | `TcpClient` 在现有 Engine 上拨号，`TcpServer` 接收已接纳的连接；两者都不创建线程、Reactor、`io_context` 或新的等待机制。 |
| 协议 | 会话接管交付后的连接，负责分帧、握手、请求匹配、池化、重试以及会话关闭。 |

## 装配与等待

宿主向两个 TCP 角色注入既有 Engine。通过 `TcpServer::EnableAcceptHandoff(capacity)` 在 `Run` 前配置有界交付槽位，再由宿主在原生控制域运行 `Engine::Run`。需要同时使用 source 和 acceptor 的消费方，用 `GetDomain().SameDomain(...)` 比较装配身份；默认、失效或不同代的身份不能通过。同域不是启动或可用性保证。组合适配器应转发其底层角色的身份。

`Connect` 接收本次的目标地址，不自行解析主机名、切换地址或重试；`Accept` 从既有 handoff 取得连接。两者只能在受管协程内调用，非法调用域在快路径和网络副作用之前拒绝。绝对期限由原始 `WaitOptions` 传入，取消来自调用协程本身；不额外等待或续期。

## 关闭与物理回收

`StopAccepting` 封掉接纳入口，不等待物理完成。TCP 的 `Close(Immediate)` 复用同一接纳封口：唤醒等待者，由 owner 收口 listener 及未交付连接。`AcceptingStopped()` 只证明 listener 已物理关闭、handoff 已封口且等待者已唤醒，不代表所有连接已释放。两种入口都不停止出站拨号或关闭已交付连接。接纳角色不接受 `Graceful`、`wait_release` 或协议关闭原因；协议会话负责自己的排空，宿主另行负责整个 Engine 的关闭。参见[关闭契约](close-options-contract.md)。

成功交付非空的 `ICoConnection` 和有效回收凭据；会话须显式关闭连接，丢弃视图不会关闭它。失败不交付连接。提交前拒绝和 TCP 接纳失败返回无效凭据（`Released()` 为 true，表示没有本次已提交的责任）；TCP 拨号一旦获准提交，即使随后超时、取消或失败，也保留有效凭据，由原 owner 收口未交付资源。成功后的 `connection->IsReleased()` 和 `reclaim.Released()` 来自同一份 owner 记录；只有 fd 真实关闭、owner 完成清理后才为 true。返回、逻辑 `Closed` 或接纳停止都不是物理释放凭据。
