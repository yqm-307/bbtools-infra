# TCP 连接角色层

协议代码只依赖 `ISource` 或 `IAcceptor`，不以低层 `Engine`、raw `Connection` 或 Engine-local 连接 ID 表达业务会话。

`ISource::IsRunning()` 和 `IsStopped()` 只提供执行域状态观察，用于保持协议错误分类，不交付执行设施或改变连接责任。

```text
宿主 ──装配并推进──> Engine ──owner──> Reactor / listener / NativeSocket
  └──装配──> TcpClient / TcpServer ──复用──> 同一代 Engine
协议会话 ──依赖──> ISource / IAcceptor ──交付──> IConnection（逻辑关闭由连接表达，物理回收由宿主确认）
```

| 层 | 责任 |
| --- | --- |
| 资源与执行 | `NativeSocket` 持有 fd；`Engine` 和 Reactor owner 推进 I/O、管理 listener 与有界 handoff，并负责物理清理。宿主配置并运行唯一的 Engine，负责最终 `Close` 和收口。 |
| 连接 | `IConnection` 提供可靠字节流、背压、关闭和状态观察。TCP 实现 `TcpConnectionHandle` 只转发到原有连接状态。 |
| 角色 | `TcpClient` 在现有 Engine 上拨号，`TcpServer` 接收已接纳的连接；两者都不创建线程、Reactor、`io_context` 或新的等待机制。 |
| 协议 | 会话接管交付后的连接，负责分帧、握手、请求匹配、池化、重试以及会话关闭。 |

## 装配与等待

宿主向两个 TCP 角色注入既有 Engine。通过 `TcpServer::EnableAcceptHandoff(capacity)` 在 `Run` 前配置有界交付槽位，再由宿主在原生控制域运行 `Engine::Run`。需要同时使用 source 和 acceptor 的消费方，用 `GetDomain().SameDomain(...)` 比较装配身份；默认、失效或不同代的身份不能通过。同域不是启动或可用性保证。组合适配器应转发其底层角色的身份。

`Connect` 接收本次的目标地址，不自行解析主机名、切换地址或重试；`Accept` 从既有 handoff 取得连接。两者只能在受管协程内调用，非法调用域在快路径和网络副作用之前拒绝。绝对期限由原始 `WaitOptions` 传入，取消来自调用协程本身；不额外等待或续期。

## 关闭与物理回收

`IAcceptor::Close()` 非阻塞地停接纳、唤醒等待者，不关闭已交付连接。协议服务负责业务排空；网络回收由宿主收口 Engine，参见[关闭契约](close-options-contract.md)。

成功交付非空的 `IConnection`；会话须显式关闭连接，丢弃视图不会关闭它。失败只返回错误与空连接，未交付资源由 net owner 收口。
