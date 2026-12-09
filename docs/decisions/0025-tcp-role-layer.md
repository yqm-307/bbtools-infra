# ADR 0025：协议通过角色消费连接

状态：已决策，实施候选待独立审查。

## 与既有决策的关系

本 ADR 修订 [0010「冻结公共面与迁移」](0010-gnet-network-foundation.md) 和
[0012「协程连接成员接口」](0012-icoconn-member-interface.md) 中关于协议消费边界的描述。
`Engine::CoAccept`/`Engine::CoDial` 仍保留低层 `Engine::TcpResult`，协议层通过
`TcpClient`/`TcpServer` 的角色接口取得本 ADR 定义的通用 `ConnectionResult`。
因此旧 ADR 中的 `ConnectionResult` TCP 值句柄描述只适用于低层 Engine 结果，不能作为协议层契约。

## 决定

用 `ISource` 和 `IAcceptor` 表达出站与入站的交付职责。`ConnectionResult` 持有 `std::shared_ptr<ICoConnection>` 和既有 `ReclaimReceipt`，不暴露 TCP 实现或 Engine-local ID。需要组合两个角色时比较非拥有的执行域身份，不公开 Engine。TCP 角色复用宿主配置的 Engine，不新增执行设施；接纳封口不收回已经交付给会话的连接。

## 取舍

协议直接持有 `TcpClient` 或 `TcpServer` 会在替换传输时再次改动协议 API；按传输穷举的 `variant` 也有同样问题。通用注册表则引入不需要的运行时装配与生命周期。两个窄接口允许后续组合适配，而不提前实现 TLS 或改变协议池和关闭策略。

## 迁移

角色交付结果不再是 TCP 值句柄；调用方通过连接接口读写、关闭和观察，使用自己的会话或租约标识符记账。底层 Engine 的 TCP 结果与角色结果分开，协议不得直接调用低层拨号或接纳入口。等待、所有权和物理回收的当前语义见 [TCP 连接角色层](../architecture/tcp-role-layer.md)。
