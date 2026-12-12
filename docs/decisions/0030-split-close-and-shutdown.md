# ADR 0030：分离立即关闭与有期限的收口

状态：已采纳，取代 [ADR 0023](0023-single-close.md)。实际入口与执行域以[关闭控制面契约](../architecture/close-options-contract.md)为准。

## 背景

把立即封口、业务排空和底层物理回收放进同一个选项对象，会让不同对象暴露它们不能兑现的组合。尤其是网络 adapter 能结束自己的业务责任，但不拥有共享网络执行域，也不能用连接和监听状态代替宿主的同代收口。

## 决定

- 借鉴 [Boost.Asio 的 socket 关闭](https://www.boost.org/doc/libs/latest/doc/html/boost_asio/reference/basic_stream_socket/close.html)与 [acceptor 关闭](https://www.boost.org/doc/libs/latest/doc/html/boost_asio/reference/basic_socket_acceptor/close.html)的对象边界：关闭连接不会排空业务；关闭 acceptor 不关闭已交付连接。infra 的 `Close` 是向 owner 发出不挂起的关闭请求，并不承诺在调用线程关 fd。
- 借鉴 [Go `net/http.Server` 的 `Close`/`Shutdown` 区分](https://pkg.go.dev/net/http#Server)：上层有排空职责才提供 `Shutdown(deadline, reason)`；非法域、自等待与无限期限在封口前拒绝，超时不强杀、不释放未结算责任。Mongo owner 的 `Shutdown` 等自己的线程收尾，不等共享 Engine。
- net 连接只提供立即 `Close(reason)`，保留原生首因，不新增 TCP `SHUT_WR` 或 TLS `SSL_shutdown` 状态机。`ISource` 只交付连接，不新增另一套物理拨号能力。`TlsDialHook` 只负责 TLS 配置预检与握手前 transport 交接。
- `Engine::Shutdown()` 只停监听和接纳，不等待，不封出站拨号或已交付连接；它不同于 Go HTTP Server 的业务排空。`Engine::Close()` 请求整代封口。宿主等待 `Run()` 返回并确认 `Stopped`，若仍为 `Closing`，按宿主契约在原生线程调用 `FinalizeNative()`。这是网络唯一的公开最终回收凭据；连接和 listener 的回收标记只供 owner 内部使用。

## 取舍

不保留兼容重载、外部物理回收票据或单连接等待。要优雅收尾，调用方先按协议完成业务交换，再关闭连接；跨组件排空由上层组织，宿主最终关闭网络。这避免了通过另一个等待入口重新耦合上层 adapter 和网络 owner。

## 实证量化

阶段 5 汇总 PR A–D 后填写：公共关闭入口及遗留类型减少量、各阶段非 live/perf 与重点并发回归、实测覆盖边界。未测指标不作结论。
