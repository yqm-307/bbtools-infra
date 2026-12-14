# ADR 0032：退役根命名空间的旧网络接口

状态：已采纳。取代 ADR 0002、0005 中涉及下列类型的设计。属于源码不兼容变更，迁移后需重新编译，不保留兼容别名。

## 决定与迁移

根命名空间只保留各模块实际共享的网络装配值和调用上下文。旧标记基类不提供网络能力；旧报文与读写类型也不是现役协议栈的输入输出。按调用意图迁移 `bbt::infra` 下的旧名称：

| 删除项 | 迁移方式 |
| --- | --- |
| `<bbt/infra/ICoNetwork.hpp>`、`ICoNetwork` | 仅需对象身份时使用 `bbt::coroutine::ICoObject`；需要网络能力时直接依赖相应角色接口。 |
| `HttpRequest`、`HttpResponse`、`HttpHandler` | 出站用 [HTTP 客户端](../guides/http-net.md#出站请求) 的快捷入口或 `http::ClientRequest` + `Send`，返回 `http::Response`。入站用 `http::IncomingRequest`、`http::Response` 和 `http::ServerHandler`；`http::Request` 是 Router 上下文。 |
| `TcpEndpoint`、`SocketAddress` | 用 `net::Address` 装配具体拨号或监听入口。上层监听配置仍用 `ListenAddress`。 |
| `MutableBytes`、`ConstBytes` | 按具体读写签名传缓冲区或字节参数，重新核对挂起期间的所有权与有效期。Mongo BSON 的 `MutableBytes()` 方法不变。 |
| `IoState`、`IoProgress`、`IoResult`、`DatagramRead` | 按 `net::IConnection` 或 `net::NativeSocket` 的实际结果处理；`net::IoResult` 不变。原生数据报可用 `ReceiveFrom`，没有等价的高层 UDP 入口。 |

`<bbt/infra/NetworkTypes.hpp>` 仍提供 `CallOptions`、`NetworkLimits` 及上限常量、`ValidateNetworkLimits`、`ListenAddress`、`IncomingCallContext`。不迁移这些声明，也不改变调用期限和额度语义。
