# ADR 0031：客户端请求与传输状态分离

状态：已采纳。出站请求与 [ADR 0011](0011-http-client-failure-connect-contract.md) 的失败、建连契约配合使用。

## 背景

`PreparedRequest` 要求调用者同时维护 URL、报文目标、地址和默认 Host。构造后修改 URL 会使这些派生值失效。Router 的 `http::Request` 则携带入站上下文和路径参数，不适合作为出站请求。

## 决定

- `http::ClientRequest` 只持有方法、绝对 URL、请求选项和正文。直接构造不继承客户端的默认头和查询参数；需要默认值时用不挂起的 `BuildRequest` 合并一次。
- `http::Client` 负责最终校验、地址与报文派生、期限和连接租借。`Get/Post/Request/Send` 只提供协程入口，走同一条发送路径。连接来源由宿主注入，连接池属于各自的 Client。
- `http::Response` 是已读完的响应值，不持有连接。只有完整且允许复用的连接才归池，失败不自动重放。

## 取舍

为允许构造后编辑，发送时重新解析最终 URL，不缓存派生状态，也不信任构造时的校验结果。旧类型不作别名保留；源码迁移和两种构造方式见 [HTTP 指南](../guides/http-net.md#出站请求)。
