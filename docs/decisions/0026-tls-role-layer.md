# ADR 0026：TLS 角色层与 TLS-local 写退役例外

后续决定：[ADR 0028](0028-redis-tls-transport.md) 为只验证服务器的出站连接引入显式 TLS 1.3 选项，不改变默认协议或接纳端。

状态：已决策。TLS-local 退役例外已由用户批准。实现与 TLS 专属用例已接入当前工作区。

## 与既有决策的关系

本 ADR 建立在 [ADR 0025「协议通过角色消费连接」](0025-tcp-role-layer.md) 之上：TLS 同样包装 `ISource` 与 `IAcceptor`，结果仍是 `ConnectionResult`。它不修改 [ADR 0012「协程连接成员接口」](0012-icoconn-member-interface.md) 与 `ICoConnection::Write` 对普通 TCP 的承诺，只在 `ICoConnection::Write` 中补充 TLS 绑定连接的例外段落。

## 决定

1. `TlsSource` 与 `TlsAcceptor` 分别包装 `ISource` 与 `IAcceptor`，下层必须交付 `CoTcpConnection`。协议层不感知 TLS 或 OpenSSL。
2. 不引入第二执行域。握手与写在调用者的受管协程中执行，复用原 TCP owner（由既有 `ReactorDriver` 推进）与 `CoWaiter`。
3. OpenSSL 是 `bbt_infra_net` 的 `PRIVATE` 依赖，公共头不包含 OpenSSL 类型。
4. 协议参数固定为 TLS 1.2、ECDHE 加 AES-GCM，禁用重协商、压缩与会话票据。客户端必须给出 `server_name`，校验证书链与主机名（只比对 SAN）。客户端可提供 mTLS 身份，服务端通过 `client_ca_file` 要求并验证客户端证书。
5. 每次握手使用独立的有限 `handshake_timeout`，默认 5 秒，并遵守调用方更早的期限。`TlsAcceptor` 内部的 50 ms 轮询只用于下层接纳，HTTP、RPC 通过无期限的 `Accept()` 等待新连接。
6. 写路径分两段：
   - 加密前失败（容量、等待、取消、超过单记录上限）不改变 SSL 状态，连接不停用。多记录 `Write` 中，即使前面的记录已完整发送，下一次 `SSL_write` 前等待超时或取消后，连接仍可继续使用。返回值 `n` 计入已完整发送记录的明文字节数。
   - 加密后的任何超时、取消、传输错误或记录未发完，都永久停用该 TLS 流，且不得在同一流上重试。
7. **TLS-local 退役例外**：第 6 条的加密后停用，仅适用于 TLS 绑定的连接。普通 TCP 写保持「超时与取消撤销未发后缀，连接可用」的既有语义。
8. 握手失败或选项错误时，TCP 连接被关闭，不交付连接；原 TCP 回收凭据保留。接纳时对端重置、断管、异常 EOF 或提前 `close_notify` 归为 `protocol_error`。HTTP、RPC 在携带有效回收凭据的 `protocol_error` 或握手超时后继续接纳。无效服务端配置返回 `invalid_argument`，底层运行时与接纳错误仍封口。不自动重试，不降级为明文。
9. 裸 TCP EOF 未认证 `close_notify` 时映射 `protocol_error`。握手完成后的 `SSL_ERROR_ZERO_RETURN` 映射正常 `Eof`。TLS Immediate `Close` 跳过 `close_notify`。
10. `WaitClosed` 只观察逻辑关闭，`IsReleased` 与 `ReclaimReceipt::Released()` 只观察物理回收，两者不互相替代。

## 取舍

- **TLS 作为 Engine 的第二执行域**：否决。它违背「没有第二运行时」，并引入新的生命周期与关闭路径，与 TCP 角色层的单一 owner 冲突。
- **把加密后退役推广到全部 TCP 写**：否决。它会改变既有 TCP 契约，破坏 `ICoConnection::Write` 中关于撤销与连接可用性的承诺，也超出用户批准的范围。
- **加密后允许续写或重发同一 TLS 流**：否决。SSL 序列号已推进，半条记录无法安全续写，续写会破坏记录完整性。
- **把 DNS 解析放入 `TlsSource`**：否决。DNS 是阻塞路径，TCP 角色层已明确不解析主机名，因此 TLS 层也不解析。若需要，须单独决策。
- **在构造时报告 TLS 选项错误**：当前未采用。选项错误在 `Connect` 或 `Accept` 时返回，且发生在 TCP 建连之后。这会建立随即关闭的 TCP 连接，见下方未决项。
- **支持 TLS 1.3、ALPN、会话恢复**：本次不做。每项都需要单独的协议与安全决策。

## 后果

- 协议会话拿到的 TLS 连接与 TCP 连接使用同一套关闭、等待与回收语义。它需要处理的新增终态只有 TLS 流的永久停用。
- 构建依赖增加：`bbt_infra_net` 现在要求 OpenSSL 1.1.1 或更高版本的开发包。
- 同流不可重试：协议层若要在 TLS 失败后重试，必须重新 `Connect` 或 `Accept`，不能沿用原流。

## 未决项（需用户或父会话决定，本 ADR 不替其决定）

1. **OpenSSL 新依赖**：仓库规则要求新依赖须先获用户授权（见 `AGENTS.md` 的授权门禁）。本次交付输入中没有该授权记录，因此只说明它是当前实现的依赖，不声称已获批准。
2. **选项错误的时机**：当前在 TCP 建连之后报告，已建立的 TCP 连接随即关闭。是否改为构造时或建连前拒绝，待决定。
3. **TLS 专属用例**：当前测试面包含 20 个 `net.tls.*` 用例和 HTTP、RPC、Redis 各 1 个 TLS 往返用例。传输层用例覆盖 mTLS、握手边界、EOF/close_notify、多记录写入和物理回收。
