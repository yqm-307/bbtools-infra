# TLS 角色层

> 状态：实现与 TLS 专属用例已接入当前工作区。组件用法见 [TLS 角色指南](../guides/tls-net.md)，决策见 [ADR 0026](../decisions/0026-tls-role-layer.md)。下层 TCP 角色的基线见 [TCP 连接角色层](tcp-role-layer.md)。

协议代码仍只依赖 `ISource` 或 `IAcceptor`。TLS 通过包装这两个角色接口接入，协议看到的是 `IConnection` 与 `ConnectionResult`，不接触 OpenSSL 或 TCP 实现。

```text
协议会话 ──依赖──> ISource / IAcceptor
                       ▲ 包装
TlsSource / TlsAcceptor ──下层必须交付──> ISource / IAcceptor（TCP 角色）──> TcpConnectionHandle
       │ 交付
       └──> IConnection（TLS 视图，IsReleased 观察 TCP owner）
```

## 1. 组合

- `TlsSource` 实现 `ISource`，`TlsAcceptor` 实现 `IAcceptor`。两者的构造参数是下层角色与 TLS 选项，下层为空时抛出 `std::invalid_argument`。
- 下层必须交付 `TcpConnectionHandle`（实现中以 `dynamic_pointer_cast` 检查）。否则结果为 `operation_not_supported`，已交付的连接被关闭。
- 生命周期与身份转发给下层：`TlsSource` 转发 `IsRunning`、`IsStopped`、`GetDomain`；`TlsAcceptor` 转发 `StopAccepting`、`AcceptingStopped`、`LocalAddresses`、`GetDomain`。`AcceptingStopped` 只用于确认 listener 的物理收口。
- 物理拨号中，预留在 TLS 握手前交回 TCP owner；成功交付 `IConnection` 时再归还给 adapter，握手失败则由 TCP owner 清理后释放。需要中断握手的内部 adapter 可同步登记仅用于 Close 的 TCP 句柄，不接管读写或预算。

## 2. 没有第二运行时

不变量：TLS 不引入线程、Reactor、`io_context`、Engine 或其它执行域。

- 握手与写的每一步都在调用者的受管协程中执行。等待使用既有的 `CoWaiter`（`CreateWaiter` 加 `WaitWithCallback`）和连接内的 `WaitSet`。
- TLS 不持有独立的 fd 或 owner。它使用下层 `TcpConnectionHandle` 引用的同一个 `Connection` 实体，底层 I/O 仍走原 TCP 路径。
- `bbt/infra/net/detail/TlsConnectionHandle.cc` 中没有 `std::thread`、`io_context` 或 Reactor 的直接引用（grep 核对）。
- 同域：组合方用 `RoleDomain::SameDomain` 比较身份。同域不表示域已启动或仍接纳新操作。

## 3. OpenSSL 依赖边界

- `bbt/infra/net/CMakeLists.txt` 中 `find_package(OpenSSL 1.1.1 REQUIRED COMPONENTS SSL)`，并把 `OpenSSL::SSL` 列入 `bbt_infra_net` 的 `PRIVATE` 依赖。这一条件对整个 `bbt_infra_net` 生效，即使不使用 TLS，构建也需要 OpenSSL 开发包。
- OpenSSL 头只在 `detail/TlsConnectionHandle.cc` 中包含。公共头 `TlsSource.hpp`、`TlsAcceptor.hpp` 不含 OpenSSL 头，也不暴露 `SSL`、`SSL_CTX` 等类型，`TlsContext` 只前向声明。
- 静态库的 `PRIVATE` 依赖按 CMake 语义在链接期传递，头文件不传递（未单独验证）。
- 验证版本：OpenSSL 3.5.5 通过当前构建与测试。1.1.1 是 CMake 下限，未在本环境测试。

## 4. 握手与对端校验

客户端（`TlsSource`）：

- `server_name` 必填；为空或含 NUL 时返回 `invalid_argument`。`ca_file` 为空时使用系统默认信任库，否则加载该 PEM CA 文件，加载失败为 `protocol_error`。
- 始终 `SSL_VERIFY_PEER`。`server_name` 是数值 IP 时用 IP 校验，且不发送 SNI；是 DNS 名时用 `SSL_set1_host` 校验并发送 SNI。
- 主机名只比对 SAN，不回退到 CN（`X509_CHECK_FLAG_NEVER_CHECK_SUBJECT`），部分通配符匹配被禁止（`X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS`）。
- 不做 DNS 解析。`Connect` 收到的是已解析的数值地址，`server_name` 只用于证书校验与 SNI。

服务端（`TlsAcceptor`）：

- 加载 PEM 证书链与私钥，并用 `SSL_CTX_check_private_key` 校验配对。无效路径、加载失败或配对失败返回 `invalid_argument`。不支持加密私钥。
- 客户端启用服务端证书与 SAN 校验。服务端默认不要求客户端证书，设置 `client_ca_file` 时启用并校验 mTLS 客户端证书。

两端默认 TLS 1.2，套件限定为 ECDHE 加 AES-GCM（SHA256 或 SHA384），不启用重协商、压缩或会话恢复。仅不配置客户端证书的出站角色可用 `allow_tls13` 同时允许 TLS 1.3（AES-GCM 或 ChaCha20-Poly1305）；若 TLS 1.3 对端要求客户端证书则握手失败，不在认证未确认时交付应用连接。没有 ALPN。

- 握手循环（`Handshake`）：每一轮先检查独立的 `handshake_timeout`（默认 5 秒）与调用方更早的期限。OpenSSL 需要输出的记录经同一写路径发送；需要输入时经下层 TCP `CoRead` 读取密文后喂给 OpenSSL。`TlsAcceptor` 在下层接纳时内部使用 50 ms 轮询。HTTP、RPC 使用无期限的 `Accept()` 等待，握手仍有独立的有限预算。

- 超时与取消按原等待错误码返回。
- OpenSSL 的其它失败（证书链、主机名不匹配、版本或套件不匹配等）统一映射为 `std::errc::protocol_error`，不暴露 OpenSSL 细节。
- `TlsAcceptor` 将握手期间的对端重置、断管、异常 EOF 或提前 `close_notify` 归为 `protocol_error`。`TlsSource` 的错误映射沿用原行为，包括 `SSL_ERROR_ZERO_RETURN` 返回 `NetErrc::Eof`。HTTP、RPC 在 `protocol_error` 或握手超时后继续接纳。配置、内存、容量、底层接纳、运行时及显式封口错误保持独立。
- 下层错误保留原始 `std::error_code`。

公共 TLS 来源保持先拨 TCP、再报告 TLS 配置或握手错误；已交付的 TCP 连接随即关闭，不会交付半握手的 TLS 视图。自行装配 TLS 配置的 adapter 可通过内部预检在拨号前拒绝该配置，不改变公共来源的错误分类与行为。

## 5. 写结果：加密前与加密后

分界点是当前记录是否推进了 SSL 状态。`Encrypt` 调用 `SSL_write` 产生一条记录即推进状态。该记录的提交或发送此后若失败，TLS 流不能安全续写。

| 阶段 | 典型情形 | 对连接的影响 | 返回的 n |
|---|---|---|---|
| 加密前，本次调用尚无已加密记录 | 非受管协程；空数据（成功，n 为 0）；`MaxFragment()` 为 0；`AsyncWrite` 超过单记录上限；容量等待超时或取消；`TlsAdmission` 容量不足 | SSL 状态不变，连接不停用，可重试。`AsyncWrite` 零接纳，返回 `no_buffer_space` 等接纳错误 | 0 |
| 加密前，但本次调用已有记录推进 | 多记录 `CoWrite` 中，下一条记录加密前等待超时或取消 | 返回等待错误，TLS 状态保持可用 | 已完整发送记录的明文 |
| 加密后 | `SSL_write` 之后的提交失败；记录发送超时或取消；传输错误；记录未发完；`AsyncWrite` 加密后的提交失败 | 永久停用，同上 | 已完整发送记录的明文 |

- 多记录 `CoWrite` 中，下一条记录加密前的等待超时或取消不改变 TLS 状态，前面已完整发送的记录保留，连接可继续使用。
- Read 侧不属于写例外：读的等待超时与取消不停用连接（`FinishRead` 原样返回）。裸 TCP EOF 退役并映射为 `protocol_error`，TLS `close_notify` 的 `SSL_ERROR_ZERO_RETURN` 映射为正常 `Eof`。
- `AsyncWrite` 成功只表示库接纳了一条记录。TLS 在该记录被 owner 结算前不加密下一条。发送失败使 owner 关闭连接，可经 `Status()` 与 逻辑关闭等待 观察。

## 6. 明文前缀记账

- `CoWrite` 的 `n` 是已完整交给内核的 TLS 记录所对应明文的字节数之和。它不含记录头、显式 nonce 与 GCM tag；部分发送的记录不计入。
- 与普通 TCP 不同：TCP 的 `n` 是交给内核的字节前缀，TLS 的 `n` 是明文前缀。调用方不能把两者当作同一单位。
- 单条记录的明文上限为 `min(16384, MaxOutboundBytes() - overhead)`；TLS 1.2 的 overhead 是 29 字节（记录头、显式 nonce 与 AEAD tag），TLS 1.3 是 22 字节（记录头、内部类型字节与 AEAD tag）。TLS 1.3 对端请求 `KeyUpdate` 后，下一次写推进先按不含应用数据的控制记录足额占用并交付出口容量，随后在同一活动写内继续原消息；控制记录不计入 `CoWrite` 的明文字节数，`AsyncWrite` 不接纳该次调用。若 SSL 不能产出符合预期的单条记录，则退役，不把控制记录误计为应用数据。
- `CoWrite` 按上限切片，每片一条记录。`AsyncWrite` 不切片，超过上限返回 `no_buffer_space`；与进行中的 `CoWrite` 并发时返回 `no_buffer_space`。

## 7. Owner 栅栏

TLS 绑定后，TCP 连接的写生产者槽位只属于 TLS 记录。`Connection` 中的约束如下：

- 绑定条件（`BindTlsTransport`）：无在途写、接纳为 Open、未请求关闭。绑定后普通 TCP 写被 `SubmitWrite` 拒绝（`operation_not_supported`）。
- 准入（`TlsAdmission`）：关闭已请求、接纳或服务已封口时返回终态原因或 `Closed`。有在途写、待决操作达上限或超过出站上限时返回 `no_buffer_space`。TLS 同一时刻最多一条记录在途。
- 失败（`FailCurrentLocked`）与取消（`CancelWrite`）：对 TLS 记录的失败，包括零字节发送产生的 `io_error`，在同一写锁内调用 `RequestCloseLocked`，接纳转为 Settling，随后完成该操作，并交由既有 TCP 逻辑关闭与物理回收路径收口。
- 发送（`PumpWrites`）：关闭已请求后，待决的 TLS 记录不再发送。
- 因此写失败或取消后，不存在半条记录续发，也不存在关闭后再次提交 TLS 记录的路径。

## 8. 关闭、等待、物理回收与凭据

| 观察点 | 语义 | 不代表 |
|---|---|---|
| `Close()`，默认 Immediate 且不等待 | TLS 先本地标记终态，不输出 `close_notify`；以 `reason` 请求 TCP 立即关闭，原因为空时不补默认值（与 TCP `Close` 一致）；首个原因保留 | 不等待物理回收；不冲刷未发完的写 |
| `Close(wait_release=true)` | 同上，并在 TCP owner 上等待物理回收；要求受管协程与有限期限 | 仅接受 Immediate；其它模式（如 `Graceful`）或协议原因在封口前返回 `invalid_argument` |
| `Close(ConnectionCloseOptions::ObserveClosed(options))` | 等待下层 TCP 的逻辑关闭终态 | 不等物理回收，不消费数据 |
| `IsReleased()` 与 `Status().released` | 底层 fd 已真实关闭且 owner 清理完成 | 不由 逻辑关闭等待 推出 |


`Status()` 在 TCP 投影上叠加 TLS 状态：`readable_bytes` 为 TLS 明文缓冲，`read_eof` 与 `read_error` 来自 TLS 终态；TLS 终态且接纳仍为 Open 时，写状态显示为 Settling。

## 9. 不做同流重试

- `ISource::Connect` 与 `IAcceptor::Accept` 不重试。握手失败后，已交付的 TCP 连接被关闭，调用方需要发起新的 `Connect` 或 `Accept`，即新 TCP、新握手。
- TLS 流进入终态后，同一流的 `CoWrite`、`AsyncWrite`、`CoRead` 都返回该终态错误，不重发，不续写。
- 协议会话若需要重试，属于会话层策略，不属于 TLS 角色层。

## 10. 普通 TCP 行为不变

- 未绑定 TLS 的连接，`SubmitWrite` 的 `tls_record` 为 false 路径、`PumpWrites` 的 TLS 分支、`FailCurrentLocked` 与 `CancelWrite` 的 TLS 分支都只对 `tls_record` 条目生效。普通写的超时与取消仍撤销未发后缀，连接可用。
- `IConnection::CoWrite` 中对 TCP 的承诺保持不变，TLS 例外是其中单独说明的一段。
- 回归证据（由 tls-core 验证交接提供，本次未重跑）：`ctest -R '^net\.(tcp_roles_|reclaim_|co_write_(partial|capacity))'` 14/14 通过。这是 TCP 子集，不是全量。

## 11. 已批准的 TLS-local 退役例外

用户已批准一项例外，并且只作用于 TLS 绑定连接的写路径：加密后的任何超时、取消、传输错误或记录未发完，都永久停用该连接。

它不改变普通 TCP 写的撤销与连接可用性，以及逻辑关闭等待和 `IsReleased` 的观察含义。

## 12. 测试与证书归属

- 测试证书使用 P-256 自签名证书，包含 `localhost` 与 `127.0.0.1` SAN。
- 当前测试面包含 20 个 `net.tls.*` 用例和 HTTP、RPC、Redis 各 1 个 TLS 往返用例。传输层用例覆盖同域校验、证书校验握手、mTLS、40000 字节多记录往返、加密前超时后复用、`AsyncWrite`、握手超时/取消、坏对端后继续接纳、裸 EOF、`close_notify`、两端物理释放和主机名不匹配。
- 仍未覆盖，不得声称：Close 与 Write 同时发生时的胜负顺序；双向饱和；应用写在途期间 SSL 引擎读写并行下的压力表现（实现已串行化，未压测）；中间证书链与独立致命 TLS alert 注入。

## 13. 明确不支持，不得由此推断

- DNS 解析与主机名到地址的选择。
- ALPN 与 HTTP/2。
- QUIC、DTLS，以及 UDP 上的 TLS。
- TLS 1.3 接纳端或客户端认证、会话恢复、重协商、压缩。
- 同流重试与自动重连。
- 第二执行域、独立线程或 Reactor。
- 非 Linux 平台、sanitizer、长时压力与性能门槛。
