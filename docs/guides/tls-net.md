# TLS 角色指南（bbt::infra::net）

> 状态：TLS 角色层、mTLS、握手超时与回收回归已接入当前测试面。写语义与生命周期的细节见 [TLS 角色层](../architecture/tls-role-layer.md)，决策见 [ADR 0026](../decisions/0026-tls-role-layer.md)。

## 职责

- 包装 TCP 角色，提供 TLS 握手与记录加解密。对协议暴露的仍是 `ISource`、`IAcceptor` 与 `IConnection`。
- 握手与读写只能在受管协程中调用。
- 不负责 DNS 解析、重试、重连、连接池、ALPN、TLS 1.3。

## 公共接口

```cpp
// bbt/infra/net/TlsSource.hpp
struct TlsClientOptions {
    std::string server_name; // 必填：DNS 名或数值 IP
    std::string ca_file;     // 为空时使用系统信任库
    std::string certificate_chain_file; // 可选：mTLS 客户端 PEM 链
    std::string private_key_file;       // 与上项同时设置，PEM 未加密私钥
    std::chrono::milliseconds handshake_timeout{std::chrono::seconds{5}};
};
class TlsSource final : public ISource {
public:
    TlsSource(std::shared_ptr<ISource> source, TlsClientOptions options);
    ConnectionResult Connect(const Address& address, const bbt::coroutine::WaitOptions& options = {}) override;
    // IsRunning、IsStopped、GetDomain 转发给下层 source
};

// bbt/infra/net/TlsAcceptor.hpp
struct TlsServerOptions {
    std::string certificate_chain_file; // 必填：PEM 证书链，叶证书在前
    std::string private_key_file;       // 必填：PEM 私钥，不支持加密私钥
    std::string client_ca_file;         // 非空时要求并验证客户端证书
    std::chrono::milliseconds handshake_timeout{std::chrono::seconds{5}};
};
class TlsAcceptor final : public IAcceptor {
public:
    TlsAcceptor(std::shared_ptr<IAcceptor> acceptor, TlsServerOptions options);
    ConnectionResult Accept(const bbt::coroutine::WaitOptions& options = {}) override;
    // StopAccepting、AcceptingStopped、LocalAddresses、GetDomain 转发给下层 acceptor
};
```

构造时只检查下层是否为空，为空抛出 `std::invalid_argument`。选项错误不在构造时报告。

## 装配

下层必须交付 `TcpConnectionHandle`，即 TCP 角色（`TcpClient` 或 `TcpServer`）。装配方式见 [TCP 连接角色层](../architecture/tcp-role-layer.md)。

```cpp
// 客户端：tcp_source 是交付 TcpConnectionHandle 的 ISource
bbt::infra::net::TlsClientOptions client;
client.server_name = "localhost";     // 必须与证书 SAN 一致
client.ca_file = "/path/to/ca.pem";   // 为空则使用系统信任库
bbt::infra::net::TlsSource source(tcp_source, client);

// 在受管协程内
auto result = source.Connect(address, options);
if (result.error) {
    // result.connection 为空；result.reclaim 无效（见下表）
    return;
}
auto conn = result.connection; // IConnection，读写关闭与 TCP 视图一致
auto [n, err] = conn->CoWrite(payload, options); // n 为完整记录的明文字节数
```

```cpp
// 服务端
bbt::infra::net::TlsServerOptions server;
server.certificate_chain_file = "/path/to/server.pem";
server.private_key_file = "/path/to/server.key";
bbt::infra::net::TlsAcceptor acceptor(tcp_acceptor, server);

// 在受管协程内
auto result = acceptor.Accept(options);
```

## 错误

所有 TCP 已交付后的失败，都会以该错误关闭 TCP 连接，结果中的连接为空，`reclaim` 无效。

| 情形 | `error` | 连接 | `reclaim` |
|---|---|---|---|
| 非受管协程调用 `Connect` 或 `Accept` | `operation_not_permitted`（TCP 未发起） | 无 | 无效，`Released()` 为 true |
|| 下层不交付 `TcpConnectionHandle` | `operation_not_supported` | 无 | 无效 |
|| `server_name` 为空或含 NUL；`ca_file` 含 NUL | `invalid_argument`，TCP 建连之后报告 | 无 | 无效 |
|| 证书或私钥路径为空或含 NUL | `invalid_argument`，TCP 接纳之后报告 | 无 | 无效 |
|| CA、证书链或私钥加载失败 | `TlsAcceptor` 为 `invalid_argument`，`TlsSource` 为 `protocol_error` | 无 | 无效 |
|| 证书校验失败或主机名不匹配 | `protocol_error`，不区分细节 | 无 | 无效 |
|| 接纳时对端重置、断管、异常 EOF 或提前 `close_notify` | `protocol_error` | 无 | 无效 |
|| 握手超时或取消 | 原等待错误码 | 无 | 无效 |
|| 其它 OpenSSL 失败 | `protocol_error` | 无 | 无效 |
| 下层 TCP 失败 | 原 `std::error_code` | 无 | 按 TCP 角色规则 |

握手失败后不会自动重试，也不会降级为明文。HTTP、RPC 在逐连接 `protocol_error` 或握手超时后继续接纳。配置、容量、内存和底层接纳或运行时错误会结束接纳循环。需要再次尝试时，调用方应重新 `Connect` 或 `Accept`。`handshake_timeout` 默认 5 秒，独立于 `TlsAcceptor` 内部的 50 ms 接纳轮询，也受调用方更早的期限约束。

## 关闭与回收

- `Close()` 默认为 Immediate 且不等待。TLS 立即封口，不发送 `close_notify`，之后由 TCP owner 收口。
- `Close` 只接受 Immediate 模式且不带协议原因；其它模式（如 `Graceful`）或带原因的调用，在封口前返回 `invalid_argument`。
- `wait_release=true` 要求受管协程与有限期限，等待的是物理回收。
- 用 `Close(net::ConnectionCloseOptions::WaitClosed(wait))` 发起关闭并等逻辑终态；只想观察对端或其他调用方引发的关闭，用 `ObserveClosed(wait)`，不会退役 TLS 流。两种逻辑等待都不证明物理回收。
- `IsReleased()` 与 `reclaim.Released()` 表示 fd 已关闭且 owner 清理完成。
- `Close()` 使用 Immediate 模式时跳过 `close_notify`。因此对端收到未认证的 TCP EOF 会得到 `protocol_error`。只有收到 TLS `close_notify`，即 `SSL_ERROR_ZERO_RETURN`，才映射为正常 `NetErrc::Eof`。

## 写入

- `CoWrite` 的 `n` 是已完整交给内核的记录所对应的明文字节数之和，与 TCP 的字节前缀单位不同。
- 加密前的等待失败（容量、超时、取消）不停用连接，可以重试，包括多记录 `CoWrite` 已经完整发送前面记录之后等待下一条记录的情况。
- 加密后的任何失败，包括超时、取消、传输错误与记录未发完，都永久停用该流，不得在同一流上重试。需要新的连接时重新 `Connect` 或 `Accept`。
- `AsyncWrite` 每次只接纳一条记录。超过单记录上限返回 `no_buffer_space`。成功只表示接纳，发送失败会使连接关闭。

## 不支持，不要假设

- DNS 解析与主机名选址。`Connect` 的 `address` 必须是数值地址，`server_name` 只用于证书校验与 SNI。
- ALPN 与 HTTP/2。
- TLS 1.3、会话票据与恢复、重协商、压缩。
- QUIC 与 DTLS。
- 加密私钥。
- 同流重试与自动重连。

## 构建与测试

- 需要 OpenSSL 1.1.1 或更高版本的开发包。本次在 OpenSSL 3.5.5 下完成构建与测试验证。
- 当前测试面包含 20 个 `net.tls.*` 用例和 HTTP、RPC、Redis 各 1 个 TLS 往返用例。传输层用例覆盖角色握手、mTLS、握手超时/取消、EOF 与 `close_notify`、多记录写入与物理回收。
- 测试证书由测试自己生成到临时目录，只以路径传入，用后删除。仓库不保存私钥或测试证书。
- 仍未覆盖的场景见 [TLS 角色层](../architecture/tls-role-layer.md) 第 12 节。
- 本地验证的范围与命令遵循 [开发指南](development.md)。
