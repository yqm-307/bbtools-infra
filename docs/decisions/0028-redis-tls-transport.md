# ADR 0028：Redis 复用 net 的 TLS 角色层

状态：已实施，未合入。

## 决策

Redis 只在 `ISource` 交付 `IConnection` 后运行协议握手。宿主可注入 `net::TlsSource`，也可用 `RedisHandshake::tls` 从普通 TCP source 装配同一个 TLS 角色；双重配置拒绝。关闭与待决拨号的物理责任由原 TCP owner 收口，不移交 socket 给 hiredis SSL，也不维护第二套 TLS 实现或构建开关。

身份验证、OpenSSL 依赖和明文前缀记账以 [TLS 角色层](../architecture/tls-role-layer.md) 为准。兼容配置未给 `peer_name` 时使用本次连接的数值 IP（IPv6 scope 不属于证书身份）；显式 DNS 名用于 SAN 验证和 SNI，不触发 DNS 查询。配置客户端身份时使用 TLS 1.2；仅验证服务器时兼容配置也允许 TLS 1.3。没有跳过验证或退回明文的路径。

TCP 拨号、TLS 握手和 Redis AUTH/HELLO/SELECT 共用调用方绝对期限，同时服从 TLS 角色的握手上限。TLS 握手开始前，net 可同步交给 Redis 一个仅用于封口的 TCP 句柄，真正的物理拨号预留仍由 TCP owner 持有。握手失败不产生 Redis 命令提交事实，不回显证书、路径、OpenSSL 错误栈或 AUTH 凭据。成功后 `IConnection::CoWrite` 按完整发出的 TLS 记录结算明文前缀；Redis 按完整命令边界结算，失败后不重放、不迁移 Session。