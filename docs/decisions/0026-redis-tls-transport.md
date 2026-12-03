# ADR 0026：Redis TLS 沿用 net 连接的 socket 所有权

状态：**已实施**（feat-redis 工作区，未合入）。TLS 由 `BBT_INFRA_REDIS_TLS=ON` 显式启用，默认构建保持明文路径。

## 传输选择

使用 OpenSSL 3 的内存 BIO，在 `bbt/infra/net/detail/TlsClientStream.*` 内部通过既有协程连接读写 TLS 记录。`net::Engine` 仍是唯一拨号入口；现有连接及其 reactor 仍独占 fd、I/O 调度、关闭和回收通知。TLS 只持有每连接的协议状态和已有连接视图，不取得 fd，不使用 socket BIO，不开线程或事件循环。Redis 的连接活动位置继续串行化握手、命令和 Session I/O；不增加 TLS 后台 reader。RESP2 继续用 hiredis 做编解码，RESP3 继续用现有解码器。

不选 hiredis SSL socket 接管：当前 [hiredis 依赖决策](0003-redis-client-hiredis-dependency.md) 已将拨号和 I/O 交给 net，启用 hiredis SSL 也不会消除 OpenSSL 依赖。将 fd 交给第二套 I/O 会绕开 net 的已发送字节账本和关闭/回收契约。也不在 Redis 旁另开 TLS socket 或共享 Engine 之外的执行域。

## 配置与信任边界

- TLS 由客户端和池装配显式启用；默认仍是现有明文模式。启用后不降级为明文。TLS 配置使用普通值与文件路径，不暴露 OpenSSL 类型，也不接受内联私钥或口令。首版客户端 PEM 私钥须为专用账号可读的非加密文件，部署方负责文件访问权限；不交互提示口令。证书链和私钥必须成对配置且匹配，否则失败。
- TLS 最低版本为 1.2。验证服务器证书链和预期对端身份是强制的，无跳过开关。显式 CA 文件用于私有信任根；省略时用所选 OpenSSL 构建的默认信任路径。身份使用显式 TLS 对端名，未设则使用配置中的拨号主机。DNS 名作为证书匹配名和 SNI；数值 IP 按证书 IP SAN 匹配，不发送 IP SNI。不得把 DNS 解析结果或其他拓扑端点隐式替换为证书身份。
- TLS 配置、握手和 I/O 的诊断只用固定阶段、分类和脱敏文本。不得复制 OpenSSL 错误栈、证书主题/内容、私钥、文件路径或 Redis AUTH 凭据进 `Error`、日志或追踪。TLS 握手没有 Redis 命令提交事实；CA、身份、客户端认证拒绝及其他握手失败须关闭候选连接，不发 AUTH/HELLO/SELECT。

## 生命周期与请求阶段

- TCP 拨号 → TLS 握手 → Redis AUTH/HELLO/SELECT；同一次 `Connect` 的绝对期限与取消语义贯穿全程。SSL 状态推进只在连接当前活动操作内进行，`WANT_READ`/`WANT_WRITE` 通过既有 net 字节流推进；不跨挂起持 Redis 状态锁。发布给关闭路径的是同一个物理连接，但完成全部握手前不发布 Ready。成功线性化点须重新检查关闭和期限；不得将关闭让出的迟到成功返回给调用方。
- Immediate 关闭仍由现有路径封口并中断 net 等待，不等待对端 TLS `close_notify`；在途操作持有 TLS 状态至退出，物理回收仍由原连接的 `ReclaimReceipt` 证明。Redis 不关闭共享 Engine。参见 [共享宿主契约](../architecture/native-lifecycle-seam-contract.md) 和 [CloseOptions 契约](../architecture/close-options-contract.md)。
- 每次显式重新连接或池修复均根据原装配配置新建 TLS 状态，成功验证后才重新发布 slot。失败 slot 不可借用。不得重放失败命令、迁移 Session 或复用旧 TLS/RESP 状态。
- 不以 `SSL_write` 接纳明文字节作为提交事实。按已完整发送的 TLS 记录折算可证实的 Redis 明文前缀，不能把未发完、无法通过对端认证的记录纳入已提交字节；构造有界记录批次并分别记账 TLS 控制记录与应用数据。命令/流水线仍按各自完整命令边界结算。若传输无法证明最后一个命令是否可能已提交，不得伪报确定未执行；以未知结算并退役。可信回复和故障后的退役规则沿用 [Redis Session ADR](0025-redis-session-and-raw-execution.md)。

## 依赖与验收门槛

OpenSSL 是新增的可选直接依赖。通过 `BBT_OPENSSL_PREFIX` 显式指定前缀，CMake 查找 `OpenSSL::SSL` 与 `OpenSSL::Crypto` 并拒绝前缀外的头文件或库。普通 Redis 构建和现有 hiredis 私有前缀不变。授权的本机验证使用 `/usr` 中的 Ubuntu OpenSSL 3.5.5，`libssl-dev` 和 `libssl3t64` 版本为 `3.5.5-1ubuntu3.7`，运行库解析为 `/usr/lib/x86_64-linux-gnu/libssl.so.3` 和 `libcrypto.so.3`。该系统包来源未作为项目私有依赖锁定。

在隔离回环上验收：`redis.net.tls_*` 15/15 通过，覆盖合法 CA、期望身份和 SNI、IP SAN、CA 不受信任、身份不匹配、有/无客户端身份、客户端证书信任失败、非法私钥配置、握手超时/取消/关闭、真实 Redis TLS 1.2 与 RESP3、真实回收、池修复、错误脱敏和大写入的 TLS 记录边界。受控对端确认握手失败后没有 Redis 字节，且完整 TLS 写入按 reactor 返回的实际发送字节结算。未覆盖跨平台 OpenSSL 包 provenance 和完整 Redis 回归。
