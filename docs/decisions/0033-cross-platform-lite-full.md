# ADR 0033：独立 lite/full 共享库与中性 net 边界

状态：已决策，按平台和产物分别验收。关联 [#211](https://github.com/yqm-307/bbtools-infra/issues/211) 与 [#210](https://github.com/yqm-307/bbtools-infra/issues/210)。本文更新 ADR 0010 中仅 Linux 的地址、原生 socket 契约，不修改 Engine/Connection 生命周期。

## 构建矩阵

| `BBT_INFRA_BUILD_LITE` | `BBT_INFRA_BUILD_FULL` | 共享目标 |
| --- | --- | --- |
| OFF（默认） | OFF（默认） | 无；保留模块级消费 |
| ON | OFF | `bbt::infra_lite` |
| OFF | ON | `bbt::infra_full` |
| ON | ON | 两个独立共享目标 |

lite 固定包含 coroutine、common、net、HTTP、RPC、TLS 所需闭包，不探测或链接 Mongo、Redis、Consul、MCP 等附加模块；Config 仍独立可选。full 自己组装相同的基础能力，再加入显式启用的模块；启用模块缺必需依赖即拒绝配置。保留模块级 target；`BBT_INFRA_NETWORK_ONLY` 只约束模块构建的依赖闭包，不产出 lite。

两个变体复用源码或满足同一编译契约的对象，不建立任何方向的二进制依赖；各自包含一份自己的基础实现。#211 所说的复用**不是**通过链接 lite 实现，也不保证跨库共享运行时或去重全局状态。应用按进程二选一，不支持同进程共载。目标平台由工具链识别：Linux `.so`、Windows x64/MSVC `.dll` 与 import `.lib`，不加平台伪装开关，不引入 libuv/POCO，Windows coroutine 以静态形式接入而非另建 DLL。

## 职责卡

| 入口 | 负责 | 不负责 / 约束 |
| --- | --- | --- |
| `bbt/infra/Export.hpp` | `BBT_INFRA_API` 显式标注共享消费符号；生成端定义 `BBT_INFRA_BUILDING_SHARED`，消费 target 传播 `BBT_INFRA_USING_SHARED`。Linux 共享符号默认可见，内部符号默认隐藏；Windows 分别导出、导入。两者皆无时标注为空。 | 模块静态消费不需要共享定义；不导出 detail/test hook，不使用全量自动导出，不承诺跨版本 C++ ABI。 |
| `net::Address` | 自持地址值：数字 IP、主机序端口、数字 IPv6 scope；Linux 保留 Unix 路径与抽象地址。原生结构仅在私有转换接缝使用。 | 不做 DNS 或 I/O；Windows Unix 域明确返回 `operation_not_supported`。不保留调用者内存。 |
| `net::NativeSocket` | 非阻塞、不可继承的唯一 owner；全宽 `SocketHandle`、`Handle()` 借用、`Release()` 移交、`Close()` 与析构收口；`Dup()` 新增独立关闭责任。错误用 `std::error_code` 与中性条件，flags 与 shutdown 方向用中性接口。 | 不挂起、不承诺线程安全；借用者不得关闭、改为阻塞或打开正 linger；Linux 的 connect/accept 绕 Hook，close 保留 Hook 记账。Winsock 无透明 Hook。 |
| net 私有 system adapter | 映射原生地址、句柄、选项、错误和 readiness 接缝；失败时回收尚未移交的 socket。 | 不替换 Reactor 所有权、完成仲裁、取消、逻辑关闭与物理回收契约；不向上层扩散平台类型。 |

现有消费点分两类：HTTP/RPC 及 framework 传递 `Address` 值，不依赖其布局；仓内 net Reactor、foundation 示例/消费者及 Linux 专属测试观察或移交原生句柄，原生操作需放在平台接缝内。迁移时移除公开 `Address::FromNative`，由创建端使用 `Ip`/`Unix` 或由已持有 socket 查询地址；`Fd()` 改用 `Handle()`，不可用句柄用 `kInvalidSocketHandle` 判断，不能比较正负。`Release()` 不再返回 `int`；只在适配器入口转换成系统原生类型，不能先窄化。调用发送不需要 flags；读取需要窥视时使用 `ReceiveMode::Peek`；关闭方向用 `ShutdownDirection`。非阻塞、partial、EOF、UDP 空报和截断、失败不修改 peer，以及 Linux 回绕语义均保留。支持 IPv4/IPv6 TCP/UDP 原语，不新增高层 UDP。Windows 不把 `SO_REUSEADDR` 当作 `SO_REUSEPORT`。

候选期源码调整记录在 [CHANGELOG](../../CHANGELOG.md)，稳定公开符号以 [API 快照](../api-surface.json) 为准。头自给、Linux smoke/focused、Windows 实机 loopback 与关闭/取消/回收分别取证；共享产物、依赖闭包、符号、协议和平台矩阵另行验证，不从 net 模块通过推断。

Windows listener 在 owner 上订阅 Winsock `FD_ACCEPT`，不在监听 socket 提交 IOCP 读；拨号等待用异步 connect 的完成结果。正常关闭在取消重叠读与释放之前尝试发出 FIN，不等待排空，不改变错误驱动关闭或物理回收时点。

共享变体不与 `BBT_INFRA_NETWORK_ONLY` 叠加。Windows 由 pin 对应的显式 `.def` 接入 coroutine 的调用接缝；应用经 `RuntimeOptions` 将启动配置交给 DLL 内运行时，不让 EXE 持有另一个 `GlobalConfig`。Linux 的锁定 protobuf archive 非 PIC；共享构建链接同前缀锁定 DSO，历史模块仍优先 archive。实际入口、部署与覆盖边界见 [共享变体指南](../guides/shared-variants.md)。