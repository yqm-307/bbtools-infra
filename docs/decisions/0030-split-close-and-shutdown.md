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

**遗留入口。** 删除 `CloseOptions.hpp`、`DialAccess.hpp`、`ConnectionCloseOptions.hpp`、`PhysicalDial.hpp`。移除 `__TCloseWait.hpp`，保留的等待实现移入 `bbt/infra/detail/CloseWait.cc`。新增 25 行内部接缝 `bbt/infra/net/detail/TlsDialHook.hpp`，不携带物理回收凭据。

**代码规模。** 以下为两个端点之间的 Git diff，净删为删除行数减新增行数：

| 范围 | 文件 | 新增 / 删除 | 净删 |
|---|---:|---:|---:|
| 关闭控制面与 net 精简（`a5fb29be..7da45220`，含审查票据） | 174 | 2,403 / 4,968 | 2,565 |
| 再含内部 C++17 与静态分析整理（`a5fb29be..55642af0`，不含审查票据） | 204 | 3,258 / 5,734 | 2,476 |
| 同上，仅生产代码 `bbt/` | 117 | 1,843 / 3,260 | 1,417 |

**防回归。** [公开面契约测试](../../tests/common/Test_close_public_surface.cc) 用 `static_assert` 锁定八个模块涉关闭类型的入口分层，禁止无排空职责的类型暴露 `Shutdown`，禁止连接和监听公开物理回收查询；[网络负向编译探针](../../tests/net/consumers/public_surface_negative/) 新增 8 个。全仓词法检查 `nested-type-alias` 从 3 项降至 0；`clang-tidy 23.1.6` 扫描 97/97 个生产编译单元（含 `SchemaValidator.cc`），七类选定诊断从 30 项降至 0。

**实测边界。** 四批本地 Release 非 `live`/`perf` 回归依次通过 525/525、527/527、525/525、525/525；另有重点并发重复回归和 MCP Schema 跨语言验证（1,300/1,300）通过。各批最终 GitHub Actions 的 `build-and-gates`（smoke 29/29 及各自选中的 focused）、`C++ lint coverage`、`docs-check` 均通过。Schema 数据来自本地，不计入 CI 覆盖；未验证真实后端 `live`、`perf` 或 `bbt-framework` 下游适配。
