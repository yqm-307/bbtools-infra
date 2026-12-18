# Consul agent HTTP adapter（`bbt::infra_consul`）

> 状态：提供协议 smoke 与可选 Consul live 验证入口；CI 是否启用该 live 后端由消费者工作流
> 决定。接口真源是 `bbt/infra/consul/Client.hpp`。

## 定位

`bbt::infra::consul` 把「注册本进程实例 / 注销 / 按服务名取 passing 实例快照」
映射到 Consul agent 的 HTTP API，只负责 I/O、协议解析、错误映射与关闭收口。
它**不是**注册发现平台：

- 不做路由、负载均衡、选主、重试决策；
- 不做阻塞查询循环与陈旧视图策略（只回报 `X-Consul-Index`，由上层决定下一轮 index）；
- 不做业务健康判定（`TCP` check 只证明端口可达，不等于 RPC readiness）；
- 不引入 Consul SDK、不自建 Engine/线程，只经 `bbt::infra::http::Client` 出网；
- 只支持 Consul `default` namespace；`datacenter` 为空表示 agent 默认。

## 构建与消费

```bash
cmake -S <infra 工作树> -B <私有 build 目录> -G Ninja \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER_LAUNCHER=ccache \
    -DBBT_COROUTINE_SOURCE_DIR=<bbtools-coroutine 精确 pin 检出> \
    -DBBT_INFRA_NETWORK_ONLY=ON -DBBT_INFRA_HTTP_NET=ON -DBBT_INFRA_CONSUL=ON \
    -DBUILD_TESTING=ON
cmake --build <私有 build 目录> --parallel 2 --target \
    bbt_infra_consul bbt_infra_consul_header_selfcheck Test_infra_consul
```

- target：`bbt::infra_consul`（alias）；公开头 `<bbt/infra/consul/Client.hpp>`。
- 依赖 `bbt::infra_http_net` 和 `bbt::infra_common`；Boost.JSON 实现与 MCP 共用一个
  仓内私有目标，不需要系统 `libboost_json`。普通模式下可同时启用 Consul 和 MCP。
- 开关 fail-closed：`BBT_INFRA_CONSUL=ON` 必须同时 `BBT_INFRA_HTTP_NET=ON`，否则
  configure 失败。
- 普通模式与 `BBT_INFRA_NETWORK_ONLY=ON` 共用同一入口（`cmake/Consul.cmake`）。

## 最小消费

- 生命周期对象 `consul::Client` 是 `CoRuntimeOnly`；`Options`、`ServiceRegistration`、`Instance`、`ServiceSnapshot` 是普通配置和数据类型。
- 以下片段在受管协程中执行。`source` 由应用装配，HTTP Client 专用于 Consul；`base_url` 可留空，本模块使用绝对 URL。`agent_url` 只接受 `http://` 数值 loopback。

```cpp
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/consul/Client.hpp>
```

```cpp
auto http = bbt::infra::http::Client::Create(source, {});
if (!http)
    return http.error();
bbt::infra::consul::Options options;
options.agent_url = "http://127.0.0.1:8500";
auto created = bbt::infra::consul::Client::Create(std::move(http).value(), options);
if (!created)
    return created.error();
auto client = std::move(created).value();

auto registered = bbt_co_await client->Register(registration);
auto snapshot = bbt_co_await client->HealthyInstances("catalog", 0);
auto removed = bbt_co_await client->Deregister(registration.id);
auto stopped = bbt_co_await client->Shutdown(deadline);
client.reset();
```

注册载荷固定为 `{ID,Name,Address,Port,Tags,Check:{TCP:"<addr>:<port>",Interval:"1s",
Timeout:"500ms",DeregisterCriticalServiceAfter:"1m"}}`：实例 ID 必须包含每进程
incarnation（不能用可复用地址充当），崩溃进程的登记由 `DeregisterCriticalServiceAfter`
兜底清理。

## 语义与错误映射

| 情形 | 返回 |
|---|---|
| 注册/查询/注销收到 2xx | `ok` |
| 注销收到 404 且 body 为 `Unknown service ID`（agent 已确认不存在） | `ok`：目标已不存在即已注销（幂等） |
| 其它非 2xx | `TransportError`，`backend_category="consul.http"`，`backend_code=状态码` |
| 传输失败/连接拒绝 | `TransportError`（http 层原码透传） |
| 总期限到期 | `TimedOut`（不解释成「未执行」） |
| 缺失/非数字 `X-Consul-Index`、非法 JSON、非数组响应、空 ID、非法地址、0/越界端口 | `ProtocolError` |
| 参数非法（agent 地址、注册字段、空服务名/ID、非正期限） | `InvalidArgument` |
| 受管协程中，封口后调用 `Register`、`Deregister` 或 `HealthyInstances` | `Closed` |
| 从受管协程外调用 `Create`、上述三个操作或 `Close` / `Shutdown` | `InvalidContext`（不登记在途操作，不封口；`Shutdown` 使用有限期限） |

查询附加 `passing=true`，并额外核对每条 `Checks[].Status`：agent 忽略该参数时也不会
把 critical 实例当成可用目标。地址取值优先 `Service.Address`，为空才回落
`Node.Address`，且必须是数值 IPv4（主机名不是本层支持的形态）。任一条目出现非法地址、
空 ID、非法端口或缺失检查状态时，整个快照 fail-closed 返回 `ProtocolError`；上层应把它
与 agent 传输故障区分处理。

`query_wait` 只影响阻塞查询：`index != 0` 且 `query_wait > 0` 时发送 `index`+`wait`，
读档预算为 `query_wait + query_wait/16 + 250ms`（Consul 允许附加 wait/16 抖动），
因此 `Create()` 会拒绝没有留下这段抖动和收尾余量的 `query_wait/request_timeout` 组合。
`query_wait=0` 表示只取一次权威快照。

`index` 是 agent 视图修订号：只在同一 agent 内可比；有效 header 为 0 表示 agent 未提供有效修订，
下一轮应以 index=1 重问，不能判等，也不能用重复 index 推断「数据没变」。缺失、非数字或越界
header 直接返回 `ProtocolError`。

## 关闭语义

- `Close(reason)` 在受管协程中立即封口，固定首因，关闭专属 HTTP Client 并中断在途交换。迟到结果不再交给上层。
- `bbt_co_await client->Shutdown(deadline, reason)` 在受管协程中限时排空已登记的操作，并在同一期限内等待专属 HTTP Client 的逻辑结算。非法期限、执行域或自等待在任何副作用前返回。
- 到期只返回 `TimedOut`，取消等待也不撤回封口。排空中遇到 `Close` 则及时返回首因；在 `Close` 之后新发起的 `Shutdown` 可继续等待未结算责任。
- 正例：在网络执行域仍可推进时由协程所有者关闭并释放最后一个 `consul::Client` 引用，由它关闭并释放专属 HTTP Client。原生宿主关闭 Engine 并等待 `Run()` 返回、确认 `Stopped`。[关闭控制面契约](../architecture/close-options-contract.md)区分逻辑排空和物理回收。
- 反例：原生宿主直接 `client->Close()` 或 `client->Shutdown(deadline)`，均返回 `InvalidContext`；宿主不能持有任一 Client 的最后一个引用。

`consul::Client::Stats()` 在受管协程内可读，也可在原生线程安全借用对象时取样。注册、注销、查询、交付结果和封口拒绝均按操作次数在本实例内单调累计；`inflight` 是当前在途操作数。`http_pool` 是另一次采样，连接数与请求计数见 [HTTP 指南](http-net.md#诊断统计)。

## 真实后端与 pin

测试使用的 Consul 固定为官方 **1.20.2**（`consul version` → `Consul v1.20.2`,
`Revision 33e5727a`），二进制只落 `build/`，不做系统安装：

```bash
cd <infra 工作树>/build/consul
curl -sS -O https://releases.hashicorp.com/consul/1.20.2/consul_1.20.2_SHA256SUMS
curl -sS -O https://releases.hashicorp.com/consul/1.20.2/consul_1.20.2_linux_amd64.zip
grep " consul_1.20.2_linux_amd64.zip$" consul_1.20.2_SHA256SUMS \
  | awk '{print $1"  consul_1.20.2_linux_amd64.zip"}' | sha256sum -c -
unzip -qq -o consul_1.20.2_linux_amd64.zip -d bin
```

测试只依赖上面的官方 `SHA256SUMS` 校验包；构建不会自动下载或安装 Consul。运行时
通过 `BBT_TEST_CONSUL_BIN` 显式传入已校验的可执行文件，测试不会仅凭路径名宣称版本。
未设置 `BBT_TEST_CONSUL_BIN` 时，live CTest 标为 Skipped，不冒充通过；agent 以 `-dev` 模式在本进程租用的动态端口上
启动，仅 bind/advertise `127.0.0.1`，DNS/gRPC 关闭；测试结束或异常都经析构
`SIGTERM → 有界等待 → SIGKILL`，只作用于自己的子进程。

## 验证

```bash
export BBT_TEST_CONSUL_BIN=<infra 工作树>/build/consul/bin/consul
flock /tmp/bbt-build.lock ctest --test-dir <私有 build 目录> -j1 -R '^infra[.]consul[.](protocol|live)$' \
  --no-tests=error --output-on-failure
```

`Test_infra_consul --protocol` 覆盖确定性协议与关闭契约（不依赖 Consul 二进制）；
`Test_infra_consul --live` 覆盖真实后端注册、passing 视图、阻塞查询、注销、空视图和
agent 停止后的有限失败：

1. 参数与注册字段校验（不触网）；
2. 不可达 agent：`request_timeout=1s` 下返回 `TransportError`，不会无限重试；
3. 协议面（自有 loopback 固定应答对端，只产生协议字节）：注册 wire 形态（PUT 目标 +
   JSON 字段 + TCP check）、500 → `TransportError`+`backend_code=500`、缺 index/坏 JSON/
   端口 0/空 ID/非数组 → `ProtocolError`、critical 过滤、注销路径百分号编码、404 幂等、
   封口后 `Closed`；
4. 执行域与关闭契约：原生入口在触碰准入或封口状态前拒绝；受管协程内覆盖在途交换的立即封口、有限排空、关闭打断与首因固定；
5. 真后端：注册三实例（两端口可达、一端口不可达）→ passing 视图为 2 →
   同 index 阻塞查询约 1s 返回同一视图 → 扩容到 3（index 前进）→ 注销一个降为 2 →
   全部注销得空视图（合法空列表）→ 幂等注销与未知服务查询 → `Close` 后 `Closed` →
   停 agent 后查询在 1s 内 `TransportError`。

## 未覆盖（不在本模块承诺）

- ACL token 只透传 `X-Consul-Token`，不验证权限模型、不做 token 轮换；
- https/TLS、远端 agent、主机名解析、多 datacenter 选路、Enterprise namespace；
- 阻塞查询循环、陈旧视图上限、健康视图缓存——归上层组件；
- 真实故障注入（分区、agent 重启、Consul 集群一致性）与压测；
- 普通模式和两个 fail-closed configure 分支需要在启用对应构建矩阵后分别验证，不能由
  `BBT_INFRA_NETWORK_ONLY=ON` 的一次构建代替。

协议/关闭 smoke 与真实 Consul live 已拆为两个 CTest；构建和运行命令见上面的“验证”章节。
`infra.consul.protocol` 不需要 Consul 二进制，始终执行确定性协议、错误映射和关闭契约；
`infra.consul.live` 只有在 `BBT_TEST_CONSUL_BIN` 已设置且指向可执行文件时才执行真后端。
变量未设置时 live 项以 Skipped 结束；变量已设置但路径不存在或不可执行时测试失败，
避免配置错误被隐藏为 skip。
