# 手动运行同进程混合稳定性测试

`BBT_INFRA_MIXED_SOAK` 默认关闭，不注册到 CTest，也不进入 CI。目标是
`Test_infra_mixed_soak`。每次在独占 Redis/Mongo 中启动一个测试应用进程和一个
Coroutine runtime；两个模式串行，不执行现有测试二进制。只支持 Linux 本地回环。

## 构建和运行

从本仓根目录执行。`build.sh` 从本机 `build-stability/CMakeCache.txt` 读取
Coroutine、protobuf、hiredis、Boost、OpenSSL 的实装位置，从
`build-stability-crypto/CMakeCache.txt` 读取成对的 session-capable Mongo 驱动前缀；
没有这些配置不回退。Coroutine checkout 必须干净并匹配 `cmake/coroutine.sha`。
需要 Ninja、ccache、Python ≥ 3.11、OpenSSL CLI、可访问的本地 Docker daemon，以及
已缓存的 `redis:7-alpine`、`mongo:7.0`；不下载镜像。

```bash
bash tests/mixed_soak/build.sh

# 命令需串行执行。先烟测，再验证两个具名反例，最后分别做完整窗口。
timeout --kill-after=25s 150s flock /tmp/bbt-build.lock python3 -B tests/mixed_soak/run.py ecommerce --seconds 3 --seed 42
timeout --kill-after=25s 150s flock /tmp/bbt-build.lock python3 -B tests/mixed_soak/run.py neutral --seconds 3 --seed 42
timeout --kill-after=25s 150s flock /tmp/bbt-build.lock python3 -B tests/mixed_soak/run.py ecommerce --seconds 3 --seed 42 --negative
timeout --kill-after=25s 150s flock /tmp/bbt-build.lock python3 -B tests/mixed_soak/run.py neutral --seconds 3 --seed 42 --negative
timeout --kill-after=25s 450s flock /tmp/bbt-build.lock python3 -B tests/mixed_soak/run.py ecommerce --seconds 300 --seed 42
timeout --kill-after=25s 450s flock /tmp/bbt-build.lock python3 -B tests/mixed_soak/run.py neutral --seconds 300 --seed 42
```

`run.py` 每次输出一个新的 `build-stability-mixed/mixed-evidence/<run>/`。`result.json`
绑定构建日志、候选/二进制摘要、实际加载库、镜像和容器、动态端口、seed、命令、PID、
应用退出码和外部清理；`app.log` 留下窗口、故障/恢复、逻辑归零和物理收口；
`orders.tsv` / `operations.tsv` 分别保存订单 ID 对账和逐轮模块终态。修改源码或改用
其他依赖后需重建，旧收据不能用于新运行。反例只在应用恰好报一条匹配该模式完整签名的
`ASSERT`、以 `APP_CLEAN` 收尾且没有 `APP_PASS`、应用退出 **17**、外部资源确认清理时令
驱动退出 0。缺 fixture、空工作、超时或其他失败均非零。

测试应用限两个 CPU 的亲和集合和 1.5 GiB 虚拟内存；容器各限 0.75 CPU、512 MiB、
160 PID。准备、装配/热身、关停和独立对账时间不计入有效窗口。每个完整窗口独立按
5 秒区间检查成功进展，不以尾总数替代。已开始的最后一轮允许结算到窗口外，但其窗口
外完成量不计入该窗口。无吞吐或延迟目标，不承诺重放线程或内核调度。

## 判据

- `ecommerce`：浏览和 Redis 热度计数、HTTP → RPC → Redis/Mongo；三请求到达同一
  竞争屏障后争抢每波两个库存。验证 pending、重复/冲突、售罄、支付、取消和再次分配。
  测试侧屏障放在 RPC 完成且状态已提交之后、HTTP 返回之前。客户端实际看到
  `OutcomeUnknown` / `RequestCommitted`，直接读取已落单状态，另一请求在屏障未释放时
  完成，释放后同 ID 重试。窗口后绕开订单处理函数核验每条 Mongo 记录、库存及全集合计数。
  反例先验证首波已支付 2 件、剩余库存为 0，再把该 SKU 库存改成 1 并读回。仅此一处
  库存偏差，且所有订单、未落库的售罄请求、其余波次库存及集合总数均正确，才报告
  `ASSERT order_inventory_conservation wave=0 before=0 after=1 paid=2`。
- `neutral`：每轮旋转 TCP、TLS、HTTP、RPC、Redis、Mongo、Config 的提交首位；每组至多
  一个轮次工作项。TCP/TLS 双向变长字节、短连接和重连；HTTP 长短池；RPC 会话回显；
  Redis 池占满拒绝后验证未写入并回到正常；Mongo 对账字节和记录数；Config 等每个版本的
  事件。真实慢端不读，观测被选 socket 的 `sendmsg(EAGAIN)`，不修改发送结果；检查容量
  拒绝、七组并发进展、超时写入前缀、撤压后原流新写，重新施压时关闭在途操作并等待所选
  socket 物理回收。反例只改变第 1 号（从 0 计）HTTP 回复末字节的最低位；长度和其余字节
  必须保持不变，其他操作照常通过结算，才报告 `ASSERT neutral_http_payload seq=1 delta=last_byte_xor_1`。
- 两模式都在停止时验证非零在途、每一笔归宿、模块关闭、Engine Run 返回、连接归零、应用
  文件描述符和线程回到已启动的 runtime 基线。复用仓内测试进程退出边界；不能据此断言
  Coroutine runtime 可重启、静态析构无竞态或没有堆泄漏。

此测试不接实际支付、业务框架、Mongo 副本集事务或 Redis/Mongo daemon 级别失效；TCP
压力证据不冒充 TLS 写背压结果；TLS 真慢读另见 `docs/guides/testing.md`。
