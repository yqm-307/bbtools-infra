# IConnection：同一 Engine 的 TCP 双端回环

`bbtco_main()` 创建不带 `RawHandler` 的 Engine，在 Idle 阶段启用 accept handoff，再把 Engine 交给原生主线程的 host hook。`CoWaitRunning` 成功后，主协程对本机实际监听地址 `CoDial`，再用 `CoAccept` 取得另一端。两端都是真实 TCP 连接，不需要第二个 Engine 或外部服务。

- 两个 `TcpConnectionHandle` 以 `IConnection&` 消费。客户端 `CoWrite` 发送 `hello`，服务端用 `CoRead` 收满 5 字节并 `CoWrite` 回显；客户端读回并核对原文。
- 客户端 `Close(net::ConnectionCloseOptions::WaitClosed(wait))` 发起关闭并等待逻辑终态，再检查 `Status().closed`、写接纳状态和 `IsClosed()`。服务端读到 EOF 后，以同一形式关闭自己的连接。
- 等到逻辑关闭不等于 socket 已物理回收。主协程返回后，`OnMainTaskDone` 请求关闭 Engine；宿主检查 `Run` 已返回、`Phase() == Stopped` 且连接数为 0。

## 构建与运行

```bash
cmake -S <repo> -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_COMPILER_LAUNCHER=ccache -DBBT_INFRA_NETWORK_ONLY=ON -DBUILD_TESTING=ON \
  -DBBT_COROUTINE_SOURCE_DIR=<bbtools-coroutine 源码树>
flock /tmp/bbt-build.lock cmake --build build --target Example_ico_connection --parallel 2
./build/examples/ico_connection/Example_ico_connection
ctest --test-dir build -j1 --no-tests=error -R '^example_ico_connection_roundtrip$' --output-on-failure
```

业务检查成功时输出：

```text
ico_connection dial=ok write_report=ok read_buffer=ok wait_closed=ok status=ok server_read=ok server_write=ok server_waitclosed=ok failures=0
```

最终退出码还包括宿主的收口结果。
