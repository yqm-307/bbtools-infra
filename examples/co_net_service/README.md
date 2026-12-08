# TCP 回显：Engine 服务端与 NativeSocket 客户端

示例在 `bbtco_main()` 中通过 `EnableAcceptHandoff` 配置服务端并发布 Engine。原生主线程在 host hook 中调用 `Run`；主协程用 `CoWaitRunning` 等监听就绪，再取 `127.0.0.1` 上内核分配的端口。不需要外部服务。

1. `NativeSocket` 非阻塞拨号。连接进行中时，`CoWaiter` 等 fd 可写，再用 `PendingError()` 检查结果；客户端发送 `hello`。
2. `CoAccept` 返回 `TcpConnectionHandle`。服务端用 `CoRead` 收满 5 字节，`CoWrite` 回显。客户端保持打开且不再发送数据。`conn.Raw()->TryRead()` 若遇到接收锁竞争会返回 `Busy`；主协程让出执行权，在同一截止时间内重试。取得锁后才用空 Buffer 和 `WouldBlock` 确认读空。
3. 服务端 `conn.Close()` 发起关闭；客户端收满回显并关闭 socket。主协程结束后，宿主通过 `OnMainTaskDone` 请求关闭 Engine，检查 `Run` 返回、`Stopped` 和连接数为 0。

`CoRead` 返回 `(Buffer, error_code)`，调用方拥有读出的数据；`CoWrite` 返回 `(已发送字节数, error_code)`。两者都在受管协程内直接调用，不返回待执行的 async 对象。

## 构建与运行

```sh
cmake -S <repo> -B build-r2 -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_CXX_COMPILER_LAUNCHER=ccache -DBBT_INFRA_NETWORK_ONLY=ON \
  -DBBT_COROUTINE_SOURCE_DIR=<bbtools-coroutine 固定源码树> -DBUILD_TESTING=ON
flock /tmp/bbt-build.lock cmake --build build-r2 --target Example_co_net_service --parallel 2
./build-r2/examples/co_net_service/Example_co_net_service
ctest --test-dir build-r2 -j1 --no-tests=error -R '^example_co_net_service_roundtrip$' --output-on-failure
```

业务检查成功时输出：

```text
co_net_service echo=ok owning_wouldblock_after_drain=ok failures=0
```

最终退出码还包括宿主的收口结果。
