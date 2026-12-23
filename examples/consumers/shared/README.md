# 共享库公开消费者

`infra_<lite|full>_<tcp|http|rpc>_consumer` 只链接选定的 `bbt::infra_lite` / `bbt::infra_full`，不混链静态模块。它们分别演示 TCP 收发/peer EOF、HTTP/1.1 请求复用与排空、RPC wire + 已提交调用关闭语义。示例进程相互独立。

按 [共享构建指南](../../../docs/guides/shared-variants.md) 配置和构建后，用 `ctest -j1 -L '^variant-smoke$' --output-on-failure --no-tests=error` 运行；Windows 把匹配的 OpenSSL 运行 DLL 放在 exe 目录或当前 shell 的受控 `PATH`。HTTP 示例无参数走 TCP；传入 `<loopback-certificate.pem> <loopback-key.pem>` 走 TLS，证书须包含 `127.0.0.1` IP SAN，不修改系统证书信任。
