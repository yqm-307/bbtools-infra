# 本地设计检查

`lint --design` 从源码提取评审线索，不改源码，也不接入 Git hook 或 CI。net、HTTP、MCP 和 RPC 的独立配置启用三项检查：跨对象加锁、资源释放路径、调用方维护所有者状态。

## 运行

初始化 submodule，在 `PATH` 上准备 `clangd`。按 [开发指南](development.md#本地验证) 配置同一源码快照的 CMake 构建，启用所查模块并加上 `-DCMAKE_EXPORT_COMPILE_COMMANDS=ON`。配置中的 `cdb` 路径相对于 `--root`。

| 模块 | 配置 | 编译数据库 |
|---|---|---|
| net | `.config/lint-design-net.toml` | `build-design/compile_commands.json` |
| HTTP | `.config/lint-design-http.toml` | `build-design/compile_commands.json` |
| MCP | `.config/lint-design-mcp.toml` | `build-design-mcp/compile_commands.json` |
| RPC | `.config/lint-design-rpc.toml` | `build-design-rpc/compile_commands.json` |

在仓根执行，以 RPC 为例：

```bash
python3 -I third-party/bbtools-pub/tools/lint/lint.py \
  --root bbt/infra/rpc --config .config/lint-design-rpc.toml \
  --design --format json
```

`candidate` 是待核对的静态线索，不是确认的违规。`partial` 或 `uncovered` 表示覆盖有缺口；返回码 `2` 时检查报告中的缺失输入，不把无命中当作通过。报告随评审留存，不入仓。
