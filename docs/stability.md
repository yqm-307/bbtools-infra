# 稳定契约、版本与发布策略

本文是 `bbtools-infra` 公开接口契约、模块稳定分级、兼容承诺、弃用过渡窗口与版本发布的唯一真源。

## 1. 模块稳定分级

| 分级 | 包含模块 | 公开入口与承诺 |
|---|---|---|
| **Stable** | `infra` / `common`、`net`（含 TLS）、`http`、`redis`、`rpc`、`mongo`、`config`、`diagnostic` | 正式 `v0.1.0` 发布后锁定对外契约；破坏性改动必须走 §3 弃用流程并保留过渡窗口 |
| **Experimental** | `mcp`、`consul` | **当前不稳定，生产使用须慎重**；保留 API 与行为调整空间，不锁死破坏性变更，但改动须同步文档与 `CHANGELOG.md` |

- 公共底座入口为 `bbt/infra/infra.hpp` 与 `bbt/infra/common/common.hpp`（聚合 `Version.hpp`、`Result.hpp`、`CoWait.hpp`、`NetworkTypes.hpp`、`Codec.hpp`、`ValueCodec.hpp`、`PositionalCodec.hpp`、`ObjectLifecycleStats.hpp`）；各模块分别提供 `<bbt/infra/<mod>/<mod>.hpp>` 统一入口头。
- Experimental 模块晋升为 Stable 前，须补齐契约文档、独立审查并经 `CHANGELOG.md` 显式声明。

## 2. 公开面与排除面

**受保护的公开面（Public Surface）** 包括：
- 公开头文件中的类型、枚举、常量、自由函数、成员函数签名、模板形参约束与宏；
- 公开 CMake target 名称与默认链接传播边界（见 [README](../README.md) 模块表）；
- 文档化的错误码分类、执行域门禁、逻辑关闭与物理回收契约（见 [关闭契约](architecture/close-options-contract.md) 与 [代码约定](conventions.md)）。

**明确排除在稳定承诺之外**：
- `bbt/infra/**/detail/**`、`bbt/infra/debug/**`、`bbt/infra/**/impl/**` 下的任何私有文件；
- `__T*.hpp` 模板实现头（仅由父公开头末尾包含，非直接消费入口）；
- `bbt/infra/net/Udp.hpp`（编译期显式 `#error` 拒绝入口）；
- 位于 `*detail*`（含 `detail`、`*_detail`）命名空间内的任何内部辅助类型或函数；
- 测试接缝（`*TestAccess`）与内部观测钩子。

## 3. 兼容承诺与弃用窗口

- **兼容级别**：承诺 **源码级 API 与行为契约兼容**（面向 `add_subdirectory` 源码消费方式）；**不承诺**跨版本 C++ 二进制 ABI 兼容。
- **稳定承诺起点**：
  - 预发布候选期（`v0.1.0-rc.<N>`）用于压测、疲劳测试、性能优化与下游联调；期间允许为暴露出的缺陷做受控接口调整，但必须记录于 `CHANGELOG.md` 并同步更新公开 API 基线。
  - 自正式 **`v0.1.0`** 起锁定 Stable 模块对外契约；此后严禁在未声明弃用的情况下直接删除或破坏性修改 Stable 公开符号。
- **破坏性变更与弃用流程**：
  1. 在目标符号上标注 `BBT_INFRA_DEPRECATED("<since>", "<replacement>")`（见 `bbt/infra/common/Version.hpp`）与 Doxygen `@deprecated` 说明；
  2. 在 `CHANGELOG.md` 的 `Deprecated` 节记录弃用版本、原因与迁移替代方案；
  3. 弃用符号必须至少保留 **2 个 minor 版本** 的完整过渡窗口（例如：`0.2.0` 声明弃用 -> `0.3.0` 与 `0.4.0` 保持可用 -> 最早 `0.5.0` 才允许移除）；
  4. 仅在达到过渡窗口后的下一个发布版本移除，并在 `CHANGELOG.md` 的 `Removed` / `BREAKING` 节显式列出迁移指引。

## 4. 自动化守门

- **版本同源校验**：`scripts/ci/check_version_sync.py` 核对 `CMakeLists.txt`、`bbt/infra/common/Version.hpp` 与 `CHANGELOG.md` 顶部发布章节的三段版本号（`X.Y.Z`）完全一致（并限制 `MINOR`/`PATCH < 100` 以避免数值宏碰撞）；预发布与正式发布身份由不可移动 Git tag（`vX.Y.Z-rc.N` / `vX.Y.Z`）承载，确保 RC 与 Stable 可在严格同一 commit SHA 晋级。
- **文档非变量接口零告警门禁**：主 CI 与发布使用 `DOCS_SCOPE=stable DOCS_WERROR=1 bash scripts/docs/build_docs.sh`（固定 Doxygen 1.15.0），覆盖 Stable 模块和根公共头。按 `bbtools-pub/docs/cpp/comments.md §3` 豁免使用普通 `/* */` 的变量/成员字段提示，保留缺注释、文档语法、源码页和私有符号检查。完整文档由独立 `Docs` workflow 生成并标注 Experimental 分级。RC 与 Stable 发布的 HTML/AI 包包含 Stable 文档、Experimental 分级说明与完整文档入口。
- **公开 API 双基线守门**：`docs/api-surface.json` 由 Doxygen XML 确定性生成并锁定 Stable 模块公开符号（含 `user-defined` 分组与公开虚析构契约）；日常 CI 并行执行两条独立校验：
  1. 候选导出与候选提交内 `docs/api-surface.json` 一致（防遗漏刷新）；
  2. 候选导出与可信 base（PR 取精确 `base.sha`、push 取 `before`，且 base 必须可解析）的 `docs/api-surface.json` 比对，放行兼容新增但直接阻断任何无声明 Stable 删改（仅在维护者显式设置精确绑定 SHA 的仓库变量 `BBT_CI_API_BREAKING_WAIVER` 时允许受控放行：同仓非 fork PR 为 `<PR_NUMBER> <BASE_SHA> <HEAD_SHA> <REASON>`，对应合入后的 `main` push 为 `main <BEFORE_SHA> <HEAD_SHA> <REASON>`）；Experimental 模块仅报告摘要变化，不阻断。

## 5. 版本格式与发布晋级规则

版本号采用标准 SemVer：
- 预发布候选：`v<major>.<minor>.<patch>-rc.<N>`（`N >= 1`，如 `v0.1.0-rc.1`）
- 正式稳定版：`v<major>.<minor>.<patch>`（如 `v0.1.0`）

发布必须经 `.github/workflows/release.yml` 受控执行（不可手工裸推 tag 绕过门禁）：
1. **RC 发布**：`source_sha` 必须为远端 `main` HEAD，且该提交的 `main` 集成 `CI` 唯一汇总作业 `result` 为 `success`；目标 tag 的三段版本与仓内 `CMakeLists.txt`/`Version.hpp`/`CHANGELOG.md` 一致且远端 tag/Release 尚不存在；全套发布门禁全部通过，再经 `release-rc` Environment 人工审批后，先校验 4 项完整资产与 `SHA256SUMS.txt`、创建不可移动 tag 与草稿 Release、上传全部资产并回读状态与大小、最后正式公开 prerelease。
2. **Stable 发布**：只能从已发布的同 `<major>.<minor>.<patch>` RC prerelease 的**同一 commit SHA** 晋级，禁止跳过 RC 或混入未经 RC 验证的新提交；经全套门禁与 `release-stable` Environment 人工审批后，按同一原子草稿流程发布正式 GitHub Release。
3. **压测与疲劳测试门槛**：`release.yml` 预留 `stress_gate` 阶段槽位；`v0.1.0-rc.1` 阶段允许先跳过长测以冻结首版候选并验证发版链路，完成压测/疲劳测试与缺陷收敛后再晋级正式 `v0.1.0`。
4. **不可移动性**：已发布的 tag 与 Release 永不移动或覆盖；发现缺陷须在 `main` 修复后推进下一个 `-rc.<N+1>` 或 patch 版本。
