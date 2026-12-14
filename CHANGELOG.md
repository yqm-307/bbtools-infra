# Changelog

本文件记录 `bbtools-infra` 所有面向消费者的接口、行为与发布变更，格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本与弃用规则见 [稳定契约与发布策略](docs/stability.md)。

## [Unreleased]

## [0.1.0] - Unreleased

### Added
- 确立模块稳定分级：根公共头、`net`（含 TLS）、`http`、`redis`、`rpc`、`mongo`、`config` 为 **Stable**；`mcp`、`consul` 为 **Experimental**（不稳定，使用须慎重）。
- 新增公共版本头 `bbt/infra/Version.hpp`，提供 `BBT_INFRA_VERSION_*` 编译期三段版本号宏、`BBT_INFRA_VERSION_AT_LEAST` 比较宏与 `BBT_INFRA_DEPRECATED(since, replacement)` 弃用宏。
- 建立公开 API 符号基线（`docs/api-surface.json`）、版本同源校验、`DOCS_WERROR=1` 文档门禁、GitHub Pages 自动文档站（HTML + `/ai/` 分层 Markdown）及受控发版流水线（`.github/workflows/release.yml`）。

### Changed
- 固化关闭控制面语义、HTTP 协程客户端收敛与旧网络接口退役后的首个发布候选基线（用于 `v0.1.0-rc.1` 压测/疲劳测试收口与后续 `v0.1.0` 同 SHA 晋级）。
- 均衡日常 CI 与重度门禁：日常 PR 并行执行文档与公开契约检查，并跳过仅供 `live` 使用的 `deps-bundle` 打包上传。
