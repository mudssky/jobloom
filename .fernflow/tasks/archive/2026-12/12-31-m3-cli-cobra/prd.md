# M3 CLI：使用 Cobra 承载现有命令树

## Goal

按用户确认的 project-standards CLI 选型迁移命令分发，保留已有 JSON、参数、权限、退出码和零 CGO。

## Acceptance Criteria

- [x] Cobra 真实子命令和层级帮助可用，兼容已有用法和 JSON 不泄漏敏感输入
- [x] 原 CLI、联邦、权限和异常回归通过，Go 1.24 无 CGO 构建和 race 通过

## 验收记录

Cobra 1.10.2 真实命令树与层级帮助；旧版与新二进制运行 25 组参数、SQLite 读写边界和错误命令，JSON 与退出码 25/25 完全一致。Go 1.24.13 下 tidy、verify、vet、CGO=0、race 与隔离 PostgreSQL/Redis 通过。原生 SDK 根包依赖树不含 Cobra，Linux 实机运行、Windows amd64 仅交叉编译。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
