# M0.5-H：存储资源单一真源与打包校验

## Goal

P1-07。同一 SQL/Lua 通过可复现的同步工具分发到各包，校验漂移。

## Acceptance Criteria

- [x] 两种发布包各自携带同一份 SQL 和 Lua
- [x] 离线检查发现漂移时失败

## 验收记录

scripts/sync-contracts.py --check 校验三份资源，临时目录主动制造漂移后非零退出。CGO_ENABLED=0 go list 核对三份 embed，cargo package --allow-dirty --list 核对三份 contracts。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
