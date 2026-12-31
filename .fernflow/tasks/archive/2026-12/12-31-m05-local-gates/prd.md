# M0.5-I：独立包门禁与可复现存储测试环境

## Goal

P1-07 和 P0-14 前置基础门禁。避免 M4 才发现发布包缺资源、零 CGO 与 race 冲突或依赖开发者数据库。

## Acceptance Criteria

- [x] CI 按契约、Rust、Go、Python 和 TS 独立验证；零 CGO 和 race 分开
- [x] 临时存储服务仅绑定环回、生成短期凭据、退出清理，在隔离实例验证 Lua 与 DDL；记录本地重跑方法与真实集成门槛

## 验收记录

actionlint、bash -n、OpenAPI 校验通过。scripts/test-services.sh 以新建 PG 17 和 Redis 8.2.9 执行事务 DDL 和 10 项 Lua 测试；注入命令退出 23 后确认退出码保留且临时容器清理。SDK 集成在 M1/M2 收口；没有触发远程 CI。

规范：已有覆盖 — 工具链验证与分发规则记录在 docs/verification.md，自动检查位于项目 CI。
