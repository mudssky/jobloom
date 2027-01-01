# M10-B：检查点存储、租约校验与级联清理

## Goal

为已提交的步骤提供加性 SQL、Redis 原子操作、随 Job 删除的存档及分发资源。

## Requirements

- 追加可按 Job 和版本化步骤身份精确查询的 SQL 资产与 Redis 键/脚本。检查 Job 仍在运行、当前 Attempt、token、有效租约及执行截止时间后再条件写入。
- 唯一性、已用容量和结果落库同事务或同脚本提交。Redis 先验证再写，支持分辨未命中与序列化 null；不得持锁执行外部函数。
- 明确 Job 与整批 Run 清理时的检查点删除及索引预算；保持命名空间隔离，不用全局扫描或独立早到期 TTL。

## Verification Strategy

执行 `python3 scripts/check-schema.py`、`scripts/test-services.sh python3 scripts/check-redis.py` 与适用的留存检查。用 `python3 scripts/sync-contracts.py --write` 分发并以 `--check` 核对四份副本；不得手改发布过的修订。

## Acceptance Criteria

- [x] 验证迁移升级、同键竞争、旧尝试晚到、写入回执不确定、最后一个容量槽争抢及超限无部分写入。
- [x] 重放窗口内存档可读，整组删除后无孤儿索引；包内资产一致，普通 Job 不要求创建任何检查点记录。

## 存储交付（2027-01-02）

- 追加 SQL 0006，两种引擎均由原 Job 级联删除，独立于可轮转的尝试历史。双唯一键、精确字节、复用对和序号约束；最长命名空间、同名冲突、历史升级和 PG 两连接最后一槽验证通过。
- Redis 0004 一单一哈希，无独立 TTL；脚本校验运行所有权、截止、同键及容量后一次写入。隔离实例覆盖 8 个竞争者、丢弃真实响应、旧主拒写、原地重放和整组清理。旧阶段逐页升级，在最终屏障前拒绝普通操作。
- `sync-contracts.py --write` 后四份资源 `--check` 一致；SQLite 15 项，含 PostgreSQL 共 27 项；Redis 39 项，留存 16 项通过。脚本 lint、7 项回归、时区重建、88 项静态向量、两份 OpenAPI、扩展及现有 WebUI 资源检查通过。SDK 的事务实现及原生验证在 C–F，未计作本轮存储验证。
- 规范：已更新存储说明及可执行探针；不复制 SDK 层完整 JSON 校验到 Lua，不重写历史迁移。
