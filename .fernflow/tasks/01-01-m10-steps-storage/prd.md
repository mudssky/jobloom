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

- [ ] 验证迁移升级、同键竞争、旧尝试晚到、写入回执不确定、最后一个容量槽争抢及超限无部分写入。
- [ ] 重放窗口内存档可读，整组删除后无孤儿索引；包内资产一致，普通 Job 不要求创建任何检查点记录。
