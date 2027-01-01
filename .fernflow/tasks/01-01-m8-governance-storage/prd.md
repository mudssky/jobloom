# M8-B：治理开关、时间约束与冷却的存储协议

## Goal

为领取保护和有界维护提供加性 SQL、Redis 原子脚本、迁移验证与四语言分发资产。

## Requirements

- 按已评审契约追加 SQLite/PG 迁移及命名映射，设计领取保护、到期扫描、维护租约和活跃键查询的索引；记录 PG 锁序及 SQLite 短写事务边界。
- 完善 Redis Lua：领取、过期、取消、冷却和维护在权威存储检查，先校验再写。冷却不得依赖 min_interval_ms 是否存在，不能被较短延迟覆盖。
- 验证积压超过扫描窗口时的继续推进方式；不在单次领取做全队列扫描，不把远端共享控制交给本地回退。
- 对照父项基线验证多资源锁的稳定顺序或无等待跳过策略。复用 Worker 到期索引或等价有界索引，清理时核对维护租约和行版本/心跳，Redis 同步移除陈旧索引项；禁止按完整 Worker 列表逐条清理。

## Verification Strategy

执行 `python3 scripts/check-schema.py`、`scripts/test-services.sh python3 scripts/check-redis.py` 与适用的留存检查。用 `python3 scripts/sync-contracts.py --write` 分发并以 `--check` 核对四份副本；不得手改发布过的修订。

## Acceptance Criteria

- [x] 从旧修订升级及新库初始化后，定制名称、索引、时钟边界和约束一致，已发布修订字节不变。
- [x] 覆盖 A 键长期冷却且 B 键排在扫描窗口之后、重复维护、旧任期清理和响应丢失；脚本与四份分发资源一致。
