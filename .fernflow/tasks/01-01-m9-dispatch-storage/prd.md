# M9-B：发生点入队、墓碑和批收尾的存储协议

## Goal

定义并验证同一存储内的定时投递与收尾入队，保证旧游标或重复结算不会产生新 Job。

## Requirements

- 在 SQL 增量迁移与 Redis 模型实现中区分投递描述、发生点和目标 Job，保留历史与墓碑代次。自动派发须在同一权威操作中核对 revision、发生点和必要的 Leader 身份。
- 定义批收尾记录的唯一性和快照；覆盖正常完成、取消、过期、租约回收等路径，避免最后成员和整批取消重复触发，收尾不计入原批次。
- 列出 SQL 锁序，Redis 在任何写入前验证输入冲突、容量和状态，不能依赖 Lua 运行时异常回滚；明确清理和回执核对窗口。
- 验证 SQL 到期索引/查询计划及 Redis 等价有界读取；覆盖暂停、恢复、改期、注销和同名重建后的索引维护。候选只供发现，派发时仍要复核发生点和身份。

## Verification Strategy

执行 `python3 scripts/check-schema.py`、`scripts/test-services.sh python3 scripts/check-redis.py` 与适用的留存检查。用 `python3 scripts/sync-contracts.py --write` 分发并以 `--check` 核对四份副本；不得手改发布过的修订。

## Acceptance Criteria

- [x] 新建/升级、旧游标、同名重建、重复结算与故障下无孤立收尾或已推进却无派发结果的发生点。
- [x] 覆盖同一 Run 两次进入终态及不同子 Run 的隔离；分发脚本能校验四份相同资产。

## 交付与验证（2027-01-01）

- SQL 0005 在原账本追加，0001–0004 原始摘要未变；隔离服务 `scripts/test-services.sh` 内 `check-schema.py --postgres` 23 项、`check-redis.py` 32 项、`check-retention.py` 15 项通过。含 4162 计划的时间/ID seek、暂停/墓碑、碰撞回滚、收尾唯一性及独立留存。Lua 另覆盖 8 方发生点/手动请求竞争、跨 18 次终态、整批取消、子 Run 隔离和最后一组冲突零写入。
- 另用 0001 / 0002 历史 Lua 在隔离前缀各写入 35 个计划，一个暂停和一条回调记录；离线升级到 0003 分页 16/16/3，历史仍在、34 条到期、旧脚本拒绝新布局。SDK 的事务实现、历史 SDK 客户端和跨语言验证归后续任务。
- `sync-contracts.py --write` 再 `--check` 四端一致；静态场景 76、OpenAPI、脚本单测和 lint 通过。静态检查不等于 SDK 执行，本波不声明 SDK 通过。
- 规范：已在 `spec/v1/schema/README.md` 与 `spec/v1/redis-model.md` 沉淀跨语言私有编码、锁序、回执窗口和分步升级；不新增重复的工程规范。
