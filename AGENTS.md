# JobLoom Agent 开发规范

## 设计与实现

- 按[路线图](.fernflow/roadmaps/v0-polyglot-release/roadmap.md)核对开发范围。变更对外行为时，先更新 [spec/v1](spec/v1/README.md) 和一致性场景，再同步四种语言的 SDK、CLI 和 WebUI。
- 按改动范围核对 [SDK 接入](spec/v1/sdk.md)、[租约与写入保护](spec/v1/README.md#13-attempts-leases-and-fencing)、[Redis 回退](spec/v1/redis-model.md#fallback-is-a-local-availability-trade-off)和[运维权限](spec/v1/ops.md)。
- 优先使用 Job、Run 和 Schedule。DAG 仅限静态图，须拒绝循环依赖，限制规模、深度和执行开销，明确失败处理。不引入回放引擎或独立编排服务。
- 遵循[存储隔离规则](spec/v1/README.md#2-storage-and-migration-boundary)。数据库迁移只能追加，须测试升级路径，不得修改已发布的迁移文件。
- 禁止手动修改生成的副本。用 `python3 scripts/sync-contracts.py` 同步 SQL/Lua，用 `python3 scripts/sync-webui.py` 同步 WebUI 构建产物。先用 `--write` 写入，再用 `--check` 校验。

## 交付检查

- 确认依赖许可证允许随 MIT 项目分发。严禁提交密钥、凭据、Cookie、内部主机名、私网 IP 或个人绝对路径，文档和测试数据也不例外。
- 按[验证指南](docs/verification.md)分别报告契约检查、各 SDK 原生测试和跨语言互操作测试的结果。列明未执行项及原因，跳过不算通过。
