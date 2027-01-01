# JobLoom 贡献指南

JobLoom 采用 MIT 许可证，提供嵌入式任务队列、批处理引擎、定时调度器和联邦运维控制台。各阶段的开发范围见[路线图](.fernflow/roadmaps/v0-polyglot-release/roadmap.md)。

## 变更流程

- **规范先行**：变更对外行为前，先更新 [spec/v1](spec/v1/README.md) 和一致性测试场景。四种语言的 SDK、[CLI](go/cmd/jobloom/) 和 WebUI 统一遵循规范定义的 API 动词。
- 数据库迁移只能追加，必须测试升级路径，不得修改已发布的迁移文件。
- 禁止手动修改生成的副本。用 `python3 scripts/sync-contracts.py` 同步 SQL/Lua，用 `python3 scripts/sync-webui.py` 同步 WebUI 构建产物。两者都先用 `--write` 写入，再用 `--check` 校验。
- 按[验证指南](docs/verification.md)分别报告契约检查、各 SDK 原生测试和跨语言互操作测试的结果。跳过不算通过。

## 关键约束

- 依赖的许可证须与 MIT 开源分发兼容。严禁提交密钥、凭据、Cookie、内部主机名、私网 IP 或个人绝对路径，文档和测试数据也不例外。
- [SDK](spec/v1/sdk.md) 不绑定特定 Web 框架。Go 发布产物必须采用纯 Go 构建（`CGO_ENABLED=0`）。Rust 默认只启用 `memory`，数据库驱动、HTTP 适配器和 WebUI 按需启用。
- 优先使用 Job、Run 和 Schedule。DAG 仅限静态图，必须拒绝循环依赖，限制图规模、深度和执行开销，并明确失败处理规则。不引入回放引擎或独立编排服务。
- 通过 `DatabaseNamingConfig` 配置 PostgreSQL 的 schema 和各 SQL 后端的表前缀，禁止硬编码表名。
- Worker 每次心跳、完成、失败或重试时，必须原子校验任务运行状态、租约有效性和 `(job_id, attempt_id, fencing_token)`。若 Worker 已失去执行权，返回 `fencing_mismatch`，不得修改状态。
- Redis 默认使用 `FailClosed`。显式启用 `FallbackMemory` 后，仅尚未发往 Redis、允许丢失且不带提交回执的独立任务可回退到本地内存。回退期间，健康检查必须报告 `backend_mode=redis_memory_fallback` 和 `degraded=true`。
- [运维接口](spec/v1/ops.md)默认只读，查询无需注册业务处理器。控制和重放操作须分别授权。
