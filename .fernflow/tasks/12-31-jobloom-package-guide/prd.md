# C1、C3：核对 Python 安装选项与贡献指南入口

## Goal

核实 Python cli extra 的兼容性及旧交接文档状态，按确认结论清理失效入口，保留 Rich 进度支持与独立 Go CLI。

## Requirements

- C1 · `python/pyproject.toml:18–19` 同时存在 `cli`（Typer、Rich）与 `progress`（Rich）。审查时未发现 Typer 调用或 Python 命令入口，`python/src/jobloom/progress.py:34` 使用 Rich；`spec/v1/sdk.md:15` 明确 CLI 为独立 Go 可执行文件。仓内无调用不等于外部无人安装。
- C3 · `AGENTS.md:41` 指向的 `docs/codex-handoff.md` 在审查工作区中已标记删除，但不属于此任务。确认最终文档状态，必要时将过时引用改为现有路线图和 `docs/verification.md`；不恢复、删除或代为提交别人的文档改动。
- 不动 C2：Rust 的 `memory` 特性暂保留，禁用特性涉及默认构建、共享领域函数和 Redis 降级，不属配置清理。

## Acceptance Criteria

- [x] 复查 Python 包、测试、构建、CI、文档和已发布使用方式；明确删除旧 extra 对 `jobloom[cli]` 使用者的影响。确认无兼容需求后才移除，否则保留并记录迁移决定。
- [x] 保留 `progress`、核心零强制依赖与独立 Go CLI；Python 包元数据和实际安装行为与决定一致，未引入新的运行时依赖。
- [x] 贡献指南指向可用的项目内文档，不覆盖官网任务的 README、示例和 CI，不夹带工作区已有删除。

## Verification Strategy

核查引用及相对链接；若修改包元数据，在隔离环境构建并核对 wheel 的 extras 与依赖，验证基础安装、可选 Rich 进度及现有 TTY / 非 TTY 用例。配置本身不新增单元测试。

## Delivery

移除未提供 Python 命令入口的 cli extra。仓库、CI 和历史未发现 jobloom[cli] 安装用例，核查时无远端发布标签，PyPI 项目查询返回 404。无法排除私有安装者：实测 uv 对旧 [cli] 发出警告，只安装核心包，不再附带 Typer / Rich；需要进度显示用 jobloom[progress]，需要 Typer 则由应用显式声明，独立命令仍使用 Go CLI。

Python 3.12 的隔离环境中，改动前后均从 sdist 构建 wheel。基础安装无强制依赖，[progress] 安装 Rich，ASGI、TTY、非 TTY 和进度用例通过；wheel 内容只差元数据及校验清单。贡献指南改指已跟踪的路线图和验证文档，未处理原交接文档删除或官网工作。

规范：已有覆盖 — spec/v1/sdk.md 指定独立 Go CLI；保留核心零强制依赖和 progress，无需新增协议或安装别名。
