# 远期探索：轻量步骤存档（Step Checkpoint）、任务依赖（depends_on）与可选挂起信号（Wait/Signal）

> 状态：远期规划（`planning`，排期在 M7 之后的 `v0.4.0+`）。当前阶段仅保留设计脉络与分档边界，不改动 `spec/v1` 或现有代码。

## 背景与定位

随着 AI Agent 工作流与多步数据/爬虫流水线增多，业务开始出现两类超越“单步独立任务”的诉求：
1. **长耗时/高成本步骤断点续跑**（如多步 LLM 调用或媒体处理中途崩溃重试，希望跳过已完成步骤、不重复烧 Token）；
2. **多任务扇出与汇聚**（如并行抓取 N 个详情页，全部完成后自动触发 1 个汇总任务，避免在业务代码里手写易错的计数器与分布式锁）。

同时保持 JobLoom 的核心基因不变：**零独立编排 Server、直接复用既有 PostgreSQL / SQLite / Redis、四语言原生一致（Rust / Go / Python / TS）、不强迫用户学习重型确定性回放引擎**。

## 分档演进思路（借鉴 DBOS 数据库检查点 + 轻量依赖）

### 第一档（优先，极轻高性价比）：`Step Checkpoint` + 轻量 `depends_on`
1. **步骤存档 `Step Checkpoint`**：
   - 新增单张可选增量表 `jobloom_step_checkpoints (job_id, step_key, status, output_json, created_at)`，联合唯一键 `(job_id, step_key)`，不改动现有调度主循环；
   - 四语言 SDK 在 Handler 上下文提供极简原语 `step(key, fn)`：命中已完成记录直接反序列化返回，未命中则执行 `fn()` 并将可 JSON 序列化的结果原子落表；
   - 任务崩溃/超时经 JobLoom 正常重试时，已成功步骤毫秒级跳过，直接从失败处续跑；WebUI 详情页只读展示步骤时间线。
2. **声明式任务依赖 `depends_on`**：
   - 允许入队时声明前置任务 ID 列表（`depends_on: [jobA, jobB, ...]`）；所有前置达到 `completed` 时由存储层原子解除阻塞，将下游任务转为可领取；
   - 解决 85% 的扇出/汇聚协调需求，将计数、幂等与竞态收口至框架层。

### 第二档（按需评估）：挂起与外部信号唤醒 `Wait / Signal`
- 仅在真正出现「等待人类审批数小时 / 跨天休眠且等待期间必须释放 Worker 并发槽位」场景时开启；
- 引入 `waiting` 挂起状态与 `jobloom_signals` 表：Handler 调用 `wait_for_signal(event_name)` 或长休眠后立即释放 Worker 槽位；外部调用 `signal(job_id, event_name, payload)` 或定时器到期后任务重新变为 `pending`，配合第一档 `Step Checkpoint` 快进至挂起点继续执行。

## 明确非目标与边界

- **不做重型中心编排 Server / Rust FFI 内核**：四语言继续保持纯原生轻量库，零额外部署；
- **不做金融级代码重放沙盒**：不强制要求业务代码完全确定性，仅要求 `step_key` 在单个 Job 内唯一且步骤输出可 JSON 序列化；
- **凭据红线不变**：步骤存档 `output_json` 与信号 `payload` 严禁存放明文密钥、Cookie 或凭据。
