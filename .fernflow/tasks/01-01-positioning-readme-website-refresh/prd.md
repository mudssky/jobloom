# 优化 README 与官网（website/），突出跨语言多进程并发、零中间件与差异化优势

## 背景与痛点

当前 `README.md`、`README.zh-CN.md` 和 `website/` 偏重规格清单式陈述，读起来比较平淡，没有在首屏第一眼讲出 JobLoom 对比 River、Asynq、Celery、Oban、Temporal 等主流框架的真正差异化护城河与落地场景。

## 目标内容升级

1. **首屏一句话定位与痛点共鸣**：
   - 突出「**零额外部署、共享一张现有数据库（PostgreSQL / SQLite / Redis），即可驱动 Rust / Go / Python / TypeScript 多进程跨语言 Worker 协同**」；
   - 面向真实主力场景：多源爬虫调度、日均几十万级业务异步队列、混合技术栈（如 Go 控制面 + Python AI/爬虫 Worker）。
2. **核心优势卡片（对标商业版 Pro 能力，MIT 开源标配）**：
   - 跨语言在线 Worker 自发现（`workers` + `metadata_json`）；
   - 跨进程资源级限流与全局/本地并发双上限（`concurrency_key`、`resource_limits`、规划中的 M7 `global_limit`/`local_limit`）；
   - 规划中的轻量 DB 驱动动态配置与 Schema 校验（不另搭 Apollo/Nacos）；
   - 差异化留存清理（成功任务与报错死信按不同窗口独立清理，如成功留 1 天、报错留 7 天）；
   - 内嵌单服务 + 多服务联邦 Ops WebUI。
3. **诚实清晰的竞品定位对比表**：
   - 对比 River / River Pro、Asynq、Oban / Oban Pro、Celery / Dramatiq、Temporal，既说清我们的跨语言零中间件甜点区，也诚实标明适用边界（如不做重型金融 Durable Execution 重放引擎）。
4. **实战架构示例**：
   - 给出「Go 控制面 + Python 外部 Worker 共享 PostgreSQL」的极简双端代码与交互图（完全脱敏，不出现任何私有项目或内网信息）。
