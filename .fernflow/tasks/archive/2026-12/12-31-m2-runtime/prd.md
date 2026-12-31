# M2-A：Go 运行时与调度

## Goal

补齐 Go Worker、重试策略、限流、缓存、调度及关停。

## Acceptance Criteria

- [x] 运行时、Cron 与健康状态可测试
- [x] 无 CGO 核心依赖且 race 通过

## 设计依据

robfig/cron 支持可选秒字段；对齐 spec/v1 的数值语法、春季跳过、秋季只执行较早 UTC 时刻。固定周期按原时刻锚定，停机积压默认合并一次；测试与 Rust 相同的 IANA 向量。

运行时批同时准备可选依赖及模块注册，便于后续存储/HTTP 实现按独立文件范围验证，避免在并行批重复编辑依赖清单。

### 复核补充：恢复不等待长延迟任务

复核跨语言运行时时发现，以健康展示模式作为调度开关会让一个很久以后才到期的本地任务阻断已经恢复的 Redis 调度与回收。先澄清 Redis 协议，再在 Go 和 Rust 分开检查调度权威可达性，保留排空期 degraded 展示与 Redis 原子裁决。

## 验收记录

Go 1.24.13：CGO_ENABLED=0 vet、go test -count=2 -cover、独立 consumer 实际注册/入队/运行、无外部驱动默认依赖；CGO_ENABLED=1 go test -race -count=3 全绿，根包语句覆盖率 89.9%。新增可复用 C06/C15/C22/C28（含 DST 与真实 Start）、后台续租失租、批量/回执/代次/分页等验证；Go 与 Rust 分离健康和调度可达性。Rust 四后端全功能 142 项通过，新增断连后带 24 小时本地延迟任务的 Redis 恢复调度专项另外连跑三轮成功，clippy -D warnings 通过。正式持久化与 CLI 仍需下一批验收。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
