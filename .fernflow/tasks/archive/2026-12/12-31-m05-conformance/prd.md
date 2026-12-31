# M0.5-D：一致性场景与验证计划

## Goal

P0-14。保留原编号，扩充边界场景；按后端、运行时、HTTP 与故障注入分组。

## Acceptance Criteria

- [x] C01–C30 均有初始状态、参与者、操作、时钟、预期和适用范围
- [x] 机器验证缺失字段、编号及覆盖映射，不将跳过视为通过

## 验收记录

C01–C30 共 173 步；/usr/bin/python3 -B scripts/check-conformance.py 通过，附带检查遗漏字段、跳过和失败报告被拒绝。此项不等于 SDK 已经通过 30 项。

规范：修订 — 场景、覆盖目标和执行报告格式统一在 spec/v1/conformance。
