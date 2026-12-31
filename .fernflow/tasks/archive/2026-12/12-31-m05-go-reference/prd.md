# M0.5-F：Go 参考实现与安全 Ops

## Goal

校准 Go Memory、门面、HTTP 安全边界，消除共享切片和错误断言。

## Acceptance Criteria

- [x] P0-02~06、08、11~13、P1-01/04/08/10 的参考实现与回归通过
- [x] 零 CGO 及 race 独立验证，HTTP 投影、授权、过滤和错误可复核

## 验收记录

CGO_ENABLED=0 vet/test 及 CGO_ENABLED=1 go test -race -count=2 ./... 通过。实际 HTTP 18 项成功响应逐一对照 OpenAPI Schema；Node 客户端挂载访问健康、游标分页 15 项、权限、取消、异步 Run Now 与历史均通过。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
