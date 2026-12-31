# M3-B：Go CLI、Go 宿主和 Rust 嵌入同一静态产物

## Goal

提供 Go 独立静态资源包、CLI 直接打开和 Rust feature 挂载，仅构建时需要前端工具。

## Acceptance Criteria

- [x] Go 零 CGO、Rust 可选 webui，默认 SDK 不强制加载资源
- [x] 同源资源与 API 路由分开，网关直连、服务授权提示和错误路径安全
- [x] 打包资源一致性脚本、嵌入和联邦集成测试通过

## 验收记录

Go 独立 webui.Handler 和 CLI 的 Gateway 组合、Rust 的 webui + rust-embed 及可选 Axum 路由均已落地。sync-webui.py 核对两份可独立打包的 15 个文件、每份 837349 字节；从非源码 cwd 启动 Go、Rust，逐文件 HTTP 比对并验证默认 403、异常路由不回落。Go 1.24 零 CGO vet、webui/CLI race、独立消费者、Windows amd64 与 Linux arm64 交叉编译通过。新 GET services?permissions=1 按 caller 和 upstream 双向授权，旧 JSON 保持原样。Rust webui 4、webui+axum 5、Ops 8、doctest 3 项通过，默认树不含嵌入依赖，cargo package --list、Clippy 与格式检查通过。

规范：已有覆盖 — spec/v1 规定行为，自动化检查负责回归，无需再建 FernFlow 规范。
