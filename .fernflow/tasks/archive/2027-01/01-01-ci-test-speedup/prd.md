# JobLoom GitHub CI 分层与提速

## Baseline（2027-01-01）

- GitHub `JobLoom CI`：中位 **247s**（4m07s）；最新两次全量 run `53012910642`（257s）与 `52963724348`（255s）。
- 关键步骤级剖析（基于 `gh run view 53012910642` 日志）：
  - **头部串行阻塞**：所有下游 job 均声明 `needs: [changes, contract]`，`changes` 4s 后被迫干等 `contract` 跑完 **26–32s** 才开始分配 runner。
  - **`website`（218s，全场最慢）**：
    - 路径过滤过宽（`^(website/|rust/|go/|python/|ts/|LICENSE$)`），任意 SDK 源码/测试修改均触发 218s 全量站点+示例测试；
    - `pnpm run test:services` 独占 **139–151s**，其中 `rust` 示例占 **99s**（无 Cargo 缓存且 `website/test/run-examples.mjs` 强制覆盖 `CARGO_TARGET_DIR` 到临时目录），`python` 占 **27s**（6 次 venv 安装无 pip 缓存），外加 Playwright 14–20s、pnpm 无缓存、`rustup update stable` 9s。
  - **`rust`（174s）**：
    - 本地实测全量测试执行本体仅 **14.8s**（含 Docker 20.1s）；CI 上 174s 中 ~145s 为冷下载/冷编译（缺 `Swatinem/rust-cache`、四组 feature 组合连续编译 + `rustup update stable` 11s）。
  - **`interop`（169–176s）**：
    - `scripts/check-interop.py` 独占 **129–138s** = 无 Rust 缓存冷编译 `c30`（~40s）+ 36 组 C30 用例完全串行（每组含 `now + 2s` 延迟任务空等，36 × ~2.2s ≈ **78s**），外加 `rustup update stable` 10s。
  - **`go`（124–155s）**：
    - 同 job 内串行跑两轮完整 `test-services.sh`（`--monitor` 44s + `--race` 80s）；
    - 本地 `TMPDIR=/dev/shm` 对照证实 `go/backend/sqlite` 存在严重 `ext4` `fsync` 瓶颈（`27.37s → 13.00s`，-52.5%），且后端 conformance 套件未启用 `t.Parallel()`。
  - **`webui`（93–108s）**：
    - `if` 条件含 `ts == 'true'` 导致单改 `ts/` 误触发 `webui`（实际仅依赖 `spec/v1/openapi.yaml`、`go/`、`rust/`）；且缺 Rust / pnpm / Playwright 缓存与冗余 `rustup update stable`（9–12s）。
  - **`python`（102–108s）**：
    - 本地 `pytest` 串行 301 用例耗时 **78.0s**（Top 20 全为 1.0–3.1s 租约/故障等待）；CI 上两步 `test-services.sh` 分开启停容器且无 pip 缓存。

## Scope & Implemented Changes

Commit SHA（本地 `main`，未推送）：`6734661ac7e8c9ba607467c1985872ed95ce7790`（`6734661`）

1. **`.github/workflows/ci.yml`（流水线分层、并行与全量缓存）**：
   - 新增 `concurrency`（仅取消 PR 与非 `main` 分支的过期运行，绝不取消 `main`/tag/定时/手动 run，保障 `release.yml` 对精确 `main` SHA 的门禁查询）；所有 job 补齐显式 `timeout-minutes`。
   - 新增每周定时全量巡检 `schedule`（`cron: '23 3 * * 0'`），兜底路径过滤盲区与上游漂移。
   - **路径分流收窄**：
     - `website` 仅在 `all`（无 base/tag/定时/手动或改 `spec/`、`scripts/`、`.github/`、`webui/`）或变更命中 `website/`、`README*.md`、`LICENSE`、`ts/README.md`、`*/examples/`、包清单（`Cargo.toml`/`go.mod`/`pyproject.toml`/`package.json`）时触发；普通 SDK 源码/测试改动不再触发 218s 的 `website`。
     - 新增 `webui` output，仅在 `all` 或变更命中 `webui/`、`go/`、`rust/` 时触发，消除单改 `ts/` 误触发 `webui`。
   - **关键路径并行化**：
     - 下游 job 由 `needs: [changes, contract]` 改为 `needs: [changes]`，与 `contract` 并行启动（节省 ~25s 头部等待，不削弱 `contract` 门禁）；
     - 拆出独立并行 `go-race` job，与 `go`（`--monitor`）同时执行；
     - 合并 `python` 中 `check-native.py python --monitor` 与 `check-chaos.py` 至单次 `test-services.sh`；
   - **缓存与冗余清理**：
     - 移除 `rust`/`interop`/`webui`/`website` 四处冗余 `rustup update stable`（`ubuntu-latest` 预装 `rustc 1.100+` 已远超 Rust 2024 edition 要求），改为 `rustc --version && cargo --version`；
     - 为四处补齐 `Swatinem/rust-cache@v2`（分桶 `shared-key` + `CARGO_INCREMENTAL=0`）；
     - 补齐 `webui`/`website` 的 pnpm 与 `~/.cache/ms-playwright` 缓存，以及 `interop`/`python`/`website` 的 pip 缓存。
2. **`scripts/check-interop.py`（C30 构建与用例并发化）**：
   - 使用 `ThreadPoolExecutor` 并行构建 Rust / Go / TS 夹具；
   - 36 组互不干扰的随机命名空间（独立 SQLite 文件 / PG schema / Redis prefix）C30 用例默认按 `min(8, max(2, cpu_count))` 并发执行（支持 `--jobs N`），按确定性顺序聚合证据，零削弱跨语言互操作覆盖。
3. **`website/test/run-examples.mjs`**：
   - 允许继承外部 `CARGO_TARGET_DIR`（本地默认仍隔离到临时目录），配合 CI `Swatinem/rust-cache` 复用 Rust 外部依赖编译缓存。
4. **Go 后端测试防慢优化（遵循 `test-layering.md`，仅改干净文件）**：
   - `go/backend/sqlite/backend.go` + `go/backend/sqlite/testmain_test.go`：非导出测试开关在 `package sqlite` 的 `TestMain` 中为临时测试库附加 `PRAGMA synchronous(OFF)`（生产默认不变、不引入 `testing`），消除 `ext4` `fsync`；
   - `go/backend/sqlite/backend_test.go`、`go/backend/redis/backend_test.go`、`go/backend/redis/faults_test.go`、`go/internal/conformance/runtime.go`：为彼此隔离的测试套件与子测试补齐 `t.Parallel()`。

## Before / After Verification（同机实测）

| 检查项 | 改造前（Before） | 改造后（After） | 变化 | 状态 |
|---|---:|---:|---:|---|
| 干净 `HEAD` `go test -count=1 ./...`（`JOBLOOM_STRESS_JOBS=2048`） | **79.12s**（sqlite 64.14s / pg 37.61s / redis 22.24s） | **40.41s**（sqlite 13.58s / pg 28.07s / redis 11.83s） | **-48.9%**（sqlite -78.8%） | PASS |
| 干净 `HEAD` `go test -count=1 -race ./...` | **76.68s**（sqlite 45.65s / pg 38.22s / redis 22.21s） | **38.62s**（sqlite 20.44s / pg 29.84s / redis 12.64s） | **-49.6%** | PASS |
| 最新 `ad0ddce` 官方 `check-native.py go --monitor`（`STRESS=2048`） | — | **33.47s**（134 项 / 24 套件零跳过 + 3 份 Ops 样本） | — | PASS |
| 最新 `ad0ddce` 官方 `check-native.py go --race` | — | **32.92s**（134 项 / 24 套件零跳过） | — | PASS |
| 跨语言 C30 `check-interop.py` 全量 36 组（热构建，干净 `HEAD`） | **115.83s**（`--jobs 1`）/ **92.86s**（主树串行） | **27.36s**（干净 `HEAD`）/ **25.07s**（主树并行） | **-73.0% ~ -76.4%** | PASS |
| Go 静态检查（`go mod tidy -diff` / `verify` / `gofmt` / `go vet` / `go build`） | — | 全绿 | — | PASS |
| `ruff check --config python/pyproject.toml scripts` & `node --check website/test/run-examples.mjs` | — | 全绿 | — | PASS |
| `.github/workflows/ci.yml` YAML 与路径分流矩阵断言（11 组代表路径） | — | 全绿 | — | PASS |

> **预期线上 CI 收益（待 push 后按同事件热缓存实测回填）**：
> - 日常单 SDK PR/push 跳过 218s `website`，并解除 26s 头部 `contract` 等待；
> - 热缓存下 `rust`（174s → 预计 ~55–65s）、`interop`（169s → 预计 ~40–50s）、`go`/`go-race` 并行（155s → 预计 ~45–55s）、`webui`（93s → 预计 ~40–50s）、命中时的 `website`（218s → 预计 ~70–90s）；
> - 整体 CI 墙钟时间预计由中位 **247s** 压至 **~60–90s**（日常 SDK 改动）。

## Follow-up Opportunities（未在本次修改，供后续迭代）

1. `go/internal/conformance/backend.go`（本次避开并发在途改动）和 `go/backend/postgres/postgres_test.go`：后续可在 `TestPostgres` 顶层 4 套件并行（同时保持 `storage.go` 内部串行以避免 PG `max_connections=100` 耗尽）及 `backend.go` 子测试合理并行，可将 `go/backend/postgres` 从 ~28s 进一步压到 ~10s 以内。
2. `python/tests`（当前单进程串行 78s）：后续可评估在 `[dev]` 引入 `pytest-xdist` 并验证测试间完全隔离后开启 `-n auto`。

## Acceptance Criteria

- [x] 完整记录 `website`、`rust`、`interop` 耗时根因与本地基准。
- [x] 完成 CI 路径分流与缓存/测试提速，不削弱跨语言 interop 与发布门禁。
- [x] 相关本地校验与测试全绿，工作树中用户全部在途文件完好无损。
