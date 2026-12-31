# JobLoom Shared & Federated Ops WebUI (`webui/`)

Target: Milestone M3 in `docs/codex-handoff.md`.

## Design Goals
1. **Single-Service Embedded Mode**: Builds to a compact static bundle embeddable in Rust (`rust-embed`) and Go (`go:embed`) under `/_jobloom/` with zero external CDN dependencies.
2. **Multi-Service Federated Mode**: Accepts a list of upstream JobLoom endpoints (e.g. `melo`, `xdl`, `lifeops`, crawlers) and aggregates health, degradation warnings (`redis_memory_fallback`), schedules, batch runs, and DLQ queues in one console.
3. **Core Views**:
   - **Overview & Health**: Backend mode badge, degraded fallback banner, leadership indicator (`single | leader | standby`), queue depth & DLQ cards.
   - **Schedules**: Cron/interval, next/last run, lag, consecutive failures, one-click **Run Now**, Pause/Resume, and slide-out run history drawer.
   - **Batch Runs**: Progress bar, throughput & ETA, Pause/Resume/Cancel, one-click **Rerun Failed** and **Clone**.
   - **Jobs & DLQ**: Filter by queue/status/run_id, inspect active `phase` & attempts, Retry / Cancel / Bulk DLQ Replay.
