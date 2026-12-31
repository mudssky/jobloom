# JobLoom Official Topologies & Best Practices

This guide defines the **recommended deployment topologies**, **explicit anti-patterns**, and **production engineering guidelines** for JobLoom (`spec/v1`).

## Core Principle: Single Authoritative Backend

Every JobLoom instance operates against **one authoritative backend** (`Memory`, `SQLite`, `PostgreSQL`, or `Redis`). Scale smoothly by switching one configuration line without rewriting business handlers or Ops UI:

```text
Prototype / Tests: Memory  ──►  Single-Host Durable: SQLite  ──►  Multi-Instance HA: PostgreSQL
                                                                      └─ (Stateless / High-Throughput: Redis)
```

---

## 1. Recommended Deployment Topologies

### Topology A — Single SQLite (Recommended Default for Single-Host Apps)
- **Best for**: Personal self-hosted services, desktop apps, single-container deployments, small-to-medium crawlers and media pipelines.
- **Why**: Zero external infrastructure, tiny resident memory (RSS), durable across restarts, full support for `Run`, `Schedule`, `DLQ`, and long-term run history.
- **Shared DB vs. Dedicated `jobloom.db`**:
  - **Shared host DB (`table_prefix = "jobloom_"`)**: Choose this when write volume is moderate and you need **transactional enqueue (`enqueue_in_tx`)** atomically committed with business table updates.
  - **Dedicated `jobloom.db`**: Choose this for write-heavy workloads (e.g., high-frequency crawlers with frequent lease heartbeats/phase updates) so queue writes never contend with application reads/writes under SQLite `BEGIN IMMEDIATE` locking.
- **Required SQLite settings**: `WAL` mode, `foreign_keys = ON`, bounded `busy_timeout` (e.g., `5000ms`).

### Topology B — Single PostgreSQL (Gold Standard for Distributed / Multi-Instance Production)
- **Best for**: Multi-replica web services, high-availability workers, medium-to-large distributed crawlers and ETL pipelines.
- **Why**: **No extra Redis cluster required.** PostgreSQL natively provides:
  - Concurrent multi-worker claiming via `FOR UPDATE SKIP LOCKED`;
  - Sub-10ms worker wake-ups via `LISTEN/NOTIFY` (with polling fallback);
  - Distributed schedule safety via occurrence CAS and `LeaderLock` (advisory locks / lease table);
  - Full `enqueue_in_tx` transactional atomicity with application tables.
- **Isolation**: Configure a dedicated `DatabaseNamingConfig { schema: Some("jobloom"), table_prefix: "jobloom_" }` when sharing a host PostgreSQL database.

### Topology C — Standalone Redis (Stateless Microservices & Low-Latency High-Throughput Queues)
- **Best for**: Services without an SQL database, latency-sensitive fan-out, ephemeral notifications, cache warming, or bursty scraping.
- **Why**: Pure Redis (`ZSET + Hash + Lua` atomic transitions) runs independently with low latency and high throughput.
- **Fallback Policy (`FailClosed` vs. `FallbackMemory`)**:
  - Default is **`FailClosed`** (returns `backend_unavailable` when Redis is unreachable). Keep `FailClosed` for any business-critical durable workload.
  - Enable **`FallbackMemory`** *only* for **independent, disposable jobs** where losing queued items on process restart is acceptable. Per `spec/v1` §3, uncertain writes, active leases, batch `Run`s, and `Schedule` ownership MUST NEVER silently fail over to local memory; while degraded, `/api/v1/health` reports `backend_mode = "redis_memory_fallback"` and `degraded = true`.
- **Known Trade-Offs**: No SQL transactional enqueue with application tables; attempt and schedule history is bounded (rolling last `N` records); durability depends on Redis RDB/AOF configuration.

### Topology D — Pure Memory (Development, Tests, One-Off Scripts)
- **Best for**: 5-minute onboarding, deterministic unit/conformance tests, short-lived CLI scripts.
- **Trade-Off**: Volatile across process restarts; single-process only. Do not use for durable production workloads.

### Topology E — Federated Multi-Service Ops Monitoring (Recommended Operations Pattern)
- **Best for**: Operating multiple heterogeneous services (e.g., Rust + Go + Python apps) from a single dashboard.
- **How**: Each service chooses its own optimal single-authority backend (SQLite, PostgreSQL, or Redis) and exposes `/_jobloom/api/v1/*`. Point `jobloom ui --endpoints ...` (or a host control plane) at all services to monitor health, `degraded` fallback alerts, schedules, batch runs, and DLQs in one unified view.

---

## 2. Explicit Anti-Patterns (Avoid These)

1. **Do NOT combine `SQLite + Redis` or `PostgreSQL + Redis` as a dual-authority backend for the same queue.**
   - Single-host apps already get durability and speed from **Single SQLite** (split into `jobloom.db` if write-heavy) without adding Redis RSS or split-brain complexity.
   - Multi-host apps already get concurrency and low latency from **Single PostgreSQL** (`SKIP LOCKED` + `LISTEN/NOTIFY`) without running a second stateful system.
   - *Acceptable multi-instance separation*: If one large application genuinely has both durable business jobs and disposable high-frequency async tasks, instantiate **two separate JobLoom instances** — one backed by SQLite/PostgreSQL, one backed by Redis — each owning its own disjoint queues and authority.
2. **Do NOT place SQLite on network filesystems (NFS / SMB) for multi-host sharing.**
   - Whenever multiple machines or containers must share a queue, switch directly to **Single PostgreSQL**.
3. **Do NOT expose write-enabled Ops endpoints without authorization.**
   - Always separate read-only observability access from control mutations (`run`, `pause`, `cancel`, `retry`, `rerun-failed`, `clone`).

---

## 3. Production Handler & Operations Checklist

1. **Write Idempotent Handlers (At-Least-Once Delivery)**:
   - Durable backends guarantee *at-least-once* delivery within the retry budget, not *exactly-once* external side effects. Always guard writes with a business idempotency key, conditional update, or outbox.
2. **Use `dedup_key` for Priority Jump-Queues, `submission_id` for Request Retries**:
   - Use `dedup_key` when logical work should coalesce (and bump priority in place when re-requested urgently).
   - Use `submission_id` when a client retries an HTTP request after a network timeout so the exact enqueue intent is never duplicated.
3. **Use `RetryAfter` for Rate-Limited Upstreams**:
   - In crawlers and third-party API scrapers, return explicit `RetryAfter` from the handler on HTTP `429` so JobLoom honors the upstream cooldown directly without adding random policy jitter.
4. **Never Log Sensitive Payloads**:
   - Treat `payload_json` and `result_json` as opaque business data. Emit only bounded metadata (`job_id`, `run_id`, `job_type`, `phase`, `duration_ms`, `error_code`) to logs and low-cardinality metrics (`service`, `queue`, `job_type`, `status`, `backend_mode`).
5. **Plan Retention Early**:
   - Schedule periodic pruning of terminal `jobs`, `attempts`, and `schedule_runs` (keeping DLQ retention independent) so database size stays bounded over months of operation.
