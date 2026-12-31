# JobLoom Spec v1 — Standalone Redis Data Model & Fallback Contract

JobLoom supports **standalone Redis** (no SQL database required) for high-throughput, low-latency, or stateless-app workloads, PLUS an explicit **local memory fallback** policy.

## 1. Keyspace Layout (Configurable prefix, default `jobloom`)

| Key | Redis Type | Purpose |
| --- | --- | --- |
| `{p}:job:{id}` | `HASH` | Job metadata, payload JSON, status, priority, `fencing_token`, `active_attempt_id`, `locked_by`, `locked_until` |
| `{p}:q:{queue}:ready` | `ZSET` | Ready jobs scored by `(-priority * 1e13 + run_at_ms)` so highest priority & earliest timestamp pop first |
| `{p}:q:{queue}:delayed` | `ZSET` | Future/retry jobs scored by `run_at_ms` |
| `{p}:q:{queue}:leases` | `ZSET` | Running job IDs scored by `locked_until_ms` for O(log N) expired-lease rescue |
| `{p}:q:{queue}:dedup` | `HASH` | `dedup_key -> job_id` for active (`pending`/`retry_wait`/`running`) jobs |
| `{p}:q:{queue}:dlq` | `ZSET` | Dead-letter job IDs scored by `finished_at_ms` |
| `{p}:job:{id}:attempts` | `LIST` | Bounded attempt JSON records (default keep last 20) |
| `{p}:run:{id}` | `HASH` | Batch `Run` metadata & counters |
| `{p}:run:{id}:jobs` | `SET` | Member job IDs of a batch `Run` |
| `{p}:sched:{id}` | `HASH` | Schedule state (`enabled`, `paused`, `running_run_id`, `next_run_at`, stats) |
| `{p}:sched:{id}:runs` | `LIST` | Bounded schedule run history JSON (`LTRIM` keep last `history_limit`, default 100) |
| `{p}:leader:{lock_name}` | `STRING` | Leader lease (`holder_id:generation`) set with `SET NX PX` |
| `{p}:cache:{key}` | `STRING` | Optional task result cache with native Redis TTL (`PX`) |
| `{p}:notify:{queue}` | `PUBSUB` | Optional instant worker wake-up notifications |

## 2. Atomic Lua Operations (Mandatory)

To match SQL atomicity across multiple workers, Redis implementations MUST execute these transitions via Lua scripts:
1. **`enqueue_dedup.lua`**: Check `{p}:q:{queue}:dedup[dedup_key]`. If present and status is `pending|retry_wait`, compare `priority` and update score in `ready`/`delayed` in place if higher; otherwise insert new job + dedup entry + `PUBLISH` wake-up.
2. **`promote_and_claim.lua`**: Move due entries from `delayed` (`score <= now_ms`) to `ready`; pop up to `limit` highest-priority items from `ready`; increment `fencing_token`; set `status=running`, `locked_by`, `locked_until`; add to `leases` ZSET.
3. **`complete_or_fail_fenced.lua`**: Verify `HGET job fencing_token == expected_token && active_attempt_id == expected_attempt_id`. On mismatch return `FENCING_MISMATCH`. Otherwise update job status, remove from `leases`, remove `dedup` if terminal (`completed|dead|cancelled`), push to `delayed` or `dlq` as needed.
4. **`rescue_expired_leases.lua`**: Pop IDs from `leases` with `score <= now_ms`, verify still `running`, transition to `retry_wait` (delayed) or `dead` (dlq), mark stale attempt `lost`.
5. **`claim_schedule_cas.lua`**: Atomically verify `enabled == 1 && paused == 0 && running_run_id == "" && next_run_at <= now_ms`, set `running_run_id` and compute/store `next_run_at`.

## 3. Fallback Policy (`FallbackPolicy`)

- **`FailClosed` (Default)**: Redis unavailability returns `backend_unavailable` immediately. Recommended for business-critical durable queues.
- **`FallbackMemory`**:
  - When Redis fails initial connection OR consecutive health probes fail beyond threshold:
    - Switch active delegate to an embedded `MemoryBackend` so the host process keeps operating.
    - `/api/v1/health` MUST report:
      ```json
      {
        "backend_mode": "redis_memory_fallback",
        "degraded": true,
        "degraded_reason": "redis unreachable; serving via local in-memory fallback"
      }
      ```
    - Background reconnect probe checks Redis periodically; once healthy again, newly submitted jobs resume on Redis while in-flight fallback jobs drain cleanly.

## 4. Documented Trade-Offs (Standalone Redis)
- No SQL transactional enqueue with application tables (use SQLite or PostgreSQL if strict business-DB atomicity is required).
- Schedule & attempt history is bounded (rolling last `N` records) rather than unbounded SQL audit logs.
- Durability depends on Redis RDB/AOF configuration.
