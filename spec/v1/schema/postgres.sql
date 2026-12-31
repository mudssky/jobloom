-- JobLoom Spec v1 — PostgreSQL Schema (Default table prefix: jobloom_)
-- Implementations MUST support qualifying tables with DatabaseNamingConfig.schema
-- and replacing `jobloom_` with DatabaseNamingConfig.table_prefix.
-- Distributed claim query pattern:
--   WITH next_job AS (
--     SELECT id FROM jobloom_jobs
--      WHERE queue = $1 AND status IN ('pending', 'retry_wait') AND run_at <= NOW()
--      ORDER BY priority DESC, run_at ASC
--      FOR UPDATE SKIP LOCKED
--      LIMIT $2
--   )
--   UPDATE jobloom_jobs j SET ... FROM next_job WHERE j.id = next_job.id RETURNING j.*;
-- Optional instant wake-up channel: `NOTIFY jobloom_queue_<queue>, '<job_id>';`

CREATE TABLE IF NOT EXISTS jobloom_runs (
    id                 TEXT PRIMARY KEY,
    task_type          TEXT NOT NULL,
    queue              TEXT NOT NULL DEFAULT 'default',
    status             TEXT NOT NULL DEFAULT 'pending',
    control_status     TEXT NOT NULL DEFAULT 'active',
    parent_run_id      TEXT,
    rerun_kind         TEXT,
    rerun_reason       TEXT,
    run_concurrency    INTEGER NOT NULL DEFAULT 1,
    total_items        INTEGER NOT NULL DEFAULT 0,
    completed_items    INTEGER NOT NULL DEFAULT 0,
    failed_items       INTEGER NOT NULL DEFAULT 0,
    cancelled_items    INTEGER NOT NULL DEFAULT 0,
    metadata_json      JSONB,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at         TIMESTAMPTZ,
    finished_at        TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobloom_runs_status_created
    ON jobloom_runs (status, created_at DESC);

CREATE TABLE IF NOT EXISTS jobloom_jobs (
    id                 TEXT PRIMARY KEY,
    run_id             TEXT REFERENCES jobloom_runs(id) ON DELETE SET NULL,
    queue              TEXT NOT NULL DEFAULT 'default',
    job_type           TEXT NOT NULL,
    item_key           TEXT,
    dedup_key          TEXT,
    priority           INTEGER NOT NULL DEFAULT 0,
    status             TEXT NOT NULL DEFAULT 'pending',
    payload_json       JSONB NOT NULL DEFAULT '{}'::jsonb,
    result_json        JSONB,
    phase              TEXT,
    attempts           INTEGER NOT NULL DEFAULT 0,
    max_attempts       INTEGER NOT NULL DEFAULT 3,
    fencing_token      BIGINT NOT NULL DEFAULT 0,
    active_attempt_id  TEXT,
    locked_by          TEXT,
    locked_until       TIMESTAMPTZ,
    run_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error_code    TEXT,
    last_error_message TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at         TIMESTAMPTZ,
    finished_at        TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_claim
    ON jobloom_jobs (queue, priority DESC, run_at ASC)
    WHERE status IN ('pending', 'retry_wait');

CREATE UNIQUE INDEX IF NOT EXISTS uq_jobloom_jobs_active_dedup
    ON jobloom_jobs (queue, dedup_key)
    WHERE dedup_key IS NOT NULL AND status IN ('pending', 'retry_wait', 'running');

CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_lease
    ON jobloom_jobs (locked_until)
    WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_run
    ON jobloom_jobs (run_id, status)
    WHERE run_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS jobloom_attempts (
    id                 TEXT PRIMARY KEY,
    job_id             TEXT NOT NULL REFERENCES jobloom_jobs(id) ON DELETE CASCADE,
    attempt_no         INTEGER NOT NULL,
    fencing_token      BIGINT NOT NULL,
    worker_id          TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'running',
    phase              TEXT,
    error_code         TEXT,
    error_message      TEXT,
    result_json        JSONB,
    started_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at        TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_jobloom_attempts_job
    ON jobloom_attempts (job_id, attempt_no DESC);

CREATE TABLE IF NOT EXISTS jobloom_schedules (
    id                   TEXT PRIMARY KEY,
    name                 TEXT NOT NULL,
    description          TEXT,
    cron_expr            TEXT,
    interval_seconds     BIGINT,
    timezone             TEXT NOT NULL DEFAULT 'UTC',
    mode                 TEXT NOT NULL DEFAULT 'cas',
    allow_concurrent     BOOLEAN NOT NULL DEFAULT FALSE,
    enabled              BOOLEAN NOT NULL DEFAULT TRUE,
    paused               BOOLEAN NOT NULL DEFAULT FALSE,
    running_run_id       TEXT,
    next_run_at          TIMESTAMPTZ,
    last_run_at          TIMESTAMPTZ,
    last_status          TEXT,
    last_duration_ms     BIGINT,
    last_summary         TEXT,
    last_error           TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobloom_schedules_due
    ON jobloom_schedules (next_run_at)
    WHERE enabled = TRUE AND paused = FALSE;

CREATE TABLE IF NOT EXISTS jobloom_schedule_runs (
    id                 TEXT PRIMARY KEY,
    schedule_id        TEXT NOT NULL REFERENCES jobloom_schedules(id) ON DELETE CASCADE,
    trigger_source     TEXT NOT NULL,
    instance_id        TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'running',
    summary            TEXT,
    error_message      TEXT,
    started_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at        TIMESTAMPTZ,
    duration_ms        BIGINT
);

CREATE INDEX IF NOT EXISTS idx_jobloom_schedule_runs_sched
    ON jobloom_schedule_runs (schedule_id, started_at DESC);

CREATE TABLE IF NOT EXISTS jobloom_leader_leases (
    lock_name          TEXT PRIMARY KEY,
    holder_id          TEXT NOT NULL,
    generation         BIGINT NOT NULL DEFAULT 1,
    expires_at         TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS jobloom_cache (
    cache_key          TEXT PRIMARY KEY,
    value_json         JSONB NOT NULL,
    expires_at         TIMESTAMPTZ,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobloom_cache_expires
    ON jobloom_cache (expires_at)
    WHERE expires_at IS NOT NULL;
