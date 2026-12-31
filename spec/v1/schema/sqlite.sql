-- JobLoom Spec v1 — SQLite Schema (Default table prefix: jobloom_)
-- Implementations MUST support replacing `jobloom_` with DatabaseNamingConfig.table_prefix.
-- Recommended PRAGMAs on connection open:
--   PRAGMA journal_mode = WAL;
--   PRAGMA busy_timeout = 5000;
--   PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS jobloom_runs (
    id                 TEXT PRIMARY KEY,
    task_type          TEXT NOT NULL,
    queue              TEXT NOT NULL DEFAULT 'default',
    status             TEXT NOT NULL DEFAULT 'pending',       -- pending|running|completed|failed|partial_failed|cancelled
    control_status     TEXT NOT NULL DEFAULT 'active',        -- active|paused|cancelled
    parent_run_id      TEXT,
    rerun_kind         TEXT,                                  -- null|failed|clone
    rerun_reason       TEXT,
    run_concurrency    INTEGER NOT NULL DEFAULT 1,
    total_items        INTEGER NOT NULL DEFAULT 0,
    completed_items    INTEGER NOT NULL DEFAULT 0,
    failed_items       INTEGER NOT NULL DEFAULT 0,
    cancelled_items    INTEGER NOT NULL DEFAULT 0,
    metadata_json      TEXT,
    created_at         TEXT NOT NULL,
    started_at         TEXT,
    finished_at        TEXT,
    updated_at         TEXT NOT NULL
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
    priority           INTEGER NOT NULL DEFAULT 0,            -- higher value = higher priority
    status             TEXT NOT NULL DEFAULT 'pending',       -- pending|running|retry_wait|completed|dead|cancelled
    payload_json       TEXT NOT NULL DEFAULT '{}',
    result_json        TEXT,
    phase              TEXT,
    attempts           INTEGER NOT NULL DEFAULT 0,
    max_attempts       INTEGER NOT NULL DEFAULT 3,
    fencing_token      INTEGER NOT NULL DEFAULT 0,
    active_attempt_id  TEXT,
    locked_by          TEXT,
    locked_until       TEXT,
    run_at             TEXT NOT NULL,
    last_error_code    TEXT,
    last_error_message TEXT,
    created_at         TEXT NOT NULL,
    started_at         TEXT,
    finished_at        TEXT,
    updated_at         TEXT NOT NULL
);

-- Claim hot-path index: highest priority first, earliest run_at first
CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_claim
    ON jobloom_jobs (queue, status, priority DESC, run_at ASC);

-- Active dedup index (pending / retry_wait / running)
CREATE UNIQUE INDEX IF NOT EXISTS uq_jobloom_jobs_active_dedup
    ON jobloom_jobs (queue, dedup_key)
    WHERE dedup_key IS NOT NULL AND status IN ('pending', 'retry_wait', 'running');

-- Lease rescue index
CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_lease
    ON jobloom_jobs (status, locked_until)
    WHERE status = 'running';

-- Run membership lookup
CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_run
    ON jobloom_jobs (run_id, status)
    WHERE run_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS jobloom_attempts (
    id                 TEXT PRIMARY KEY,
    job_id             TEXT NOT NULL REFERENCES jobloom_jobs(id) ON DELETE CASCADE,
    attempt_no         INTEGER NOT NULL,
    fencing_token      INTEGER NOT NULL,
    worker_id          TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'running',       -- running|completed|retry|failed|lost
    phase              TEXT,
    error_code         TEXT,
    error_message      TEXT,
    result_json        TEXT,
    started_at         TEXT NOT NULL,
    finished_at        TEXT
);

CREATE INDEX IF NOT EXISTS idx_jobloom_attempts_job
    ON jobloom_attempts (job_id, attempt_no DESC);

CREATE TABLE IF NOT EXISTS jobloom_schedules (
    id                   TEXT PRIMARY KEY,
    name                 TEXT NOT NULL,
    description          TEXT,
    cron_expr            TEXT,                                -- mutually exclusive with interval_seconds
    interval_seconds     INTEGER,
    timezone             TEXT NOT NULL DEFAULT 'UTC',
    mode                 TEXT NOT NULL DEFAULT 'cas',         -- cas|leader
    allow_concurrent     INTEGER NOT NULL DEFAULT 0,
    enabled              INTEGER NOT NULL DEFAULT 1,
    paused               INTEGER NOT NULL DEFAULT 0,
    running_run_id       TEXT,
    next_run_at          TEXT,
    last_run_at          TEXT,
    last_status          TEXT,                                -- completed|failed|skipped
    last_duration_ms     INTEGER,
    last_summary         TEXT,
    last_error           TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    updated_at           TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobloom_schedules_due
    ON jobloom_schedules (enabled, paused, next_run_at);

CREATE TABLE IF NOT EXISTS jobloom_schedule_runs (
    id                 TEXT PRIMARY KEY,
    schedule_id        TEXT NOT NULL REFERENCES jobloom_schedules(id) ON DELETE CASCADE,
    trigger_source     TEXT NOT NULL,                         -- schedule|manual|event
    instance_id        TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'running',       -- running|completed|failed|skipped
    summary            TEXT,
    error_message      TEXT,
    started_at         TEXT NOT NULL,
    finished_at        TEXT,
    duration_ms        INTEGER
);

CREATE INDEX IF NOT EXISTS idx_jobloom_schedule_runs_sched
    ON jobloom_schedule_runs (schedule_id, started_at DESC);

CREATE TABLE IF NOT EXISTS jobloom_leader_leases (
    lock_name          TEXT PRIMARY KEY,
    holder_id          TEXT NOT NULL,
    generation         INTEGER NOT NULL DEFAULT 1,
    expires_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobloom_cache (
    cache_key          TEXT PRIMARY KEY,
    value_json         TEXT NOT NULL,
    expires_at         TEXT,
    created_at         TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobloom_cache_expires
    ON jobloom_cache (expires_at)
    WHERE expires_at IS NOT NULL;
