-- JobLoom v1, revision 0001. Render only known identifiers, bind values.
-- SQLite: UTC Unix milliseconds. Per connection: foreign_keys=ON,
-- busy_timeout=5000. Managed files use WAL. See ../README.md for busy handling.

CREATE TABLE IF NOT EXISTS jobloom_schema_migrations (
    version            TEXT PRIMARY KEY NOT NULL,
    checksum           TEXT NOT NULL,
    applied_at         INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS jobloom_runs (
    id                 TEXT PRIMARY KEY NOT NULL,
    task_type          TEXT NOT NULL,
    queue              TEXT NOT NULL DEFAULT 'default',
    status             TEXT NOT NULL DEFAULT 'pending',       -- pending|running|completed|failed|partial_failed|cancelled
    control_status     TEXT NOT NULL DEFAULT 'active',        -- active|paused|cancelled
    parent_run_id      TEXT,
    rerun_kind         TEXT,                                  -- null|failed|clone
    rerun_reason       TEXT,
    run_concurrency    INTEGER NOT NULL DEFAULT 1,
    running_items      INTEGER NOT NULL DEFAULT 0,
    total_items        INTEGER NOT NULL DEFAULT 0,
    completed_items    INTEGER NOT NULL DEFAULT 0,
    failed_items       INTEGER NOT NULL DEFAULT 0,
    cancelled_items    INTEGER NOT NULL DEFAULT 0,
    metadata_json      TEXT,
    created_at         INTEGER NOT NULL,
    started_at         INTEGER,
    finished_at        INTEGER,
    updated_at         INTEGER NOT NULL,
    CHECK (status IN ('pending','running','completed','failed','partial_failed','cancelled')),
    CHECK (control_status IN ('active','paused','cancelled')),
    CHECK (run_concurrency > 0 AND running_items BETWEEN 0 AND run_concurrency),
    CHECK (total_items >= 0 AND completed_items >= 0 AND failed_items >= 0 AND cancelled_items >= 0),
    CHECK (running_items + completed_items + failed_items + cancelled_items <= total_items)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_jobloom_runs_status_created
    ON jobloom_runs (status, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_jobloom_runs_recent
    ON jobloom_runs (created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS jobloom_jobs (
    id                 TEXT PRIMARY KEY NOT NULL,
    run_id             TEXT REFERENCES jobloom_runs(id) ON DELETE RESTRICT,
    queue              TEXT NOT NULL DEFAULT 'default',
    job_type           TEXT NOT NULL,
    item_key           TEXT,
    dedup_key          TEXT CHECK (dedup_key IS NULL OR dedup_key <> ''),
    submission_id      TEXT CHECK (submission_id IS NULL OR submission_id <> ''),
    cache_key          TEXT,
    trace_parent       TEXT,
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
    locked_until       INTEGER,
    run_at             INTEGER NOT NULL,
    last_error_code    TEXT,
    last_error_message TEXT,
    created_at         INTEGER NOT NULL,
    started_at         INTEGER,
    finished_at        INTEGER,
    updated_at         INTEGER NOT NULL,
    CHECK (queue <> '' AND job_type <> ''),
    CHECK (priority BETWEEN -2147483648 AND 2147483647),
    CHECK (status IN ('pending','running','retry_wait','completed','dead','cancelled')),
    CHECK (attempts >= 0 AND max_attempts > 0 AND attempts <= max_attempts AND fencing_token >= 0),
    CHECK ((status = 'running' AND active_attempt_id IS NOT NULL AND locked_by IS NOT NULL AND locked_until IS NOT NULL)
        OR (status <> 'running' AND active_attempt_id IS NULL AND locked_by IS NULL AND locked_until IS NULL))
) STRICT;

-- Claim hot-path index: highest priority first, earliest run_at first
CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_claim
    ON jobloom_jobs (queue, priority DESC, run_at ASC, id ASC)
    WHERE status IN ('pending', 'retry_wait');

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

CREATE UNIQUE INDEX IF NOT EXISTS uq_jobloom_jobs_receipt
    ON jobloom_jobs (queue, submission_id) WHERE submission_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_recent
    ON jobloom_jobs (created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_finished
    ON jobloom_jobs (finished_at, id)
    WHERE status IN ('completed', 'dead', 'cancelled');

CREATE TABLE IF NOT EXISTS jobloom_attempts (
    id                 TEXT PRIMARY KEY NOT NULL,
    job_id             TEXT NOT NULL REFERENCES jobloom_jobs(id) ON DELETE CASCADE,
    attempt_no         INTEGER NOT NULL,
    fencing_token      INTEGER NOT NULL,
    worker_id          TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'running',       -- running|completed|retry|failed|lost
    phase              TEXT,
    error_code         TEXT,
    error_message      TEXT,
    result_json        TEXT,
    started_at         INTEGER NOT NULL,
    finished_at        INTEGER,
    CHECK (attempt_no > 0 AND fencing_token > 0),
    CHECK (status IN ('running','completed','retry','failed','lost'))
) STRICT;

CREATE UNIQUE INDEX IF NOT EXISTS uq_jobloom_attempts_job
    ON jobloom_attempts (job_id, attempt_no DESC);

CREATE UNIQUE INDEX IF NOT EXISTS uq_jobloom_attempts_token
    ON jobloom_attempts (job_id, fencing_token);

CREATE TABLE IF NOT EXISTS jobloom_schedules (
    id                   TEXT PRIMARY KEY NOT NULL,
    name                 TEXT NOT NULL,
    description          TEXT,
    cron_expr            TEXT,                                -- mutually exclusive with interval_seconds
    interval_seconds     INTEGER,
    timezone             TEXT NOT NULL DEFAULT 'UTC',
    mode                 TEXT NOT NULL DEFAULT 'cas',         -- cas|leader
    allow_concurrent     INTEGER NOT NULL DEFAULT 0,
    enabled              INTEGER NOT NULL DEFAULT 1,
    paused               INTEGER NOT NULL DEFAULT 0,
    revision             INTEGER NOT NULL DEFAULT 1,
    running_run_id       TEXT,
    next_run_at          INTEGER,
    last_run_at          INTEGER,
    last_status          TEXT,                                -- completed|failed|skipped
    last_duration_ms     INTEGER,
    last_summary         TEXT,
    last_error           TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    updated_at           INTEGER NOT NULL,
    CHECK (mode IN ('cas','leader') AND revision > 0),
    CHECK ((cron_expr IS NOT NULL AND cron_expr <> '' AND interval_seconds IS NULL)
        OR (cron_expr IS NULL AND interval_seconds IS NOT NULL AND interval_seconds > 0)),
    CHECK (enabled IN (0,1) AND paused IN (0,1) AND allow_concurrent IN (0,1))
) STRICT;

CREATE INDEX IF NOT EXISTS idx_jobloom_schedules_due
    ON jobloom_schedules (enabled, paused, next_run_at);

CREATE TABLE IF NOT EXISTS jobloom_schedule_runs (
    id                 TEXT PRIMARY KEY NOT NULL,
    schedule_id        TEXT NOT NULL REFERENCES jobloom_schedules(id) ON DELETE CASCADE,
    scheduled_for      INTEGER,
    locked_until       INTEGER,
    trigger_source     TEXT NOT NULL,                         -- schedule|manual|event
    instance_id        TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'running',       -- running|completed|failed|skipped
    summary            TEXT,
    error_message      TEXT,
    started_at         INTEGER NOT NULL,
    finished_at        INTEGER,
    duration_ms        INTEGER,
    CHECK (trigger_source IN ('schedule','manual','event')),
    CHECK ((trigger_source = 'schedule') = (scheduled_for IS NOT NULL)),
    CHECK (status IN ('running','completed','failed','skipped')),
    CHECK ((status = 'running') = (locked_until IS NOT NULL))
) STRICT;

CREATE INDEX IF NOT EXISTS idx_jobloom_schedule_runs_sched
    ON jobloom_schedule_runs (schedule_id, started_at DESC, id DESC);

CREATE UNIQUE INDEX IF NOT EXISTS uq_jobloom_schedule_tick
    ON jobloom_schedule_runs (schedule_id, scheduled_for)
    WHERE trigger_source = 'schedule';

CREATE INDEX IF NOT EXISTS idx_jobloom_schedule_live
    ON jobloom_schedule_runs (locked_until) WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_jobloom_schedule_gc
    ON jobloom_schedule_runs (finished_at, id) WHERE status <> 'running';

CREATE TABLE IF NOT EXISTS jobloom_leader_leases (
    lock_name          TEXT PRIMARY KEY NOT NULL,
    holder_id          TEXT NOT NULL,
    generation         INTEGER NOT NULL DEFAULT 1,
    expires_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    CHECK (generation > 0)
) STRICT;

CREATE TABLE IF NOT EXISTS jobloom_cache (
    cache_key          TEXT PRIMARY KEY NOT NULL,
    value_json         TEXT NOT NULL,
    expires_at         INTEGER,
    created_at         INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_jobloom_cache_expires
    ON jobloom_cache (expires_at)
    WHERE expires_at IS NOT NULL;
