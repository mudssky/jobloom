-- JobLoom v1, revision 0002 (additive). Render only known identifiers, bind values.
-- Applies on top of revision 0001. Do not edit revision 0001 in place.

ALTER TABLE jobloom_jobs ADD COLUMN IF NOT EXISTS concurrency_key TEXT
    CHECK (concurrency_key IS NULL OR concurrency_key <> '');

CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_conc
    ON jobloom_jobs (concurrency_key)
    WHERE concurrency_key IS NOT NULL AND status = 'running';

CREATE TABLE IF NOT EXISTS jobloom_workers (
    worker_id          TEXT PRIMARY KEY NOT NULL,
    service_name       TEXT NOT NULL DEFAULT 'default',
    queues_json        JSONB NOT NULL DEFAULT '[]'::jsonb,
    job_types_json     JSONB NOT NULL DEFAULT '[]'::jsonb,
    concurrency        INTEGER NOT NULL DEFAULT 1,
    metadata_json      JSONB,
    status             TEXT NOT NULL DEFAULT 'online',
    started_at         TIMESTAMPTZ(3) NOT NULL DEFAULT clock_timestamp(),
    last_heartbeat_at  TIMESTAMPTZ(3) NOT NULL DEFAULT clock_timestamp(),
    expires_at         TIMESTAMPTZ(3) NOT NULL,
    updated_at         TIMESTAMPTZ(3) NOT NULL DEFAULT clock_timestamp(),
    CHECK (worker_id <> '' AND service_name <> ''),
    CHECK (concurrency > 0),
    CHECK (status IN ('online', 'draining', 'offline'))
);

CREATE INDEX IF NOT EXISTS idx_jobloom_workers_exp
    ON jobloom_workers (status, expires_at, worker_id);

CREATE TABLE IF NOT EXISTS jobloom_resource_limits (
    resource_key       TEXT PRIMARY KEY NOT NULL,
    max_concurrency    INTEGER,
    min_interval_ms    BIGINT,
    next_allowed_at    TIMESTAMPTZ(3),
    updated_at         TIMESTAMPTZ(3) NOT NULL DEFAULT clock_timestamp(),
    CHECK (resource_key <> ''),
    CHECK (max_concurrency IS NULL OR max_concurrency > 0),
    CHECK (min_interval_ms IS NULL OR min_interval_ms >= 0),
    CHECK (max_concurrency IS NOT NULL OR min_interval_ms IS NOT NULL)
);
