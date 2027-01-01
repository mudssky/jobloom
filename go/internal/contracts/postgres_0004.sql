-- JobLoom v1, revision 0004. Apply after 0003 in the migration transaction.
ALTER TABLE jobloom_jobs ADD COLUMN IF NOT EXISTS execution_timeout_ms INTEGER
    CHECK (execution_timeout_ms BETWEEN 1 AND 86400000);
ALTER TABLE jobloom_jobs ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ(3)
    CHECK (EXTRACT(EPOCH FROM expires_at) BETWEEN 0 AND 99999999999.999);
ALTER TABLE jobloom_attempts ADD COLUMN IF NOT EXISTS execution_deadline TIMESTAMPTZ(3)
    CHECK (EXTRACT(EPOCH FROM execution_deadline) BETWEEN 0 AND 99999999999.999
           AND execution_deadline > started_at);
ALTER TABLE jobloom_resource_limits ADD COLUMN IF NOT EXISTS cooldown_until TIMESTAMPTZ(3)
    CHECK (EXTRACT(EPOCH FROM cooldown_until) BETWEEN 0 AND 99999999999.999);

-- An old pacing timestamp without a positive interval is not a cooldown.
UPDATE jobloom_resource_limits SET next_allowed_at = NULL
    WHERE next_allowed_at IS NOT NULL AND (min_interval_ms IS NULL OR min_interval_ms = 0);

CREATE TABLE IF NOT EXISTS jobloom_queue_pauses (
    id                 TEXT COLLATE "C" PRIMARY KEY NOT NULL,
    queue              TEXT COLLATE "C" NOT NULL,
    job_type           TEXT COLLATE "C",
    paused_at          TIMESTAMPTZ(3) NOT NULL,
    CHECK (id <> '' AND queue <> '' AND (job_type IS NULL OR job_type <> '')),
    CHECK (EXTRACT(EPOCH FROM paused_at) BETWEEN 0 AND 99999999999.999)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_jobloom_pause_queue
    ON jobloom_queue_pauses (queue) WHERE job_type IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_jobloom_pause_type
    ON jobloom_queue_pauses (queue, job_type) WHERE job_type IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_jobloom_pauses_recent
    ON jobloom_queue_pauses (paused_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_jobloom_pauses_queue
    ON jobloom_queue_pauses (queue, paused_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_key_claim
    ON jobloom_jobs (queue, concurrency_key COLLATE "C", priority DESC, run_at, id COLLATE "C")
    WHERE status IN ('pending', 'retry_wait');
CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_expiry
    ON jobloom_jobs (expires_at, id COLLATE "C")
    WHERE expires_at IS NOT NULL AND status IN ('pending', 'retry_wait');
CREATE INDEX IF NOT EXISTS idx_jobloom_jobs_dead
    ON jobloom_jobs (finished_at DESC, id COLLATE "C" DESC)
    WHERE status = 'dead' AND run_id IS NULL;
CREATE INDEX IF NOT EXISTS idx_jobloom_workers_offline
    ON jobloom_workers (expires_at, worker_id COLLATE "C");
