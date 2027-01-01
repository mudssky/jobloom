-- JobLoom v1, revision 0006. Only Jobs that use steps create rows.
CREATE TABLE IF NOT EXISTS jobloom_job_steps (
    job_id            TEXT NOT NULL REFERENCES jobloom_jobs(id) ON DELETE CASCADE,
    step_key          TEXT COLLATE "C" NOT NULL,
    ordinal           INTEGER NOT NULL,
    label             TEXT,
    result_json       TEXT NOT NULL,
    size_bytes        INTEGER NOT NULL,
    committed_attempt BIGINT NOT NULL,
    committed_at      TIMESTAMPTZ(3) NOT NULL,
    reused_attempt    BIGINT,
    reused_at         TIMESTAMPTZ(3),
    PRIMARY KEY (job_id, step_key),
    UNIQUE (job_id, ordinal),
    CHECK (length(step_key) BETWEEN 4 AND 59 AND ordinal BETWEEN 1 AND 32),
    CHECK (length(label) BETWEEN 1 AND 64 AND label <> step_key),
    CHECK (size_bytes BETWEEN 1 AND 4096 AND size_bytes = octet_length(result_json)),
    CHECK (committed_attempt > 0 AND reused_attempt > committed_attempt),
    CHECK ((reused_attempt IS NULL) = (reused_at IS NULL)),
    CHECK (EXTRACT(EPOCH FROM committed_at) BETWEEN 0 AND 99999999999.999
       AND EXTRACT(EPOCH FROM reused_at) BETWEEN 0 AND 99999999999.999)
);
