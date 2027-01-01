-- JobLoom v1, revision 0005. Apply after 0004 in the ledger transaction.
-- A tombstone keeps its ID, kind, revision and automatic high-water mark.
ALTER TABLE jobloom_schedules ADD COLUMN target_kind TEXT NOT NULL DEFAULT 'callback'
    CHECK (target_kind IN ('callback','enqueue'));
ALTER TABLE jobloom_schedules ADD COLUMN target_json TEXT;
ALTER TABLE jobloom_schedules ADD COLUMN retired_once INTEGER NOT NULL DEFAULT 0 CHECK (retired_once IN (0,1));
ALTER TABLE jobloom_schedules ADD COLUMN last_scheduled_for INTEGER
    CHECK (last_scheduled_for BETWEEN 0 AND 99999999999999);
ALTER TABLE jobloom_schedules ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0
    CHECK (deleted IN (0,1) AND (NOT deleted OR
           (retired_once AND NOT enabled AND next_run_at IS NULL AND running_run_id IS NULL))
           AND ((target_kind='enqueue' AND NOT deleted) = (target_json IS NOT NULL))
           AND (target_kind='callback' OR (NOT allow_concurrent AND running_run_id IS NULL)));

-- Delivery is not execution. Job references outlive independently cleaned Jobs.
ALTER TABLE jobloom_schedule_runs ADD COLUMN schedule_revision INTEGER
    CHECK (schedule_revision BETWEEN 1 AND 2147483647);
ALTER TABLE jobloom_schedule_runs ADD COLUMN delivery_outcome TEXT
    CHECK (delivery_outcome IN ('enqueued','deduplicated'));
ALTER TABLE jobloom_schedule_runs ADD COLUMN job_id TEXT
    CHECK ((job_id IS NULL AND schedule_revision IS NULL AND delivery_outcome IS NULL)
        OR (job_id IS NOT NULL AND job_id <> '' AND schedule_revision IS NOT NULL
            AND delivery_outcome IS NOT NULL AND trigger_source IN ('schedule','manual')
            AND status='completed' AND finished_at IS NOT NULL));

ALTER TABLE jobloom_runs ADD COLUMN on_finish_json TEXT;
ALTER TABLE jobloom_runs ADD COLUMN terminal_generation INTEGER NOT NULL DEFAULT 0
    CHECK (terminal_generation >= 0 AND (terminal_generation = 0 OR on_finish_json IS NOT NULL));

CREATE TABLE IF NOT EXISTS jobloom_run_finishes (
    run_id              TEXT NOT NULL REFERENCES jobloom_runs(id) ON DELETE CASCADE,
    terminal_generation INTEGER NOT NULL,
    status              TEXT NOT NULL,
    total_items         INTEGER NOT NULL,
    completed_items     INTEGER NOT NULL,
    failed_items        INTEGER NOT NULL,
    cancelled_items     INTEGER NOT NULL,
    finished_at         INTEGER NOT NULL,
    job_id              TEXT,
    PRIMARY KEY (run_id, terminal_generation),
    CHECK (terminal_generation > 0 AND (job_id IS NULL OR job_id <> '')),
    CHECK (status IN ('completed','failed','partial_failed','cancelled')),
    CHECK (total_items > 0 AND completed_items >= 0 AND failed_items >= 0 AND cancelled_items >= 0
        AND total_items = completed_items + failed_items + cancelled_items),
    CHECK (finished_at BETWEEN 0 AND 99999999999999)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_jobloom_schedules_seek
    ON jobloom_schedules (next_run_at, id)
    WHERE enabled IS TRUE AND paused IS FALSE AND NOT deleted AND next_run_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_jobloom_deliveries
    ON jobloom_schedule_runs (schedule_id, started_at DESC, id DESC)
    WHERE delivery_outcome IS NOT NULL;
