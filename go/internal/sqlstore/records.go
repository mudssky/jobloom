package sqlstore

import (
	"bytes"
	"encoding/json"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/dispatchwire"
	"github.com/mudssky/jobloom/go/internal/timezone"
)

// Keep explicit projection lists next to the scan destinations: an additive
// migration must not reorder columns in a previously released reader.
const jobFields = `id,coalesce(run_id,''),queue,job_type,coalesce(item_key,''),coalesce(dedup_key,''),
    coalesce(concurrency_key,''),coalesce(submission_id,''),coalesce(cache_key,''),coalesce(trace_parent,''),priority,status,payload_json,
    result_json,coalesce(phase,''),attempts,max_attempts,fencing_token,coalesce(active_attempt_id,''),
    coalesce(locked_by,''),locked_until,run_at,coalesce(last_error_code,''),coalesce(last_error_message,''),
    created_at,started_at,finished_at,updated_at,execution_timeout_ms,expires_at`
const runFields = `id,task_type,queue,status,control_status,coalesce(parent_run_id,''),coalesce(rerun_kind,''),
    coalesce(rerun_reason,''),run_concurrency,running_items,total_items,completed_items,failed_items,
    cancelled_items,metadata_json,created_at,started_at,finished_at,updated_at,terminal_generation`
const attemptFields = `id,job_id,attempt_no,fencing_token,worker_id,status,coalesce(phase,''),
    coalesce(error_code,''),coalesce(error_message,''),result_json,started_at,finished_at,execution_deadline`
const scheduleFields = `id,name,coalesce(description,''),coalesce(cron_expr,''),coalesce(interval_seconds,0),
    timezone,mode,allow_concurrent,enabled,paused,revision,coalesce(running_run_id,''),next_run_at,last_run_at,
    coalesce(last_status,''),last_duration_ms,coalesce(last_summary,''),coalesce(last_error,''),consecutive_failures,updated_at,
    target_kind,coalesce(target_json,''),retired_once,last_scheduled_for,deleted`
const executionFields = `id,schedule_id,scheduled_for,locked_until,trigger_source,instance_id,status,coalesce(summary,''),
    coalesce(error_message,''),started_at,finished_at,duration_ms,
    coalesce(schedule_revision,0),coalesce(delivery_outcome,''),coalesce(job_id,'')`
const workerFields = `worker_id,service_name,queues_json,job_types_json,concurrency,metadata_json,
    status,started_at,last_heartbeat_at,expires_at,updated_at`
const resourceLimitFields = `resource_key,max_concurrency,min_interval_ms,next_allowed_at,updated_at,cooldown_until`

// The SQLite driver returns int64 UTC milliseconds, pgx returns time.Time.
// A null timestamp and the Unix epoch are different domain values.
type timestamp struct {
	required *time.Time
	nullable **time.Time
}

func required(t *time.Time) timestamp  { return timestamp{required: t} }
func nullable(t **time.Time) timestamp { return timestamp{nullable: t} }

func (dst timestamp) Scan(v any) error {
	var t time.Time
	switch value := v.(type) {
	case nil:
		if dst.nullable == nil {
			return jl.ErrInvalidTransition
		}
		*dst.nullable = nil
		return nil
	case time.Time:
		t = instant(value)
	case int64:
		t = time.UnixMilli(value).UTC()
	default:
		return jl.ErrInvalidTransition
	}
	if !jl.ValidInstant(t) {
		return jl.ErrInvalidTransition
	}
	if dst.required != nil {
		*dst.required = t
	} else {
		*dst.nullable = &t
	}
	return nil
}

func scanJob(row Row) (jl.Job, error) {
	var j jl.Job
	var timeout *int64
	err := row.Scan(&j.ID, &j.RunID, &j.Queue, &j.JobType, &j.ItemKey, &j.DedupKey, &j.ConcurrencyKey, &j.SubmissionID, &j.CacheKey, &j.TraceParent,
		&j.Priority, &j.Status, (*[]byte)(&j.Payload), (*[]byte)(&j.Result), &j.Phase, &j.Attempts, &j.MaxAttempts,
		&j.FencingToken, &j.ActiveAttemptID, &j.LockedBy, nullable(&j.LockedUntil), required(&j.RunAt), &j.LastErrorCode,
		&j.LastErrorMessage, required(&j.CreatedAt), nullable(&j.StartedAt), nullable(&j.FinishedAt), required(&j.UpdatedAt), &timeout, nullable(&j.ExpiresAt))
	if timeout != nil {
		d := time.Duration(*timeout) * time.Millisecond
		j.ExecutionTimeout = &d
	}
	return j, dbError(err)
}
func scanRun(row Row) (jl.Run, error) {
	var r jl.Run
	err := row.Scan(&r.ID, &r.TaskType, &r.Queue, &r.Status, &r.ControlStatus, &r.ParentRunID, &r.RerunKind, &r.RerunReason,
		&r.RunConcurrency, &r.RunningItems, &r.TotalItems, &r.CompletedItems, &r.FailedItems, &r.CancelledItems,
		(*[]byte)(&r.Metadata), required(&r.CreatedAt), nullable(&r.StartedAt), nullable(&r.FinishedAt), required(&r.UpdatedAt), &r.TerminalGeneration)
	return r, dbError(err)
}
func scanAttempt(row Row) (jl.Attempt, error) {
	var a jl.Attempt
	err := row.Scan(&a.ID, &a.JobID, &a.AttemptNo, &a.FencingToken, &a.WorkerID, &a.Status, &a.Phase, &a.ErrorCode,
		&a.ErrorMessage, (*[]byte)(&a.Result), required(&a.StartedAt), nullable(&a.FinishedAt), nullable(&a.ExecutionDeadline))
	return a, dbError(err)
}
func scanSchedule(row Row) (jl.ScheduleState, error) {
	var s jl.ScheduleState
	var target string
	err := row.Scan(&s.ID, &s.Name, &s.Description, &s.CronExpr, &s.IntervalSeconds, &s.Timezone, &s.Mode, &s.AllowConcurrent,
		&s.Enabled, &s.Paused, &s.Revision, &s.RunningRunID, nullable(&s.NextRunAt), nullable(&s.LastRunAt),
		&s.LastStatus, &s.LastDurationMs, &s.LastSummary, &s.LastError, &s.ConsecutiveFailures, required(&s.UpdatedAt), &s.Kind, &target, &s.RetiredOnce, nullable(&s.LastScheduledFor), &s.Deleted)
	s.Timezone, _ = timezone.Lookup(s.Timezone)
	if err == nil && target != "" {
		p, e := dispatchwire.Decode([]byte(target), false)
		if e != nil {
			return jl.ScheduleState{}, e
		}
		s.Target = &p.Target
	}
	return s, dbError(err)
}
func scanExecution(row Row) (jl.ScheduleRun, error) {
	var r jl.ScheduleRun
	err := row.Scan(&r.ID, &r.ScheduleID, nullable(&r.ScheduledFor), nullable(&r.LockedUntil), &r.TriggerSource,
		&r.InstanceID, &r.Status, &r.Summary, &r.ErrorMessage, required(&r.StartedAt), nullable(&r.FinishedAt), &r.DurationMs, &r.ScheduleRevision, &r.DeliveryOutcome, &r.JobID)
	return r, dbError(err)
}
func scanWorker(row Row) (jl.Worker, error) {
	var w jl.Worker
	var queuesRaw, typesRaw, metaRaw []byte
	err := row.Scan(&w.WorkerID, &w.ServiceName, &queuesRaw, &typesRaw, &w.Concurrency, &metaRaw,
		&w.Status, required(&w.StartedAt), required(&w.LastHeartbeatAt), required(&w.ExpiresAt), required(&w.UpdatedAt))
	if err != nil {
		return jl.Worker{}, dbError(err)
	}
	if err := json.Unmarshal(queuesRaw, &w.Queues); err != nil {
		return jl.Worker{}, jl.ErrInvalidTransition
	}
	if err := json.Unmarshal(typesRaw, &w.JobTypes); err != nil {
		return jl.Worker{}, jl.ErrInvalidTransition
	}
	w.Queues = jl.CloneStrings(w.Queues)
	w.JobTypes = jl.CloneStrings(w.JobTypes)
	if len(metaRaw) > 0 && string(metaRaw) != "null" {
		w.Metadata = bytes.Clone(metaRaw)
	}
	return w, nil
}
func scanResourceLimit(row Row) (jl.ResourceLimit, error) {
	var rl jl.ResourceLimit
	var minIntervalMs *int64
	err := row.Scan(&rl.ResourceKey, &rl.MaxConcurrency, &minIntervalMs, nullable(&rl.NextAllowedAt), required(&rl.UpdatedAt), nullable(&rl.CooldownUntil))
	if err != nil {
		return jl.ResourceLimit{}, dbError(err)
	}
	if minIntervalMs != nil {
		d := time.Duration(*minIntervalMs) * time.Millisecond
		rl.MinInterval = &d
	}
	return rl, nil
}

func query[T any](q session, scan func(Row) (T, error), stmt string, args ...any) ([]T, error) {
	rows, err := q.conn.Query(q.ctx, stmt, args...)
	if err != nil {
		return nil, dbError(err)
	}
	defer rows.Close()
	items := []T{}
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, dbError(err)
		}
		items = append(items, v)
	}
	if err = rows.Err(); err != nil {
		return nil, dbError(err)
	}
	return items, nil
}
