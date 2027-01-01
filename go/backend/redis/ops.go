package redis

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/dispatchwire"
)

// GetJob looks up an exact ID at its authority. Never report an unavailable
// remote Job as missing merely because there is a local fallback.
func (b *Backend) GetJob(ctx context.Context, id string) (jl.Job, error) {
	if b.ownsLocal(id) {
		return b.local.store.GetJob(ctx, id)
	}
	return one[jl.Job](ctx, b, "get_job", args{"job_id": id})
}

// ListJobs merges the two sorted views during drain and keeps terminal
// local history visible afterwards. Apply the same cursor before both limits.
func (b *Backend) ListJobs(ctx context.Context, filter jl.JobFilter) ([]jl.Job, error) {
	p := args{"queue": filter.Queue, "job_type": filter.JobType, "status": filter.Status, "run_id": filter.RunID}
	var err error
	filter.Page, err = filter.Page.Normalize()
	if err != nil || filter.Status != "" && !filter.Status.Valid() {
		return nil, jl.ErrInvalidArgument
	}
	if err = p.page(filter.Page); err != nil {
		return nil, err
	}
	// Run jobs never originate in local memory.
	if b.local == nil || filter.RunID != "" {
		return many[jl.Job](ctx, b, "list_jobs", p)
	}
	local, err := b.local.store.ListJobs(ctx, filter)
	if err != nil || b.status() == unreachable {
		return local, err
	}
	rows, err := many[jl.Job](ctx, b, "list_jobs", p)
	if err != nil {
		return nil, err
	}
	if len(local) == 0 {
		return rows, nil
	}
	rows = append(rows, local...)
	slices.SortFunc(rows, func(a, b jl.Job) int {
		if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
			return order
		}
		return strings.Compare(b.ID, a.ID)
	})
	return rows[:min(len(rows), filter.Limit)], nil
}

// ListAttempts returns the retained history in reverse chronological order.
func (b *Backend) ListAttempts(ctx context.Context, id string, page jl.Page) ([]jl.Attempt, error) {
	if b.ownsLocal(id) {
		return b.local.store.ListAttempts(ctx, id, page)
	}
	p := args{"job_id": id}
	if err := p.page(page); err != nil {
		return nil, err
	}
	return many[jl.Attempt](ctx, b, "list_attempts", p)
}

// QueueStats includes only locally visible counts when Redis is unavailable.
func (b *Backend) QueueStats(ctx context.Context) ([]jl.QueueStats, error) {
	var remote []jl.QueueStats
	if b.local == nil || b.status() != unreachable {
		if err := b.dispatch(ctx, "queue_stats", args{}, &remote); err != nil {
			return nil, err
		}
	}
	if b.local == nil {
		return remote, nil
	}
	local, err := b.local.store.QueueStats(ctx)
	if err != nil {
		return nil, err
	}
	if len(remote) == 0 {
		return local, nil
	}
	if len(local) == 0 {
		return remote, nil
	}
	byQueue := make(map[string]int, len(remote))
	for i, row := range remote {
		byQueue[row.Queue] = i
	}
	for _, row := range local {
		i, ok := byQueue[row.Queue]
		if !ok {
			remote = append(remote, row)
			continue
		}
		total := &remote[i]
		total.Pending += row.Pending
		total.Running += row.Running
		total.RetryWait += row.RetryWait
		total.Completed += row.Completed
		total.Dead += row.Dead
		total.Cancelled += row.Cancelled
	}
	slices.SortFunc(remote, func(a, b jl.QueueStats) int { return strings.Compare(a.Queue, b.Queue) })
	return remote, nil
}

// GetRun reads a Run with its counters.
func (b *Backend) GetRun(ctx context.Context, id string) (jl.Run, error) {
	return one[jl.Run](ctx, b, "get_run", args{"run_id": id})
}

// ListRuns applies the status filter before the descending cursor.
func (b *Backend) ListRuns(ctx context.Context, filter jl.RunFilter) ([]jl.Run, error) {
	if filter.Status != "" && !filter.Status.Valid() {
		return nil, jl.ErrInvalidArgument
	}
	p := args{"status": filter.Status}
	if err := p.page(filter.Page); err != nil {
		return nil, err
	}
	return many[jl.Run](ctx, b, "list_runs", p)
}

// GetSchedule returns the shared definition, revision and current cursor.
func (b *Backend) GetSchedule(ctx context.Context, id string) (jl.ScheduleState, error) {
	return one[jl.ScheduleState](ctx, b, "get_schedule", args{"schedule_id": id})
}

// ListSchedules reads the shared inventory independently of registered handlers.
func (b *Backend) ListSchedules(ctx context.Context) ([]jl.ScheduleState, error) {
	rows, err := many[jl.ScheduleState](ctx, b, "list_schedules", args{})
	for i := range rows {
		rows[i].Target = nil
	}
	return rows, err
}

// ListScheduleRuns returns active and retained terminal executions for one schedule.
func (b *Backend) ListScheduleRuns(ctx context.Context, id string, page jl.Page) ([]jl.ScheduleRun, error) {
	p := args{"schedule_id": id}
	if err := p.page(page); err != nil {
		return nil, err
	}
	return many[jl.ScheduleRun](ctx, b, "list_schedule_runs", p)
}

// SubmitRun admits all inputs and counters atomically. Do not transparently
// split an oversized batch into multiple visible commits.
func (b *Backend) SubmitRun(ctx context.Context, req jl.SubmitRunRequest) (jl.Run, error) {
	if len(req.Items) > 1024 {
		return jl.Run{}, jl.ErrInvalidArgument
	}
	req, err := req.Normalize()
	if err != nil {
		return jl.Run{}, err
	}
	items := make([]args, len(req.Items))
	for i, item := range req.Items {
		items[i] = args{"item_key": item.ItemKey, "dedup_key": item.DedupKey, "concurrency_key": item.ConcurrencyKey, "priority": item.Priority,
			"payload_json": string(item.Payload), "trace_parent": item.TraceParent, "cache_key": item.CacheKey}
		if b.local != nil && (item.ExecutionTimeout != nil || item.ExpiresAt != nil) {
			return jl.Run{}, jl.ErrInvalidTransition
		}
		items[i].bounds(item.ExecutionTimeout, item.ExpiresAt)
	}
	p := args{
		"id": newID("run"), "task_type": req.TaskType, "queue": req.Queue, "max_attempts": req.MaxAttempts,
		"run_concurrency": req.RunConcurrency, "metadata_json": string(req.Metadata), "items": items,
	}
	if f := req.OnFinish; f != nil {
		if b.local != nil {
			return jl.Run{}, jl.ErrInvalidTransition
		}
		p["on_finish"] = dispatchwire.Encode(f.Target, f.When)
	}
	return one[jl.Run](ctx, b, "submit_run", p)
}

// PauseRun prevents new claims but leaves active leases untouched.
func (b *Backend) PauseRun(ctx context.Context, id string) (jl.Run, error) {
	return one[jl.Run](ctx, b, "pause_run", args{"run_id": id})
}

// ResumeRun makes eligible members claimable again.
func (b *Backend) ResumeRun(ctx context.Context, id string) (jl.Run, error) {
	return one[jl.Run](ctx, b, "resume_run", args{"run_id": id})
}

// CancelRun invalidates every active member without overwriting terminal history.
func (b *Backend) CancelRun(ctx context.Context, id string) (jl.Run, error) {
	return one[jl.Run](ctx, b, "cancel_run", args{"run_id": id})
}

// RerunFailed creates an independent child from dead inputs only.
func (b *Backend) RerunFailed(ctx context.Context, id, reason string) (jl.Run, error) {
	return one[jl.Run](ctx, b, "rerun_failed", args{"id": newID("run"), "source_run_id": id, "reason": reason})
}

// CloneRun copies the original inputs, not their execution leases.
func (b *Backend) CloneRun(ctx context.Context, id, reason string) (jl.Run, error) {
	return one[jl.Run](ctx, b, "clone_run", args{"id": newID("run"), "source_run_id": id, "reason": reason})
}

// CacheGet distinguishes a missing key (nil) from cached JSON null.
func (b *Backend) CacheGet(ctx context.Context, key string) (json.RawMessage, error) {
	var value *string
	if err := b.dispatch(ctx, "cache_get", args{"key": key}, &value); err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	raw := json.RawMessage(*value)
	if !validJSON(raw) {
		return nil, jl.ErrInternal
	}
	return raw, nil
}

// CacheSet stores private JSON under an explicit cache key and optional absolute expiry.
func (b *Backend) CacheSet(ctx context.Context, key string, value json.RawMessage, expiresAt *time.Time) error {
	if !validJSON(value) {
		return jl.ErrInvalidArgument
	}
	p := args{"key": key, "value_json": string(value)}
	if err := p.putTime("expires_at", expiresAt); err != nil {
		return err
	}
	return b.acknowledge(ctx, "cache_set", p)
}
