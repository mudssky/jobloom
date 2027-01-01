package redis

import (
	"context"
	"strconv"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/opswire"
	rdb "github.com/redis/go-redis/v9"
)

var (
	_ jl.GovernanceStore  = (*Backend)(nil)
	_ jl.MaintenanceStore = (*Backend)(nil)
)

// GovernanceEnabled reports whether this handle uses FailClosed. All
// writers in a governed namespace must use it, including other processes.
func (b *Backend) GovernanceEnabled() bool { return b.local == nil }

// PauseQueue prevents new starts on queue.
func (b *Backend) PauseQueue(ctx context.Context, queue string) (jl.QueuePauseState, error) {
	return b.setPause(ctx, queue, "", false, true)
}

// ResumeQueue removes only the queue-wide restriction.
func (b *Backend) ResumeQueue(ctx context.Context, queue string) (jl.QueuePauseState, error) {
	return b.setPause(ctx, queue, "", false, false)
}

// PauseJobType prevents new starts of one type within queue.
func (b *Backend) PauseJobType(ctx context.Context, queue, jobType string) (jl.QueuePauseState, error) {
	return b.setPause(ctx, queue, jobType, true, true)
}

// ResumeJobType removes only this queue-local type pause.
func (b *Backend) ResumeJobType(ctx context.Context, queue, jobType string) (jl.QueuePauseState, error) {
	return b.setPause(ctx, queue, jobType, true, false)
}

func (b *Backend) setPause(ctx context.Context, queue, typ string, typed, paused bool) (jl.QueuePauseState, error) {
	if b.local != nil {
		return jl.QueuePauseState{}, jl.ErrInvalidTransition
	}
	if !opswire.ValidText(queue) || typed && !opswire.ValidText(typ) {
		return jl.QueuePauseState{}, jl.ErrInvalidArgument
	}
	p := args{"queue": queue}
	op := "resume_"
	if paused {
		op = "pause_"
		p["id"] = newID("pause")
	}
	if typed {
		op += "job_type"
		p["job_type"] = typ
	} else {
		op += "queue"
	}
	var reply struct {
		Queue  string `json:"queue"`
		Type   string `json:"job_type"`
		Paused *bool  `json:"paused"`
	}
	if err := b.dispatch(ctx, op, p, &reply); err != nil {
		return jl.QueuePauseState{}, err
	}
	if reply.Queue != queue || reply.Type != typ || reply.Paused == nil || *reply.Paused != paused {
		return jl.QueuePauseState{}, jl.ErrOutcomeUnknown
	}
	return jl.QueuePauseState{Queue: queue, JobType: typ, Paused: paused}, nil
}

// ListQueuePauses reads active pause rows from the authority's time index.
func (b *Backend) ListQueuePauses(ctx context.Context, f jl.QueuePauseFilter) ([]jl.QueuePause, error) {
	if b.local != nil {
		return nil, jl.ErrInvalidTransition
	}
	f, err := f.Normalize()
	if err != nil {
		return nil, err
	}
	p := args{}
	if f.Queue != "" {
		p["queue"] = f.Queue
	}
	if err = p.page(f.Page); err != nil {
		return nil, err
	}
	return many[jl.QueuePause](ctx, b, "list_queue_pauses", p)
}

// CooldownResource issues a single authority-timed extension; lost replies
// are never replayed against either Redis or the local delegate.
func (b *Backend) CooldownResource(ctx context.Context, key string, delay time.Duration) (time.Time, error) {
	if b.local != nil {
		return time.Time{}, jl.ErrInvalidTransition
	}
	if !jl.ValidResourceKey(key) || !jl.ValidGovernanceDelay(delay) {
		return time.Time{}, jl.ErrInvalidArgument
	}
	var until stamp
	if err := b.dispatch(ctx, "cooldown_resource", args{"resource_key": key, "delay_ms": delay.Milliseconds()}, &until); err != nil {
		return time.Time{}, err
	}
	return until.Time, nil
}

// GetJobByDedupKey returns only the authoritative active binding, or nil.
func (b *Backend) GetJobByDedupKey(ctx context.Context, queue, key string) (*jl.Job, error) {
	if b.local != nil {
		return nil, jl.ErrInvalidTransition
	}
	if !opswire.ValidText(queue) || !opswire.ValidText(key) {
		return nil, jl.ErrInvalidArgument
	}
	var out *row[jl.Job]
	if err := b.dispatch(ctx, "get_job_by_dedup_key", args{"queue": queue, "dedup_key": key}, &out); err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	return &out.value, nil
}

// CancelByDedupKey atomically checks the binding, ID and decimal token in Lua.
func (b *Backend) CancelByDedupKey(ctx context.Context, queue, key, id string, token int64) (jl.Job, error) {
	if b.local != nil {
		return jl.Job{}, jl.ErrInvalidTransition
	}
	if !opswire.ValidText(queue) || !opswire.ValidText(key) || !opswire.ValidID(id) || token < 0 {
		return jl.Job{}, jl.ErrInvalidArgument
	}
	return one[jl.Job](ctx, b, "cancel_by_dedup_key", args{"queue": queue, "dedup_key": key, "expected_job_id": id, "expected_fencing_token": strconv.FormatInt(token, 10)})
}

// PreviewDeadJobs uses the filtered, standalone-only finished-time index.
func (b *Backend) PreviewDeadJobs(ctx context.Context, f jl.DeadJobFilter) ([]jl.DeadJob, error) {
	if b.local != nil {
		return nil, jl.ErrInvalidTransition
	}
	f, err := f.Normalize()
	if err != nil {
		return nil, err
	}
	p := args{}
	for k, v := range map[string]string{"queue": f.Queue, "job_type": f.JobType, "error_code": f.ErrorCode} {
		if v != "" {
			p[k] = v
		}
	}
	if err = p.page(f.Page); err != nil {
		return nil, err
	}
	if err = p.putTime("finished_from", f.FinishedFrom); err != nil {
		return nil, err
	}
	if err = p.putTime("finished_before", f.FinishedBefore); err != nil {
		return nil, err
	}
	return many[jl.DeadJob](ctx, b, "preview_dead_jobs", p)
}

// ReplayDeadJobs performs one guarded Lua operation per reviewed target.
func (b *Backend) ReplayDeadJobs(ctx context.Context, req jl.ReplayRequest) ([]jl.ReplayResult, error) {
	if b.readOnly {
		return nil, jl.ErrForbidden
	}
	if b.local != nil {
		return nil, jl.ErrInvalidTransition
	}
	return req.Apply(ctx, func(ctx context.Context, t jl.ReplayTarget) error {
		job, err := one[jl.Job](ctx, b, "retry_dead_job", args{"job_id": t.ID, "expected_fencing_token": strconv.FormatInt(t.FencingToken, 10)})
		if err == nil && (job.ID != t.ID || job.Status != jl.JobStatusPending || job.FencingToken != t.FencingToken) {
			return jl.ErrOutcomeUnknown
		}
		return err
	})
}

// ExpireJobs settles one bounded page of waiting Jobs across all queues.
func (b *Backend) ExpireJobs(ctx context.Context, limit int) (int, error) {
	if b.local != nil {
		return 0, jl.ErrInvalidTransition
	}
	limit, err := jl.NormalizeExpiryLimit(limit)
	if err != nil {
		return 0, err
	}
	var expired *int
	if err = b.dispatch(ctx, "expire_jobs", args{"limit": limit}, &expired); err != nil {
		return 0, err
	}
	if expired == nil || *expired < 0 || *expired > limit {
		return 0, jl.ErrOutcomeUnknown
	}
	return *expired, nil
}

// UpgradeProgress is the confirmed result of one offline 0001 -> 0002 -> 0003 -> 0004 page.
type UpgradeProgress struct {
	Version   string
	Done      bool
	Inspected int
}

// UpgradeStorage advances exactly one bounded migration page without
// opening a consumer or probing a fallback. Fence all writers externally
// and take a backup before the first call. Continue only on a confirmed
// response until Done. Reconcile unknown outcomes before resuming.
func UpgradeStorage(ctx context.Context, cfg Config, limit int) (UpgradeProgress, error) {
	var zero UpgradeProgress
	if cfg.ReadOnly {
		return zero, jl.ErrForbidden
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "jobloom"
	}
	limit, err := jl.NormalizeExpiryLimit(limit)
	if err != nil || !validPrefix.MatchString(cfg.KeyPrefix) || cfg.Fallback != "" && cfg.Fallback != jl.FallbackFailClosed {
		return zero, jl.ErrInvalidArgument
	}
	opts, err := clientOptions(cfg.URL)
	if err != nil {
		return zero, err
	}
	b := Backend{client: rdb.NewClient(opts), prefix: cfg.KeyPrefix, state: online}
	defer b.client.Close()
	var reply struct {
		Version   string `json:"version"`
		Done      *bool  `json:"done"`
		Inspected *int   `json:"inspected"`
	}
	err = b.dispatch(ctx, "upgrade_storage", args{"from_version": "0001", "to_version": "0004", "limit": limit}, &reply)
	if err != nil {
		return zero, err
	}
	if reply.Done == nil || reply.Inspected == nil || *reply.Inspected < 0 || *reply.Inspected > limit ||
		*reply.Done && reply.Version != "0004" || !*reply.Done && reply.Version != "0001" && reply.Version != "0002" && reply.Version != "0003" {
		return zero, jl.ErrOutcomeUnknown
	}
	return UpgradeProgress{Version: reply.Version, Done: *reply.Done, Inspected: *reply.Inspected}, nil
}
