package redis

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// One local generation for the lifetime of this backend. Jobs remain indexed
// even when terminal, so a subsequent DLQ replay or late ACK cannot be sent
// to Redis just because a connectivity probe succeeded.
type fallback struct {
	mu     sync.Mutex
	store  *jl.MemoryBackend
	jobs   map[string]bool
	active int
}

func newFallback() *fallback {
	return &fallback{store: jl.NewRedisMemoryFallback("Redis unavailable"), jobs: make(map[string]bool)}
}

func (f *fallback) record(job jl.Job) {
	wasActive := f.jobs[job.ID]
	active := job.Status == jl.JobStatusPending || job.Status == jl.JobStatusRunning || job.Status == jl.JobStatusRetryWait
	f.jobs[job.ID] = active
	if active && !wasActive {
		f.active++
	}
	if !active && wasActive {
		f.active--
	}
}

func (b *Backend) ownsLocal(id string) bool {
	if b.local == nil || b.status() == closed {
		return false
	}
	b.local.mu.Lock()
	defer b.local.mu.Unlock()
	_, ok := b.local.jobs[id]
	return ok
}

// LocalBacklog counts pending, delayed, retrying and running disposable work.
func (b *Backend) LocalBacklog() int {
	if b.local == nil {
		return 0
	}
	b.local.mu.Lock()
	defer b.local.mu.Unlock()
	return b.local.active
}

func (f *fallback) mutate(apply func(*jl.MemoryBackend) (jl.Job, error)) (jl.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	job, err := apply(f.store)
	if err == nil {
		f.record(job)
	}
	return job, err
}

func input(r jl.EnqueueRequest) args {
	values := args{
		"id": newID("job"), "job_type": r.JobType, "queue": r.Queue, "payload_json": string(r.Payload),
		"item_key": r.ItemKey, "dedup_key": r.DedupKey, "concurrency_key": r.ConcurrencyKey, "submission_id": r.SubmissionID,
		"trace_parent": r.TraceParent, "cache_key": r.CacheKey, "max_attempts": r.MaxAttempts, "priority": r.Priority,
	}
	if !r.RunAt.IsZero() {
		values["run_at"] = r.RunAt.UnixMilli()
	}
	values.bounds(r.ExecutionTimeout, r.ExpiresAt)
	return values
}

func (a args) bounds(timeout *time.Duration, expiry *time.Time) {
	if timeout != nil {
		a["execution_timeout_ms"] = timeout.Milliseconds()
	}
	if expiry != nil {
		a["expires_at"] = expiry.UnixMilli()
	}
}

// Enqueue is the only admission decision that may choose Memory. Even a
// disposable receipt must be checked on its original authority. A failed
// network submission never returns to this branch.
func (b *Backend) Enqueue(ctx context.Context, req jl.EnqueueRequest) (jl.EnqueueOutcome, error) {
	req, err := req.Normalize()
	if err != nil {
		return jl.EnqueueOutcome{}, err
	}
	if b.local != nil && (req.ExecutionTimeout != nil || req.ExpiresAt != nil) {
		return jl.EnqueueOutcome{}, jl.ErrInvalidTransition
	}
	if f := b.local; f != nil && req.Disposable && req.SubmissionID == "" && b.status() == unreachable {
		f.mu.Lock()
		if b.status() == unreachable {
			out, err := f.store.Enqueue(ctx, req)
			if err == nil {
				f.record(out.Job)
			}
			f.mu.Unlock()
			return out, err
		}
		f.mu.Unlock()
	}
	return one[jl.EnqueueOutcome](ctx, b, "enqueue", input(req))
}

// EnqueueBatch submits a strict, all-or-nothing Redis batch.
func (b *Backend) EnqueueBatch(ctx context.Context, items []jl.EnqueueRequest) ([]jl.Job, error) {
	if len(items) == 0 || len(items) > 1024 {
		return nil, jl.ErrInvalidArgument
	}
	rows := make([]args, len(items))
	for i, item := range items {
		normalized, err := item.Normalize()
		if err != nil {
			return nil, err
		}
		if b.local != nil && (item.ExecutionTimeout != nil || item.ExpiresAt != nil) {
			return nil, jl.ErrInvalidTransition
		}
		rows[i] = input(normalized)
	}
	return many[jl.Job](ctx, b, "enqueue_batch", args{"items": rows})
}

// Claim drains eligible local jobs first. An empty local claim does not
// block remote work behind a future local retry. Never mix two authorities
// in a single claim result or repeat an uncertain claim.
func (b *Backend) Claim(ctx context.Context, req jl.ClaimRequest) ([]jl.ClaimedJob, error) {
	req, err := req.Normalize()
	if err != nil || req.Limit > 256 || len(req.AcceptedJobTypes) > 1024 {
		return nil, jl.ErrInvalidArgument
	}
	if f := b.local; f != nil && b.status() != closed && b.Mode() == jl.BackendModeRedisMemoryFallback {
		f.mu.Lock()
		rows, err := f.store.Claim(ctx, req)
		f.mu.Unlock()
		if err != nil || len(rows) > 0 || b.status() == unreachable {
			return rows, err
		}
	}
	return many[jl.ClaimedJob](ctx, b, "claim", args{
		"queue": req.Queue, "worker_id": req.WorkerID, "limit": req.Limit, "accepted_job_types": req.AcceptedJobTypes,
		"lease_duration_ms": req.LeaseDuration.Milliseconds(),
	})
}

func owner(id, attempt string, token int64) args {
	return args{"job_id": id, "attempt_id": attempt, "fencing_token": strconv.FormatInt(token, 10)}
}

// Heartbeat renews a live attempt on its original authority.
func (b *Backend) Heartbeat(ctx context.Context, id, attempt string, token int64, lease time.Duration, phase string) error {
	if b.ownsLocal(id) {
		return b.local.store.Heartbeat(ctx, id, attempt, token, lease, phase)
	}
	duration, err := jl.NormalizeLease(lease)
	if err != nil {
		return err
	}
	p := owner(id, attempt, token)
	p["lease_duration_ms"], p["phase"] = duration.Milliseconds(), phase
	return b.acknowledge(ctx, "heartbeat", p)
}

// Complete commits a result only if the exact attempt is still live.
func (b *Backend) Complete(ctx context.Context, id, attempt string, token int64, result json.RawMessage) (jl.Job, error) {
	if b.ownsLocal(id) {
		return b.local.mutate(func(m *jl.MemoryBackend) (jl.Job, error) {
			return m.Complete(ctx, id, attempt, token, result)
		})
	}
	p := owner(id, attempt, token)
	if len(result) > 0 {
		if !validJSON(result) {
			return jl.Job{}, jl.ErrInvalidArgument
		}
		p["result_json"] = string(result)
	}
	return one[jl.Job](ctx, b, "complete", p)
}

// FailOrRetry records a failed attempt; a nil deadline is a permanent failure.
func (b *Backend) FailOrRetry(ctx context.Context, id, attempt string, token int64, code, message string, retryAt *time.Time) (jl.Job, error) {
	if b.ownsLocal(id) {
		return b.local.mutate(func(m *jl.MemoryBackend) (jl.Job, error) {
			return m.FailOrRetry(ctx, id, attempt, token, code, message, retryAt)
		})
	}
	p := owner(id, attempt, token)
	p["error_code"], p["error_message"] = code, message
	if err := p.putTime("retry_at", retryAt); err != nil {
		return jl.Job{}, err
	}
	return one[jl.Job](ctx, b, "fail_or_retry", p)
}

// RetryDeadJob resets only the attempt budget, not the fencing identity.
func (b *Backend) RetryDeadJob(ctx context.Context, id string) (jl.Job, error) {
	if b.ownsLocal(id) {
		return b.local.mutate(func(m *jl.MemoryBackend) (jl.Job, error) {
			return m.RetryDeadJob(ctx, id)
		})
	}
	return one[jl.Job](ctx, b, "retry_dead_job", args{"job_id": id})
}

// CancelJob revokes active ownership without rewriting terminal history.
func (b *Backend) CancelJob(ctx context.Context, id string) (jl.Job, error) {
	if b.ownsLocal(id) {
		return b.local.mutate(func(m *jl.MemoryBackend) (jl.Job, error) {
			return m.CancelJob(ctx, id)
		})
	}
	return one[jl.Job](ctx, b, "cancel_job", args{"job_id": id})
}

func (f *fallback) rescue(ctx context.Context) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ids, err := f.store.RescueExpiredLeases(ctx)
	if err != nil {
		return nil, err
	}
	// Once rescue has committed, caller cancellation cannot prevent the
	// local ownership ledger from catching up with its own transition.
	for _, id := range ids {
		row, err := f.store.GetJob(context.WithoutCancel(ctx), id)
		if err != nil {
			return nil, err
		}
		f.record(row)
	}
	return ids, nil
}

// RescueExpiredLeases handles local and remote leases independently.
func (b *Backend) RescueExpiredLeases(ctx context.Context) ([]string, error) {
	var local []string
	if b.local != nil && b.status() != closed && b.Mode() == jl.BackendModeRedisMemoryFallback {
		var err error
		local, err = b.local.rescue(ctx)
		if err != nil || b.status() == unreachable {
			return local, err
		}
	}
	return b.rescue(ctx, "rescue_expired_leases", local)
}

func (b *Backend) rescue(ctx context.Context, op string, out []string) ([]string, error) {
	// Bound both script cost and the amount of work per reconciler pass.
	for range 16 {
		var ids []string
		if err := b.dispatch(ctx, op, args{"limit": 256, "history_limit": b.historyLimit}, &ids); err != nil {
			return out, err
		}
		out = append(out, ids...)
		if len(ids) < 256 {
			break
		}
	}
	return out, nil
}
