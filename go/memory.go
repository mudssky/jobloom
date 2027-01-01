package jobloom

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"github.com/mudssky/jobloom/go/internal/claimstats"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
)

func newID(prefix string) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

type queueKey struct{ queue, key string }

type cacheEntry struct {
	value   json.RawMessage
	expires *time.Time
}

// MemoryBackend is a process-local volatile store. A single lock linearizes
// each transition across jobs, attempts, run slots and secondary indexes.
// No caller-owned pointers or slices are retained or returned.
type MemoryBackend struct {
	mu             sync.Mutex
	clock          func() time.Time
	mode           BackendMode
	degradedReason string

	jobs                         map[string]*Job
	attempts                     map[string][]*Attempt
	steps                        map[string][]memoryStep
	active                       map[queueKey]*Job
	receipts                     map[queueKey]*Job
	queues                       map[string]*memoryQueue
	pauses                       map[queueKey]*QueuePause
	expiry, leases, workerExpiry dueIndex
	runningByKey, runningByQueue map[string]int
	running                      map[string]*Job
	runs                         map[string]*Run
	members                      map[string][]*Job

	schedules         map[string]*ScheduleState
	history           map[string]map[string]*ScheduleRun
	live              map[string]*ScheduleRun
	occurrences       map[string]map[int64]bool
	leaders           map[string]*memoryLeader
	cache             map[string]cacheEntry
	workers           map[string]*Worker
	resourceLimits    map[string]*ResourceLimit
	configs           map[configKey]*ConfigEntry
	configSchemas     map[string]*ConfigSchema
	standaloneSweep   sweep[Job]
	runSweep          sweep[Run]
	historyLimit      int
	dueSchedules      []PageCursor
	scheduleRecords   map[string]*ScheduleRun
	finishedSchedules dueIndex
	finishPolicies    map[string]RunFinishPolicy
	finishHistory     map[string][]RunFinish
}

var (
	_ Backend            = (*MemoryBackend)(nil)
	_ DispatchStore      = (*MemoryBackend)(nil)
	_ RunFinishStore     = (*MemoryBackend)(nil)
	_ GovernanceStore    = (*MemoryBackend)(nil)
	_ MaintenanceStore   = (*MemoryBackend)(nil)
	_ LeaderLock         = (*MemoryBackend)(nil)
	_ CacheStore         = (*MemoryBackend)(nil)
	_ BatchEnqueuer      = (*MemoryBackend)(nil)
	_ RetentionStore     = (*MemoryBackend)(nil)
	_ WorkerStore        = (*MemoryBackend)(nil)
	_ ResourceLimitStore = (*MemoryBackend)(nil)
	_ ConfigStore        = (*MemoryBackend)(nil)
)

// NewMemoryBackend creates an isolated empty store with the host UTC clock.
func NewMemoryBackend() *MemoryBackend { return NewMemoryBackendWithClock(time.Now) }

// NewMemoryBackendWithHistoryLimit sets a per-schedule cap of 1–1000
// finished executions. Zero selects the default (100); live leases never count.
func NewMemoryBackendWithHistoryLimit(limit int) (*MemoryBackend, error) {
	if limit < 0 || limit > 1000 {
		return nil, ErrInvalidArgument
	}
	m := NewMemoryBackend()
	if limit > 0 {
		m.historyLimit = limit
	}
	return m, nil
}

// NewMemoryBackendWithClock lets deterministic tests control the authority's
// clock. The function must be concurrency-safe and must not call the store.
func NewMemoryBackendWithClock(clock func() time.Time) *MemoryBackend {
	return &MemoryBackend{
		clock: clock, mode: BackendModeMemory, historyLimit: 100,
		jobs: make(map[string]*Job), attempts: make(map[string][]*Attempt),
		active: make(map[queueKey]*Job), receipts: make(map[queueKey]*Job),
		queues: make(map[string]*memoryQueue), pauses: make(map[queueKey]*QueuePause),
		runningByKey: make(map[string]int), runningByQueue: make(map[string]int), running: make(map[string]*Job),
		runs: make(map[string]*Run), members: make(map[string][]*Job),
		schedules: make(map[string]*ScheduleState), history: make(map[string]map[string]*ScheduleRun),
		scheduleRecords: make(map[string]*ScheduleRun), finishPolicies: make(map[string]RunFinishPolicy), finishHistory: make(map[string][]RunFinish),
		live: make(map[string]*ScheduleRun), occurrences: make(map[string]map[int64]bool),
		leaders: make(map[string]*memoryLeader), cache: make(map[string]cacheEntry),
		workers: make(map[string]*Worker), resourceLimits: make(map[string]*ResourceLimit),
		configs: make(map[configKey]*ConfigEntry), configSchemas: make(map[string]*ConfigSchema),
	}
}

// NewRedisMemoryFallback creates the local delegate only. A Redis wrapper
// is responsible for admission policy and preserving each job's authority.
func NewRedisMemoryFallback(reason string) *MemoryBackend {
	m := NewMemoryBackend()
	m.mode = BackendModeRedisMemoryFallback
	m.degradedReason = reason
	return m
}

func (m *MemoryBackend) Mode() BackendMode      { return m.mode }
func (m *MemoryBackend) DegradedReason() string { return m.degradedReason }
func (m *MemoryBackend) now() time.Time         { return instant(m.clock()) }
func (m *MemoryBackend) Now(ctx context.Context) (time.Time, error) {
	return m.now(), ctx.Err()
}

// Each callback runs once, after cancellation and with the store clock
// sampled under the same lock as the transition it protects.
func locked[T any](m *MemoryBackend, ctx context.Context, fn func(time.Time) (T, error)) (T, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	return fn(m.now())
}

func clonePtr[T any](v *T) *T {
	if v == nil {
		return nil
	}
	copy := *v
	return &copy
}

func (j Job) snapshot() Job {
	j.Payload = bytes.Clone(j.Payload)
	j.Result = bytes.Clone(j.Result)
	j.LockedUntil = clonePtr(j.LockedUntil)
	j.ExpiresAt = clonePtr(j.ExpiresAt)
	j.ExecutionTimeout = clonePtr(j.ExecutionTimeout)
	j.StartedAt = clonePtr(j.StartedAt)
	j.FinishedAt = clonePtr(j.FinishedAt)
	return j
}
func (a Attempt) snapshot() Attempt {
	a.Result = bytes.Clone(a.Result)
	a.ExecutionDeadline = clonePtr(a.ExecutionDeadline)
	a.FinishedAt = clonePtr(a.FinishedAt)
	return a
}
func (r Run) snapshot() Run {
	r.Metadata = bytes.Clone(r.Metadata)
	r.StartedAt = clonePtr(r.StartedAt)
	r.FinishedAt = clonePtr(r.FinishedAt)
	return r
}

func (m *MemoryBackend) insert(req EnqueueRequest, runID string, now time.Time) *Job {
	if req.RunAt.IsZero() {
		req.RunAt = now
	}
	j := &Job{
		ID: newID("job"), Queue: req.Queue, RunID: runID, JobType: req.JobType, ItemKey: req.ItemKey,
		DedupKey: req.DedupKey, ConcurrencyKey: req.ConcurrencyKey, SubmissionID: req.SubmissionID, TraceParent: req.TraceParent,
		CacheKey: req.CacheKey, Priority: req.Priority, Status: JobStatusPending,
		Payload: bytes.Clone(req.Payload), MaxAttempts: req.MaxAttempts, RunAt: req.RunAt,
		ExecutionTimeout: clonePtr(req.ExecutionTimeout), ExpiresAt: clonePtr(req.ExpiresAt),
		CreatedAt: now, UpdatedAt: now,
	}
	m.jobs[j.ID] = j
	if j.DedupKey != "" {
		m.active[queueKey{j.Queue, j.DedupKey}] = j
	}
	if j.SubmissionID != "" {
		m.receipts[queueKey{j.Queue, j.SubmissionID}] = j
	}
	if j.RunID != "" {
		m.members[runID] = append(m.members[runID], j)
	} else {
		m.standaloneSweep.add(j)
	}
	m.push(j, now)
	return j
}

func (m *MemoryBackend) Enqueue(ctx context.Context, req EnqueueRequest) (EnqueueOutcome, error) {
	req, err := req.Normalize()
	if err != nil {
		return EnqueueOutcome{}, err
	}
	return locked(m, ctx, func(now time.Time) (EnqueueOutcome, error) {
		if j := m.receipts[queueKey{req.Queue, req.SubmissionID}]; j != nil {
			return EnqueueOutcome{Job: j.snapshot(), Deduplicated: true}, nil
		}
		if !req.ValidAdmissionTime(now) {
			return EnqueueOutcome{}, ErrInvalidArgument
		}
		j := m.active[queueKey{req.Queue, req.DedupKey}]
		if j == nil {
			return EnqueueOutcome{Job: m.insert(req, "", now).snapshot()}, nil
		}
		if req.SubmissionID != "" {
			return EnqueueOutcome{}, ErrAlreadyExists
		}
		bump := j.Status != JobStatusRunning && !j.Expired(now) && req.Priority > j.Priority
		if bump {
			m.removeWaiting(j)
			j.Priority = req.Priority
			if req.RunAt.IsZero() {
				req.RunAt = now
			}
			if j.Status == JobStatusPending && req.RunAt.Before(j.RunAt) {
				j.RunAt = req.RunAt
			}
			j.UpdatedAt = now
			m.push(j, now)
		}
		return EnqueueOutcome{Job: j.snapshot(), Deduplicated: true, PriorityBumped: bump}, nil
	})
}

func (m *MemoryBackend) EnqueueBatch(ctx context.Context, items []EnqueueRequest) ([]Job, error) {
	if len(items) == 0 {
		return nil, ErrInvalidArgument
	}
	prepared := make([]EnqueueRequest, len(items))
	keys := make(map[queueKey]bool)
	receipts := make(map[queueKey]bool)
	for i, r := range items {
		req, err := r.Normalize()
		if err != nil {
			return nil, err
		}
		prepared[i] = req
		key, receipt := queueKey{req.Queue, req.DedupKey}, queueKey{req.Queue, req.SubmissionID}
		if key.key != "" && keys[key] || receipt.key != "" && receipts[receipt] {
			return nil, ErrAlreadyExists
		}
		keys[key], receipts[receipt] = true, true
	}
	return locked(m, ctx, func(now time.Time) ([]Job, error) {
		for _, req := range prepared {
			if !req.ValidAdmissionTime(now) {
				return nil, ErrInvalidArgument
			}
		}
		for k := range keys {
			if m.active[k] != nil {
				return nil, ErrAlreadyExists
			}
		}
		for k := range receipts {
			if m.receipts[k] != nil {
				return nil, ErrAlreadyExists
			}
		}
		out := make([]Job, 0, len(items))
		for _, r := range prepared {
			out = append(out, m.insert(r, "", now).snapshot())
		}
		return out, nil
	})
}

func (m *MemoryBackend) Claim(ctx context.Context, req ClaimRequest) ([]ClaimedJob, error) {
	req, err := req.Normalize()
	if err != nil {
		return nil, err
	}
	return locked(m, ctx, func(now time.Time) ([]ClaimedJob, error) {
		until := now.Add(req.LeaseDuration)
		if !ValidInstant(until) {
			return nil, ErrInvalidArgument
		}
		req.Limit = m.clampGlobalLimit(req.Queue, req.Limit)
		if req.Limit <= 0 {
			return []ClaimedJob{}, nil
		}
		jobs, err := m.take(req, now, claimstats.From(ctx))
		if err != nil {
			return nil, err
		}
		out := make([]ClaimedJob, 0, len(jobs))
		for _, j := range jobs {
			j.Attempts++
			j.FencingToken++
			a := &Attempt{ID: newID("att"), JobID: j.ID, AttemptNo: j.FencingToken,
				FencingToken: j.FencingToken, WorkerID: req.WorkerID, Status: AttemptStatusRunning, StartedAt: now}
			m.attempts[j.ID] = append(m.attempts[j.ID], a)
			a.ExecutionDeadline, _ = j.ExecutionDeadline(now) // validated for the whole batch by take
			deadline := until
			if a.ExecutionDeadline != nil && a.ExecutionDeadline.Before(until) {
				deadline = *a.ExecutionDeadline
			}
			j.ActiveAttemptID, j.LockedBy, j.LockedUntil = a.ID, req.WorkerID, &deadline
			m.leases.set(j.ID, deadline)
			m.runningByKey[j.ConcurrencyKey]++
			m.runningByQueue[j.Queue]++
			j.Phase = ""
			if j.StartedAt == nil {
				j.StartedAt = &now
			}
			m.running[j.ID] = j
			m.transition(j, JobStatusRunning, now)
			out = append(out, ClaimedJob{Job: j.snapshot(), Attempt: a.snapshot()})
		}
		return out, nil
	})
}

func (m *MemoryBackend) latest(j *Job) *Attempt {
	items := m.attempts[j.ID]
	return items[len(items)-1]
}

func (m *MemoryBackend) owned(id, attempt string, token int64, now time.Time) (*Job, error) {
	j := m.jobs[id]
	if j == nil {
		return nil, ErrNotFound
	}
	if j.Status != JobStatusRunning || j.ActiveAttemptID != attempt || token != j.FencingToken || !j.LockedUntil.After(now) {
		return nil, ErrFencingMismatch
	}
	return j, nil
}

func (m *MemoryBackend) Heartbeat(ctx context.Context, id, attempt string, token int64, lease time.Duration, phase string) error {
	lease, err := NormalizeLease(lease)
	if err != nil {
		return err
	}
	_, err = locked(m, ctx, func(now time.Time) (struct{}, error) {
		j, err := m.owned(id, attempt, token, now)
		if err != nil {
			return struct{}{}, err
		}
		if until := now.Add(lease); !ValidInstant(until) {
			return struct{}{}, ErrInvalidArgument
		} else if until.After(*j.LockedUntil) {
			if bound := m.latest(j).ExecutionDeadline; bound != nil && bound.Before(until) {
				until = *bound
			}
			j.LockedUntil = &until
			m.leases.set(j.ID, until)
		}
		if phase != "" {
			j.Phase = phase
			m.latest(j).Phase = phase
		}
		j.UpdatedAt = now
		return struct{}{}, nil
	})
	return err
}

func decrement(counts map[string]int, key string) {
	counts[key]--
	if counts[key] == 0 {
		delete(counts, key)
	}
}

// finish closes one owned attempt and releases its slot in the same section.
func (m *MemoryBackend) finish(j *Job, state JobStatus, outcome AttemptStatus, now time.Time) {
	a := m.latest(j)
	a.Status, a.FinishedAt = outcome, &now
	delete(m.running, j.ID)
	m.leases.remove(j.ID)
	decrement(m.runningByKey, j.ConcurrencyKey)
	decrement(m.runningByQueue, j.Queue)
	j.ActiveAttemptID, j.LockedBy, j.LockedUntil = "", "", nil
	m.transition(j, state, now)
}

func (m *MemoryBackend) Complete(ctx context.Context, id, attempt string, token int64, result json.RawMessage) (Job, error) {
	return locked(m, ctx, func(now time.Time) (Job, error) {
		j, err := m.owned(id, attempt, token, now)
		if err != nil {
			return Job{}, err
		}
		if len(result) > 0 && !validJSON(result) {
			return Job{}, ErrInvalidArgument
		}
		j.Result = bytes.Clone(result)
		m.latest(j).Result = j.Result
		m.finish(j, JobStatusCompleted, AttemptStatusCompleted, now)
		return j.snapshot(), nil
	})
}

func (m *MemoryBackend) FailOrRetry(ctx context.Context, id, attempt string, token int64, code, message string, retryAt *time.Time) (Job, error) {
	return locked(m, ctx, func(now time.Time) (Job, error) {
		j, err := m.owned(id, attempt, token, now)
		if err != nil {
			return Job{}, err
		}
		if retryAt != nil && !ValidInstant(*retryAt) {
			return Job{}, ErrInvalidArgument
		}
		a := m.latest(j)
		j.LastErrorCode, j.LastErrorMessage = code, message
		a.ErrorCode, a.ErrorMessage = code, message
		if retryAt != nil && j.Attempts < j.MaxAttempts && j.Expired(now) {
			j.LastErrorCode, j.LastErrorMessage = "job_expired", ""
			m.finish(j, JobStatusCancelled, AttemptStatusFailed, now)
		} else if retryAt != nil && j.Attempts < j.MaxAttempts {
			j.RunAt = instant(*retryAt)
			m.finish(j, JobStatusRetryWait, AttemptStatusRetry, now)
		} else {
			m.finish(j, JobStatusDead, AttemptStatusFailed, now)
		}
		return j.snapshot(), nil
	})
}

func (m *MemoryBackend) RescueExpiredLeases(ctx context.Context) ([]string, error) {
	return locked(m, ctx, func(now time.Time) ([]string, error) {
		ids := []string{}
		for range 256 {
			id := m.leases.due(now)
			if id == "" {
				break
			}
			j := m.running[id]
			a := m.latest(j)
			j.LastErrorCode, j.LastErrorMessage = "lease_expired", "worker lease expired"
			if a.ExecutionDeadline != nil && a.ExecutionDeadline.Equal(*j.LockedUntil) {
				j.LastErrorCode, j.LastErrorMessage = "execution_timeout", "execution timed out"
			}
			a.ErrorCode, a.ErrorMessage = j.LastErrorCode, j.LastErrorMessage
			state := JobStatusDead
			if j.Attempts < j.MaxAttempts && j.Expired(now) {
				j.LastErrorCode, j.LastErrorMessage = "job_expired", ""
				state = JobStatusCancelled
			} else if j.Attempts < j.MaxAttempts {
				state = JobStatusRetryWait
				j.RunAt = now
			}
			m.finish(j, state, AttemptStatusLost, now)
			ids = append(ids, j.ID)
		}
		slices.Sort(ids)
		return ids, nil
	})
}

func (m *MemoryBackend) RetryDeadJob(ctx context.Context, id string) (Job, error) {
	return m.retryDead(ctx, id, nil)
}

func (m *MemoryBackend) retryDead(ctx context.Context, id string, token *int64) (Job, error) {
	return locked(m, ctx, func(now time.Time) (Job, error) {
		j := m.jobs[id]
		if j == nil {
			return Job{}, ErrNotFound
		}
		if j.Status != JobStatusDead || j.Expired(now) ||
			token != nil && (j.RunID != "" || *token != j.FencingToken) || j.RunID != "" && (m.runs[j.RunID].ControlStatus == RunControlCancelled || m.runs[j.RunID].TerminalGeneration == math.MaxInt64) {
			return Job{}, ErrInvalidTransition
		}
		if j.DedupKey != "" {
			key := queueKey{j.Queue, j.DedupKey}
			if m.active[key] != nil {
				return Job{}, ErrAlreadyExists
			}
			m.active[key] = j
		}
		j.Attempts, j.RunAt, j.FinishedAt = 0, now, nil
		j.LastErrorCode, j.LastErrorMessage, j.Phase = "", "", ""
		m.transition(j, JobStatusPending, now)
		return j.snapshot(), nil
	})
}

func (m *MemoryBackend) cancel(j *Job, now time.Time) {
	// At MaxInt64 the closed state and cleared attempt still revoke ownership.
	if j.FencingToken < math.MaxInt64 {
		j.FencingToken++
	}
	if j.Status == JobStatusRunning {
		m.finish(j, JobStatusCancelled, AttemptStatusLost, now)
	} else {
		m.removeWaiting(j)
		m.transition(j, JobStatusCancelled, now)
	}
}

func (m *MemoryBackend) CancelJob(ctx context.Context, id string) (Job, error) {
	return locked(m, ctx, func(now time.Time) (Job, error) {
		j := m.jobs[id]
		if j == nil {
			return Job{}, ErrNotFound
		}
		if j.FinishedAt != nil {
			return Job{}, ErrInvalidTransition
		}
		m.cancel(j, now)
		return j.snapshot(), nil
	})
}

func (m *MemoryBackend) GetJob(ctx context.Context, id string) (Job, error) {
	return locked(m, ctx, func(time.Time) (Job, error) {
		j := m.jobs[id]
		if j == nil {
			return Job{}, ErrNotFound
		}
		return j.snapshot(), nil
	})
}

// pageRows sorts references only: copying all the retained payloads before
// limiting a one-row query could otherwise exhaust the local delegate.
func pageRows[T any](rows []*T, p Page, key func(*T) (time.Time, string), snapshot func(T) T) []T {
	selected := rows[:0]
	for _, row := range rows {
		if p.Includes(key(row)) {
			selected = append(selected, row)
		}
	}
	slices.SortFunc(selected, func(a, b *T) int {
		at, aid := key(a)
		bt, bid := key(b)
		if c := bt.Compare(at); c != 0 {
			return c
		}
		return strings.Compare(bid, aid)
	})
	out := make([]T, min(p.Limit, len(selected)))
	for i := range out {
		out[i] = snapshot(*selected[i])
	}
	return out
}

func (m *MemoryBackend) ListJobs(ctx context.Context, f JobFilter) ([]Job, error) {
	p, err := f.Page.Normalize()
	if err != nil || f.Status != "" && !f.Status.Valid() {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(time.Time) ([]Job, error) {
		var rows []*Job
		for _, j := range m.jobs {
			if f.Queue != "" && f.Queue != j.Queue || f.RunID != "" && f.RunID != j.RunID || f.JobType != "" && f.JobType != j.JobType || f.Status != "" && f.Status != j.Status {
				continue
			}
			rows = append(rows, j)
		}
		return pageRows(rows, p, func(j *Job) (time.Time, string) { return j.CreatedAt, j.ID }, Job.snapshot), nil
	})
}

func (m *MemoryBackend) ListAttempts(ctx context.Context, id string, p Page) ([]Attempt, error) {
	p, err := p.Normalize()
	if err != nil {
		return nil, err
	}
	return locked(m, ctx, func(time.Time) ([]Attempt, error) {
		if m.jobs[id] == nil {
			return nil, ErrNotFound
		}
		return pageRows(slices.Clone(m.attempts[id]), p, func(a *Attempt) (time.Time, string) { return a.StartedAt, a.ID }, Attempt.snapshot), nil
	})
}

func (m *MemoryBackend) QueueStats(ctx context.Context) ([]QueueStats, error) {
	return locked(m, ctx, func(time.Time) ([]QueueStats, error) {
		byQ := make(map[string]*QueueStats)
		for _, j := range m.jobs {
			s := byQ[j.Queue]
			if s == nil {
				s = &QueueStats{Queue: j.Queue}
				byQ[j.Queue] = s
			}
			switch j.Status {
			case JobStatusPending:
				s.Pending++
			case JobStatusRunning:
				s.Running++
			case JobStatusRetryWait:
				s.RetryWait++
			case JobStatusCompleted:
				s.Completed++
			case JobStatusDead:
				s.Dead++
			case JobStatusCancelled:
				s.Cancelled++
			}
		}
		out := make([]QueueStats, 0, len(byQ))
		for _, s := range byQ {
			out = append(out, *s)
		}
		slices.SortFunc(out, func(a, b QueueStats) int { return strings.Compare(a.Queue, b.Queue) })
		return out, nil
	})
}

func (m *MemoryBackend) CacheGet(ctx context.Context, key string) (json.RawMessage, error) {
	return locked(m, ctx, func(now time.Time) (json.RawMessage, error) {
		if key == "" {
			return nil, ErrInvalidArgument
		}
		v, ok := m.cache[key]
		if !ok || v.expires != nil && !v.expires.After(now) {
			delete(m.cache, key)
			return nil, nil
		}
		return bytes.Clone(v.value), nil
	})
}

func (m *MemoryBackend) CacheSet(ctx context.Context, key string, v json.RawMessage, exp *time.Time) error {
	if key == "" || !validJSON(v) || exp != nil && !ValidInstant(*exp) {
		return ErrInvalidArgument
	}
	_, err := locked(m, ctx, func(now time.Time) (struct{}, error) {
		if exp != nil {
			t := instant(*exp)
			exp = &t
		}
		if exp != nil && !exp.After(now) {
			delete(m.cache, key)
		} else {
			m.cache[key] = cacheEntry{bytes.Clone(v), clonePtr(exp)}
		}
		return struct{}{}, nil
	})
	return err
}
