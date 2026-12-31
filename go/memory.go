package jobloom

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"sort"
	"sync"
	"time"
)

func newID(prefix string) string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

// MemoryBackend is a race-free, zero-dependency reference backend implementing spec/v1.
type MemoryBackend struct {
	mu             sync.Mutex
	modeOverride   BackendMode
	degradedReason string
	runs           map[string]*Run
	jobs           map[string]*Job
	attempts       map[string][]Attempt
	schedules      map[string]*ScheduleState
	scheduleRuns   map[string][]ScheduleRun
}

func NewMemoryBackend() *MemoryBackend {
	return &MemoryBackend{
		runs:         make(map[string]*Run),
		jobs:         make(map[string]*Job),
		attempts:     make(map[string][]Attempt),
		schedules:    make(map[string]*ScheduleState),
		scheduleRuns: make(map[string][]ScheduleRun),
	}
}

// NewRedisMemoryFallback creates a MemoryBackend that advertises degraded fallback mode in health checks.
func NewRedisMemoryFallback(reason string) *MemoryBackend {
	m := NewMemoryBackend()
	m.modeOverride = BackendModeRedisMemoryFallback
	m.degradedReason = reason
	return m
}

func (m *MemoryBackend) Mode() BackendMode {
	if m.modeOverride != "" {
		return m.modeOverride
	}
	return BackendModeMemory
}

func (m *MemoryBackend) DegradedReason() string {
	return m.degradedReason
}

func (m *MemoryBackend) recomputeRunLocked(runID string, now time.Time) {
	run, ok := m.runs[runID]
	if !ok {
		return
	}
	var total, completed, failed, cancelled, running, pending int64
	for _, j := range m.jobs {
		if j.RunID != runID {
			continue
		}
		total++
		switch j.Status {
		case JobStatusCompleted:
			completed++
		case JobStatusDead:
			failed++
		case JobStatusCancelled:
			cancelled++
		case JobStatusRunning:
			running++
		default:
			pending++
		}
	}
	run.TotalItems = total
	run.CompletedItems = completed
	run.FailedItems = failed
	run.CancelledItems = cancelled
	run.UpdatedAt = now

	if run.ControlStatus == RunControlCancelled {
		run.Status = RunStatusCancelled
		if run.FinishedAt == nil {
			t := now
			run.FinishedAt = &t
		}
		return
	}
	if running > 0 {
		run.Status = RunStatusRunning
		if run.StartedAt == nil {
			t := now
			run.StartedAt = &t
		}
	} else if pending == 0 && total > 0 {
		t := now
		run.FinishedAt = &t
		switch {
		case failed == 0 && cancelled == 0:
			run.Status = RunStatusCompleted
		case completed == 0:
			run.Status = RunStatusFailed
		default:
			run.Status = RunStatusPartialFailed
		}
	}
}

func (m *MemoryBackend) Enqueue(_ context.Context, req EnqueueRequest) (EnqueueOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	queue := req.Queue
	if queue == "" {
		queue = "default"
	}
	runAt := req.RunAt
	if runAt.IsZero() {
		runAt = now
	}
	maxAttempts := req.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 3
	}
	payload := req.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}

	if req.DedupKey != "" {
		for _, j := range m.jobs {
			if j.Queue == queue && j.DedupKey == req.DedupKey &&
				(j.Status == JobStatusPending || j.Status == JobStatusRetryWait || j.Status == JobStatusRunning) {
				bumped := false
				if (j.Status == JobStatusPending || j.Status == JobStatusRetryWait) && req.Priority > j.Priority {
					j.Priority = req.Priority
					if runAt.Before(j.RunAt) {
						j.RunAt = runAt
					}
					j.UpdatedAt = now
					bumped = true
				}
				return EnqueueOutcome{Job: *j, Deduplicated: true, PriorityBumped: bumped}, nil
			}
		}
	}

	job := &Job{
		ID:          newID("job"),
		RunID:       req.RunID,
		Queue:       queue,
		JobType:     req.JobType,
		ItemKey:     req.ItemKey,
		DedupKey:    req.DedupKey,
		Priority:    req.Priority,
		Status:      JobStatusPending,
		Payload:     payload,
		MaxAttempts: maxAttempts,
		RunAt:       runAt,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	m.jobs[job.ID] = job
	if job.RunID != "" {
		m.recomputeRunLocked(job.RunID, now)
	}
	return EnqueueOutcome{Job: *job}, nil
}

func (m *MemoryBackend) Claim(_ context.Context, req ClaimRequest) ([]ClaimedJob, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := req.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	queue := req.Queue
	if queue == "" {
		queue = "default"
	}
	limit := req.Limit
	if limit < 1 {
		limit = 1
	}
	lease := req.LeaseDuration
	if lease <= 0 {
		lease = 30 * time.Second
	}

	var candidates []*Job
	for _, j := range m.jobs {
		if j.Queue != queue {
			continue
		}
		if j.Status != JobStatusPending && j.Status != JobStatusRetryWait {
			continue
		}
		if j.RunAt.After(now) {
			continue
		}
		if j.RunID != "" {
			if run, ok := m.runs[j.RunID]; ok && run.ControlStatus != RunControlActive {
				continue
			}
		}
		candidates = append(candidates, j)
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Priority != candidates[j].Priority {
			return candidates[i].Priority > candidates[j].Priority
		}
		return candidates[i].RunAt.Before(candidates[j].RunAt)
	})

	if len(candidates) > limit {
		candidates = candidates[:limit]
	}

	out := make([]ClaimedJob, 0, len(candidates))
	for _, j := range candidates {
		attemptID := newID("att")
		until := now.Add(lease)
		j.Status = JobStatusRunning
		j.Attempts++
		j.FencingToken++
		j.ActiveAttemptID = attemptID
		j.LockedBy = req.WorkerID
		j.LockedUntil = &until
		if j.StartedAt == nil {
			t := now
			j.StartedAt = &t
		}
		j.UpdatedAt = now

		att := Attempt{
			ID:           attemptID,
			JobID:        j.ID,
			AttemptNo:    j.Attempts,
			FencingToken: j.FencingToken,
			WorkerID:     req.WorkerID,
			Status:       AttemptStatusRunning,
			StartedAt:    now,
		}
		m.attempts[j.ID] = append(m.attempts[j.ID], att)
		if j.RunID != "" {
			m.recomputeRunLocked(j.RunID, now)
		}
		out = append(out, ClaimedJob{Job: *j, Attempt: att})
	}
	return out, nil
}

func (m *MemoryBackend) Heartbeat(_ context.Context, jobID, attemptID string, fencingToken int64, lease time.Duration, phase string, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[jobID]
	if !ok {
		return ErrNotFound
	}
	if j.Status != JobStatusRunning || j.FencingToken != fencingToken || j.ActiveAttemptID != attemptID {
		return ErrFencingMismatch
	}
	until := now.Add(lease)
	j.LockedUntil = &until
	if phase != "" {
		j.Phase = phase
	}
	j.UpdatedAt = now
	return nil
}

func (m *MemoryBackend) Complete(_ context.Context, jobID, attemptID string, fencingToken int64, result json.RawMessage, now time.Time) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[jobID]
	if !ok {
		return Job{}, ErrNotFound
	}
	if j.Status != JobStatusRunning || j.FencingToken != fencingToken || j.ActiveAttemptID != attemptID {
		return Job{}, ErrFencingMismatch
	}
	t := now
	j.Status = JobStatusCompleted
	j.Result = result
	j.ActiveAttemptID = ""
	j.LockedBy = ""
	j.LockedUntil = nil
	j.FinishedAt = &t
	j.UpdatedAt = now

	atts := m.attempts[jobID]
	for i := range atts {
		if atts[i].ID == attemptID {
			atts[i].Status = AttemptStatusCompleted
			atts[i].Result = result
			atts[i].FinishedAt = &t
		}
	}
	if j.RunID != "" {
		m.recomputeRunLocked(j.RunID, now)
	}
	return *j, nil
}

func (m *MemoryBackend) FailOrRetry(_ context.Context, jobID, attemptID string, fencingToken int64, errCode, errMsg string, retryAt *time.Time, now time.Time) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[jobID]
	if !ok {
		return Job{}, ErrNotFound
	}
	if j.Status != JobStatusRunning || j.FencingToken != fencingToken || j.ActiveAttemptID != attemptID {
		return Job{}, ErrFencingMismatch
	}
	t := now
	j.LastErrorCode = errCode
	j.LastErrorMessage = errMsg
	j.ActiveAttemptID = ""
	j.LockedBy = ""
	j.LockedUntil = nil
	j.UpdatedAt = now

	willRetry := retryAt != nil && j.Attempts < j.MaxAttempts
	if willRetry {
		j.Status = JobStatusRetryWait
		j.RunAt = *retryAt
	} else {
		j.Status = JobStatusDead
		j.FinishedAt = &t
	}

	atts := m.attempts[jobID]
	for i := range atts {
		if atts[i].ID == attemptID {
			if willRetry {
				atts[i].Status = AttemptStatusRetry
			} else {
				atts[i].Status = AttemptStatusFailed
			}
			atts[i].ErrorCode = errCode
			atts[i].ErrorMessage = errMsg
			atts[i].FinishedAt = &t
		}
	}
	if j.RunID != "" {
		m.recomputeRunLocked(j.RunID, now)
	}
	return *j, nil
}

func (m *MemoryBackend) RescueExpiredLeases(_ context.Context, now time.Time) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var rescued []string
	t := now
	for _, j := range m.jobs {
		if j.Status != JobStatusRunning || j.LockedUntil == nil || j.LockedUntil.After(now) {
			continue
		}
		staleAttempt := j.ActiveAttemptID
		j.ActiveAttemptID = ""
		j.LockedBy = ""
		j.LockedUntil = nil
		j.LastErrorCode = "lease_expired"
		j.LastErrorMessage = "worker lease expired before completion"
		j.UpdatedAt = now
		if j.Attempts < j.MaxAttempts {
			j.Status = JobStatusRetryWait
			j.RunAt = now
		} else {
			j.Status = JobStatusDead
			j.FinishedAt = &t
		}
		atts := m.attempts[j.ID]
		for i := range atts {
			if atts[i].ID == staleAttempt {
				atts[i].Status = AttemptStatusLost
				atts[i].FinishedAt = &t
			}
		}
		if j.RunID != "" {
			m.recomputeRunLocked(j.RunID, now)
		}
		rescued = append(rescued, j.ID)
	}
	return rescued, nil
}

func (m *MemoryBackend) RetryDeadJob(_ context.Context, jobID string, now time.Time) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[jobID]
	if !ok {
		return Job{}, ErrNotFound
	}
	if j.Status != JobStatusDead {
		return Job{}, ErrInvalidTransition
	}
	j.Status = JobStatusPending
	j.Attempts = 0
	j.RunAt = now
	j.FinishedAt = nil
	j.LastErrorCode = ""
	j.LastErrorMessage = ""
	j.UpdatedAt = now
	if j.RunID != "" {
		m.recomputeRunLocked(j.RunID, now)
	}
	return *j, nil
}

func (m *MemoryBackend) CancelJob(_ context.Context, jobID string, now time.Time) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[jobID]
	if !ok {
		return Job{}, ErrNotFound
	}
	if j.Status == JobStatusCompleted || j.Status == JobStatusCancelled {
		return Job{}, ErrInvalidTransition
	}
	t := now
	stale := j.ActiveAttemptID
	j.Status = JobStatusCancelled
	j.FencingToken++
	j.ActiveAttemptID = ""
	j.LockedBy = ""
	j.LockedUntil = nil
	j.FinishedAt = &t
	j.UpdatedAt = now
	atts := m.attempts[jobID]
	for i := range atts {
		if atts[i].ID == stale {
			atts[i].Status = AttemptStatusLost
			atts[i].FinishedAt = &t
		}
	}
	if j.RunID != "" {
		m.recomputeRunLocked(j.RunID, now)
	}
	return *j, nil
}

func (m *MemoryBackend) GetJob(_ context.Context, jobID string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[jobID]
	if !ok {
		return Job{}, ErrNotFound
	}
	return *j, nil
}

func (m *MemoryBackend) ListJobs(_ context.Context, filter JobFilter) ([]Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	limit := filter.Limit
	if limit < 1 {
		limit = 50
	}
	out := make([]Job, 0)
	for _, j := range m.jobs {
		if filter.Queue != "" && j.Queue != filter.Queue {
			continue
		}
		if filter.Status != "" && j.Status != filter.Status {
			continue
		}
		if filter.RunID != "" && j.RunID != filter.RunID {
			continue
		}
		out = append(out, *j)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryBackend) QueueStats(_ context.Context) ([]QueueStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	byQ := make(map[string]*QueueStats)
	for _, j := range m.jobs {
		s, ok := byQ[j.Queue]
		if !ok {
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
	sort.Slice(out, func(i, j int) bool { return out[i].Queue < out[j].Queue })
	return out, nil
}

func (m *MemoryBackend) SubmitRun(_ context.Context, req SubmitRunRequest, now time.Time) (Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue := req.Queue
	if queue == "" {
		queue = "default"
	}
	conc := req.RunConcurrency
	if conc < 1 {
		conc = 1
	}
	maxAtt := req.MaxAttempts
	if maxAtt < 1 {
		maxAtt = 3
	}
	runID := newID("run")
	run := &Run{
		ID:             runID,
		TaskType:       req.TaskType,
		Queue:          queue,
		Status:         RunStatusPending,
		ControlStatus:  RunControlActive,
		RunConcurrency: conc,
		TotalItems:     int64(len(req.Items)),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	m.runs[runID] = run

	for _, item := range req.Items {
		payload := item.Payload
		if len(payload) == 0 {
			payload = json.RawMessage(`{}`)
		}
		j := &Job{
			ID:          newID("job"),
			RunID:       runID,
			Queue:       queue,
			JobType:     req.TaskType,
			ItemKey:     item.ItemKey,
			DedupKey:    item.DedupKey,
			Priority:    item.Priority,
			Status:      JobStatusPending,
			Payload:     payload,
			MaxAttempts: maxAtt,
			RunAt:       now,
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		m.jobs[j.ID] = j
	}
	m.recomputeRunLocked(runID, now)
	return *run, nil
}

func (m *MemoryBackend) GetRun(_ context.Context, runID string) (Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok {
		return Run{}, ErrNotFound
	}
	return *run, nil
}

func (m *MemoryBackend) ListRuns(_ context.Context, limit int) ([]Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit < 1 {
		limit = 50
	}
	out := make([]Run, 0, len(m.runs))
	for _, r := range m.runs {
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryBackend) PauseRun(_ context.Context, runID string, now time.Time) (Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok {
		return Run{}, ErrNotFound
	}
	if run.ControlStatus != RunControlActive {
		return Run{}, ErrInvalidTransition
	}
	run.ControlStatus = RunControlPaused
	run.UpdatedAt = now
	return *run, nil
}

func (m *MemoryBackend) ResumeRun(_ context.Context, runID string, now time.Time) (Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok {
		return Run{}, ErrNotFound
	}
	if run.ControlStatus != RunControlPaused {
		return Run{}, ErrInvalidTransition
	}
	run.ControlStatus = RunControlActive
	run.UpdatedAt = now
	return *run, nil
}

func (m *MemoryBackend) CancelRun(_ context.Context, runID string, now time.Time) (Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok {
		return Run{}, ErrNotFound
	}
	t := now
	run.ControlStatus = RunControlCancelled
	run.Status = RunStatusCancelled
	run.FinishedAt = &t
	run.UpdatedAt = now
	for _, j := range m.jobs {
		if j.RunID == runID && j.Status != JobStatusCompleted && j.Status != JobStatusCancelled {
			stale := j.ActiveAttemptID
			j.Status = JobStatusCancelled
			j.FencingToken++
			j.ActiveAttemptID = ""
			j.LockedBy = ""
			j.LockedUntil = nil
			j.FinishedAt = &t
			j.UpdatedAt = now
			atts := m.attempts[j.ID]
			for i := range atts {
				if atts[i].ID == stale {
					atts[i].Status = AttemptStatusLost
					atts[i].FinishedAt = &t
				}
			}
		}
	}
	m.recomputeRunLocked(runID, now)
	return *run, nil
}

func (m *MemoryBackend) RerunFailed(_ context.Context, sourceRunID, reason string, now time.Time) (Run, error) {
	return m.cloneWithFilter(sourceRunID, "failed", reason, now, true)
}

func (m *MemoryBackend) CloneRun(_ context.Context, sourceRunID, reason string, now time.Time) (Run, error) {
	return m.cloneWithFilter(sourceRunID, "clone", reason, now, false)
}

func (m *MemoryBackend) cloneWithFilter(sourceRunID, kind, reason string, now time.Time, failedOnly bool) (Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	src, ok := m.runs[sourceRunID]
	if !ok {
		return Run{}, ErrNotFound
	}
	childID := newID("run")
	child := &Run{
		ID:             childID,
		TaskType:       src.TaskType,
		Queue:          src.Queue,
		Status:         RunStatusPending,
		ControlStatus:  RunControlActive,
		ParentRunID:    src.ID,
		RerunKind:      kind,
		RerunReason:    reason,
		RunConcurrency: src.RunConcurrency,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	m.runs[childID] = child
	for _, j := range m.jobs {
		if j.RunID != sourceRunID {
			continue
		}
		if failedOnly && j.Status != JobStatusDead {
			continue
		}
		nj := &Job{
			ID:          newID("job"),
			RunID:       childID,
			Queue:       j.Queue,
			JobType:     j.JobType,
			ItemKey:     j.ItemKey,
			DedupKey:    j.DedupKey,
			Priority:    j.Priority,
			Status:      JobStatusPending,
			Payload:     j.Payload,
			MaxAttempts: j.MaxAttempts,
			RunAt:       now,
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		m.jobs[nj.ID] = nj
	}
	m.recomputeRunLocked(childID, now)
	return *child, nil
}

func (m *MemoryBackend) UpsertSchedule(_ context.Context, def ScheduleDef, initialNext *time.Time, now time.Time) (ScheduleState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schedules[def.ID]
	if !ok {
		s = &ScheduleState{
			ID:      def.ID,
			Enabled: true,
		}
		m.schedules[def.ID] = s
	}
	s.Name = def.Name
	s.CronExpr = def.CronExpr
	s.IntervalSeconds = def.IntervalSeconds
	s.Timezone = def.Timezone
	s.Mode = def.Mode
	s.AllowConcurrent = def.AllowConcurrent
	if s.NextRunAt == nil && initialNext != nil {
		t := *initialNext
		s.NextRunAt = &t
	}
	s.UpdatedAt = now
	return *s, nil
}

func (m *MemoryBackend) ListSchedules(_ context.Context) ([]ScheduleState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ScheduleState, 0, len(m.schedules))
	for _, s := range m.schedules {
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (m *MemoryBackend) PauseSchedule(_ context.Context, scheduleID string, now time.Time) (ScheduleState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schedules[scheduleID]
	if !ok {
		return ScheduleState{}, ErrNotFound
	}
	s.Paused = true
	s.UpdatedAt = now
	return *s, nil
}

func (m *MemoryBackend) ResumeSchedule(_ context.Context, scheduleID string, now time.Time) (ScheduleState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schedules[scheduleID]
	if !ok {
		return ScheduleState{}, ErrNotFound
	}
	s.Paused = false
	s.UpdatedAt = now
	return *s, nil
}

func (m *MemoryBackend) ClaimScheduleRun(_ context.Context, scheduleID string, trigger TriggerSource, instanceID string, nextRunAt *time.Time, now time.Time) (ScheduleRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schedules[scheduleID]
	if !ok {
		return ScheduleRun{}, ErrNotFound
	}
	if trigger == TriggerSchedule {
		if !s.Enabled || s.Paused {
			return ScheduleRun{}, ErrInvalidTransition
		}
		if s.NextRunAt != nil && s.NextRunAt.After(now) {
			return ScheduleRun{}, ErrInvalidTransition
		}
	}
	if !s.AllowConcurrent && s.RunningRunID != "" {
		return ScheduleRun{}, ErrScheduleAlreadyRunning
	}
	runID := newID("srun")
	s.RunningRunID = runID
	if nextRunAt != nil {
		t := *nextRunAt
		s.NextRunAt = &t
	}
	s.UpdatedAt = now

	run := ScheduleRun{
		ID:            runID,
		ScheduleID:    scheduleID,
		TriggerSource: trigger,
		InstanceID:    instanceID,
		Status:        ScheduleRunRunning,
		StartedAt:     now,
	}
	m.scheduleRuns[scheduleID] = append(m.scheduleRuns[scheduleID], run)
	return run, nil
}

func (m *MemoryBackend) FinishScheduleRun(_ context.Context, scheduleID, runID string, status ScheduleRunStatus, summary, errMsg string, now time.Time) (ScheduleRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	runs := m.scheduleRuns[scheduleID]
	idx := -1
	for i := range runs {
		if runs[i].ID == runID {
			idx = i
			break
		}
	}
	if idx < 0 {
		return ScheduleRun{}, ErrNotFound
	}
	t := now
	dur := now.Sub(runs[idx].StartedAt).Milliseconds()
	if dur < 0 {
		dur = 0
	}
	runs[idx].Status = status
	runs[idx].Summary = summary
	runs[idx].ErrorMessage = errMsg
	runs[idx].FinishedAt = &t
	runs[idx].DurationMs = &dur

	if s, ok := m.schedules[scheduleID]; ok {
		if s.RunningRunID == runID {
			s.RunningRunID = ""
		}
		s.LastRunAt = &t
		s.LastStatus = status
		s.LastDurationMs = &dur
		s.LastSummary = summary
		s.LastError = errMsg
		if status == ScheduleRunFailed {
			s.ConsecutiveFailures++
		} else if status == ScheduleRunCompleted {
			s.ConsecutiveFailures = 0
		}
		s.UpdatedAt = now
	}
	return runs[idx], nil
}

func (m *MemoryBackend) ListScheduleRuns(_ context.Context, scheduleID string, limit int) ([]ScheduleRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit < 1 {
		limit = 50
	}
	src := m.scheduleRuns[scheduleID]
	out := make([]ScheduleRun, 0, len(src))
	for i := len(src) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, src[i])
	}
	return out, nil
}
