package jobloom

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestStepCount checks physical retention independently of the public timeline.
func (m *MemoryBackend) TestStepCount(id string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.steps[id])
}

// SeedTestToken prepares only an unclaimed test record, without a public
// production mutation capable of bypassing the fencing transition.
func (m *MemoryBackend) SeedTestToken(id string, token int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs[id].FencingToken = token
}

// SeedTestTimezone models an old spelling without a calendar rewrite.
func (m *MemoryBackend) SeedTestTimezone(id, zone string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.schedules[id].Timezone = zone
}

// SeedTestCron models a stored expression admitted by a previous SDK.
func (m *MemoryBackend) SeedTestCron(id, expr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.schedules[id].CronExpr = expr
	m.schedules[id].IntervalSeconds = 0
}

// SeedTestSchedule moves an existing definition while preserving its index.
func (m *MemoryBackend) SeedTestSchedule(id string, due time.Time, revision int64, paused bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.schedules[id]
	m.removeDue(s)
	s.NextRunAt, s.Revision, s.Paused = &due, revision, paused
	m.addDue(s)
}

// SeedTestGeneration installs the immediately preceding retained generations.
func (m *MemoryBackend) SeedTestGeneration(id string, generation int64, history []RunFinish) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.runs[id].TerminalGeneration = generation
	m.finishHistory[id] = history
}

func TestMemorySnapshots(t *testing.T) {
	ctx := t.Context()
	m := NewMemoryBackend()
	payload, metadata := json.RawMessage(`{"v":1}`), json.RawMessage(`{"m":1}`)
	r, err := m.SubmitRun(ctx, SubmitRunRequest{TaskType: "f", Metadata: metadata, Items: []SubmitRunItem{{Payload: payload}}})
	if err != nil {
		t.Fatal(err)
	}
	payload[5] = '2'
	metadata[5] = '2'
	r.Metadata[5] = '3'
	got, err := m.GetRun(ctx, r.ID)
	if err != nil || string(got.Metadata) != `{"m":1}` {
		t.Fatal("metadata alias")
	}
	claims, err := m.Claim(ctx, ClaimRequest{WorkerID: "a"})
	if err != nil || len(claims) != 1 {
		t.Fatal(err)
	}
	c := claims[0]
	c.Job.Payload[5] = '3'
	*c.Job.LockedUntil = time.Time{}
	*c.Job.StartedAt = time.Time{}
	result := json.RawMessage(`{"r":1}`)
	done, err := m.Complete(ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, result)
	if err != nil {
		t.Fatal("lease alias", err)
	}
	if string(done.Payload) != `{"v":1}` || done.StartedAt.IsZero() {
		t.Fatal("claim alias")
	}
	result[5] = '4'
	done.Result[5] = '5'
	*done.FinishedAt = time.Time{}
	ats, err := m.ListAttempts(ctx, c.Job.ID, Page{})
	if err != nil || string(ats[0].Result) != `{"r":1}` || ats[0].FinishedAt.IsZero() {
		t.Fatal("attempt alias")
	}
	ats[0].Result[5] = '6'
	*ats[0].FinishedAt = time.Time{}
	jobs, err := m.ListJobs(ctx, JobFilter{})
	if err != nil || string(jobs[0].Result) != `{"r":1}` || jobs[0].FinishedAt.IsZero() {
		t.Fatal("job result alias")
	}
	jobs[0].Payload[5] = '7'
	child, err := m.CloneRun(ctx, r.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	members, err := m.ListJobs(ctx, JobFilter{RunID: child.ID})
	if err != nil || string(members[0].Payload) != `{"v":1}` {
		t.Fatal("cloned changed input")
	}
}

func TestMemoryAdmissionAndReceipts(t *testing.T) {
	ctx := t.Context()
	m := NewMemoryBackend()
	req := EnqueueRequest{JobType: "f", SubmissionID: "r", DedupKey: "k", Payload: json.RawMessage(`{"v":1}`),
		TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", CacheKey: "v1:key"}
	out, err := m.Enqueue(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	req.Payload[5] = '3'
	out.Job.Payload[5] = '4'
	other := req
	other.SubmissionID = "r2"
	if _, err = m.Enqueue(ctx, other); !errors.Is(err, ErrAlreadyExists) {
		t.Fatal("colliding receipt")
	}
	rows, err := m.Claim(ctx, ClaimRequest{WorkerID: "a", AcceptedJobTypes: []string{}})
	if err != nil || len(rows) != 0 {
		t.Fatal("empty accepted types acted as a wildcard")
	}
	rows, err = m.Claim(ctx, ClaimRequest{WorkerID: "a"})
	if err != nil || len(rows) != 1 {
		t.Fatal("claim failed")
	}
	c := rows[0]
	if string(c.Job.Payload) != `{"v":1}` || c.Job.TraceParent != req.TraceParent || c.Job.CacheKey != req.CacheKey {
		t.Fatal("payload or propagation")
	}
	if _, err = m.Complete(ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, nil); err != nil {
		t.Fatal(err)
	}
	repeat, err := m.Enqueue(ctx, req)
	if err != nil || repeat.Job.ID != c.Job.ID || repeat.Job.Status != JobStatusCompleted || !repeat.Deduplicated {
		t.Fatal("lost receipt")
	}
	fresh := EnqueueRequest{JobType: "f"}
	if _, err = m.EnqueueBatch(ctx, []EnqueueRequest{fresh, req}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatal("non-atomic duplicate")
	}
	if _, err = m.EnqueueBatch(ctx, []EnqueueRequest{other, other}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatal("non-atomic duplicate within batch")
	}
	if rows, err := m.ListJobs(ctx, JobFilter{}); err != nil || len(rows) != 1 {
		t.Fatal("partial write")
	}
	items, err := m.EnqueueBatch(ctx, []EnqueueRequest{fresh, fresh, other})
	if err != nil || len(items) != 3 {
		t.Fatal("empty dedup keys should not conflict")
	}
}

func TestMemoryConcurrentCapacity(t *testing.T) {
	ctx := t.Context()
	m := NewMemoryBackend()
	r, err := m.SubmitRun(ctx, SubmitRunRequest{TaskType: "work", RunConcurrency: 4, Items: make([]SubmitRunItem, 80)})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	seen := sync.Map{}
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				rows, e := m.Claim(ctx, ClaimRequest{WorkerID: "w", Limit: 3})
				if e != nil {
					t.Error(e)
					return
				}
				if len(rows) == 0 {
					return
				}
				s, e := m.GetRun(ctx, r.ID)
				if e != nil || s.RunningItems > 4 {
					t.Error("capacity exceeded")
					return
				}
				for _, c := range rows {
					if _, dup := seen.LoadOrStore(c.Job.ID, true); dup {
						t.Errorf("duplicate claim")
					}
					if _, e = m.Complete(ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, nil); e != nil {
						t.Error(e)
					}
				}
			}
		}()
	}
	wg.Wait()
	s, err := m.GetRun(ctx, r.ID)
	if err != nil || s.CompletedItems != 80 || s.RunningItems != 0 || s.Status != RunStatusCompleted {
		t.Fatalf("inconsistent final run: %+v", s)
	}
	if _, err = m.CancelRun(ctx, r.ID); !errors.Is(err, ErrInvalidTransition) {
		t.Fatal("terminal run was cancelled")
	}
}

func TestMemorySchedulesAndLeaderProof(t *testing.T) {
	ctx := t.Context()
	now := instant(time.Now())
	m := NewMemoryBackendWithClock(func() time.Time { return now })
	def := Every("tick", time.Minute)
	def.Mode = ScheduleModeLeader
	first, err := m.UpsertSchedule(ctx, def, nil)
	if err != nil {
		t.Fatal(err)
	}
	next := now.Add(time.Minute)
	req := ScheduleClaim{ScheduleID: def.ID, InstanceID: "a", TriggerSource: TriggerSchedule, ExpectedRevision: first.Revision, ScheduledFor: &now, NextRunAt: &next}
	if _, err = m.ClaimScheduleRun(ctx, req); !errors.Is(err, ErrInvalidTransition) {
		t.Fatal("nil cursor was due")
	}
	def.Name = "new"
	s, err := m.UpsertSchedule(ctx, def, &now)
	if err != nil || s.Revision != first.Revision+1 {
		t.Fatal("revision not advanced")
	}
	*s.NextRunAt = next
	v, err := m.UpsertSchedule(ctx, def, &next)
	if err != nil || !v.NextRunAt.Equal(now) || v.Revision != s.Revision {
		t.Fatal("cursor reset or alias")
	}
	old, err := m.TryAcquire(ctx, "scheduler", "a", time.Second)
	if err != nil || old == nil {
		t.Fatal("initial guard")
	}
	if g, err := m.TryAcquire(ctx, "scheduler", "b", time.Second); g != nil || err != nil {
		t.Fatal("double acquisition")
	}
	req.Leader = old
	if _, err = m.ClaimScheduleRun(ctx, req); !errors.Is(err, ErrInvalidTransition) {
		t.Fatal("stale definition accepted")
	}
	original := now
	req.ScheduledFor = &original
	now = now.Add(time.Second)
	current, err := m.TryAcquire(ctx, "scheduler", "a", time.Minute)
	if err != nil || current.Generation <= old.Generation {
		t.Fatal("generation not advanced")
	}
	select {
	case <-old.Lost():
	default:
		t.Fatal("lost owner was not notified")
	}
	if g, err := m.Renew(ctx, *old, time.Minute); g != nil || err != nil {
		t.Fatal("renewed stale owner")
	}
	if released, err := m.Release(ctx, *old); released || err != nil {
		t.Fatal("released current leader with stale nonce")
	}
	req.ExpectedRevision = v.Revision
	if _, err = m.ClaimScheduleRun(ctx, req); !errors.Is(err, ErrFencingMismatch) {
		t.Fatal("obsolete generation dispatched")
	}
	req.Leader = current
	exec, err := m.ClaimScheduleRun(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	bad := exec.Owner()
	bad.InstanceID = "b"
	if err = m.HeartbeatScheduleRun(ctx, bad, time.Minute); !errors.Is(err, ErrFencingMismatch) {
		t.Fatal("wrong instance renewed execution")
	}
	if err = m.HeartbeatScheduleRun(ctx, exec.Owner(), time.Minute); err != nil {
		t.Fatal(err)
	}
	*exec.LockedUntil = time.Time{}
	now = now.Add(35 * time.Second)
	if _, err = m.FinishScheduleRun(ctx, exec.Owner(), ScheduleRunCompleted, "ok", ""); err != nil {
		t.Fatal(err)
	}
	if _, err = m.FinishScheduleRun(ctx, exec.Owner(), ScheduleRunFailed, "", ""); !errors.Is(err, ErrFencingMismatch) {
		t.Fatal("duplicate finish")
	}
}

func TestMemoryCacheExpiry(t *testing.T) {
	ctx := t.Context()
	now := instant(time.Now())
	m := NewMemoryBackendWithClock(func() time.Time { return now })
	exp := now.Add(time.Second)
	v := json.RawMessage(`{"r":1}`)
	if err := m.CacheSet(ctx, "cache", v, &exp); err != nil {
		t.Fatal(err)
	}
	exp = time.Time{}
	v[5] = '3'
	out, err := m.CacheGet(ctx, "cache")
	if err != nil || string(out) != `{"r":1}` {
		t.Fatal("cache alias")
	}
	out[5] = '2'
	out, err = m.CacheGet(ctx, "cache")
	if err != nil || string(out) != `{"r":1}` {
		t.Fatal("cache output alias")
	}
	now = now.Add(time.Second)
	out, err = m.CacheGet(ctx, "cache")
	if err != nil || out != nil {
		t.Fatal("expired cache hit")
	}
}

func TestNamespaceAndBounds(t *testing.T) {
	for _, v := range []string{"Mixed", "starts.dots", "0prefix", "quote\"", "_bad\n", strings.Repeat("a", 41)} {
		if _, err := (DatabaseNamingConfig{TablePrefix: v}).Table(BackendModeSQLite, "jobs"); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("unsafe prefix %q", v)
		}
	}
	for _, db := range []BackendMode{BackendModeSQLite, BackendModePostgres} {
		if _, err := (DatabaseNamingConfig{}).Table(db, "not_jobs"); !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("unsupported table")
		}
	}
	c := DatabaseNamingConfig{Schema: "tenant", TablePrefix: "j_"}
	if v, err := c.Table(BackendModePostgres, "jobs"); err != nil || v != `"tenant"."j_jobs"` {
		t.Fatal(v, err)
	}
	c.Schema = "bad schema"
	if _, err := c.Table(BackendModePostgres, "jobs"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal("bad schema")
	}
	if v, err := c.Table(BackendModeSQLite, "jobs"); err != nil || v != `"j_jobs"` {
		t.Fatal(v, err)
	}
	for _, d := range []ScheduleDef{Every("s", 0), Every("s", time.Millisecond), {ID: "s", IntervalSeconds: 1 + int64(math.MaxInt32)},
		{ID: "s", CronExpr: "* * * * *", IntervalSeconds: 1}, {ID: "s", IntervalSeconds: 1, Timezone: "unknown"}} {
		if _, err := d.Normalize(); !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("invalid schedule accepted")
		}
	}
	for _, r := range []EnqueueRequest{
		{JobType: "a", RunAt: time.UnixMilli(-1)},
		{JobType: "a", RunAt: time.UnixMilli(100_000_000_000_000)},
		{JobType: "a", MaxAttempts: -1},
		{JobType: "a", Payload: json.RawMessage("bad")},
		{JobType: " "},
	} {
		if _, err := r.Normalize(); !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("invalid submission accepted")
		}
	}
}
