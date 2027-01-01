package redis

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func code(t *testing.T, err error, expected *jl.CodedError) {
	t.Helper()
	if !jl.IsCode(err, expected.Code) {
		t.Fatalf("got %v, want %s", err, expected.Code)
	}
}

func eventually(t *testing.T, description string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: %s", description)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func connected(t *testing.T, b *Backend, online bool) {
	t.Helper()
	eventually(t, "backend did not observe link change", func() bool {
		return b.ScheduleAvailable() == online && (online || b.status() == unreachable)
	})
}

func claim(t *testing.T, b *Backend) jl.ClaimedJob {
	t.Helper()
	items, err := b.Claim(t.Context(), jl.ClaimRequest{WorkerID: "worker"})
	check(t, err)
	if len(items) != 1 {
		t.Fatalf("expected one claim, got %d", len(items))
	}
	return items[0]
}

func complete(t *testing.T, b *Backend, c jl.ClaimedJob) {
	t.Helper()
	completed, err := b.Complete(t.Context(), c.Job.ID, c.Attempt.ID, c.Job.FencingToken, nil)
	check(t, err)
	if completed.ID != c.Job.ID || completed.Status != jl.JobStatusCompleted {
		t.Fatal("unexpected completion")
	}
}

func disposable(t *testing.T, b *Backend, priority jl.Priority, runAt time.Time) jl.Job {
	t.Helper()
	out, err := b.Enqueue(t.Context(), jl.EnqueueRequest{JobType: "fetch", Disposable: true, Priority: priority, RunAt: runAt})
	check(t, err)
	return out.Job
}

func TestC16ExplicitFallback(t *testing.T) {
	ctx := t.Context()
	_, cfg := proxied(t, config(t), false)
	if unexpected, err := Open(ctx, cfg); unexpected != nil {
		_ = unexpected.Close()
		t.Fatal("default policy admitted a disconnected backend")
	} else {
		code(t, err, jl.ErrBackendUnavailable)
	}

	cfg.Fallback = jl.FallbackMemory
	b := open(t, cfg)
	_, cleanupErr := b.Cleanup(ctx, jl.RetentionPolicy{Jobs: time.Millisecond})
	code(t, cleanupErr, jl.ErrBackendUnavailable)
	app := jl.New(jl.WithBackend(b))
	health := app.Health()
	if health.BackendMode != jl.BackendModeRedisMemoryFallback || !health.Degraded || b.ScheduleAvailable() {
		t.Fatal("fallback must be degraded, not a scheduling authority")
	}
	w := httptest.NewRecorder()
	app.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/health", nil))
	var view jl.HealthSnapshot
	check(t, json.Unmarshal(w.Body.Bytes(), &view))
	if w.Code != http.StatusOK || !view.Degraded || view.BackendMode != health.BackendMode || strings.Contains(w.Body.String(), "://") {
		t.Fatal("missing or unsafe public fallback status")
	}

	_, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "durable"})
	code(t, err, jl.ErrBackendUnavailable)
	_, err = b.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", Disposable: true, SubmissionID: "receipt"})
	code(t, err, jl.ErrBackendUnavailable)
	_, err = b.EnqueueBatch(ctx, []jl.EnqueueRequest{{JobType: "fetch", Disposable: true}})
	code(t, err, jl.ErrBackendUnavailable)
	_, err = b.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{}}})
	code(t, err, jl.ErrBackendUnavailable)
	_, err = b.TryAcquire(ctx, "scheduler", "a", time.Second)
	code(t, err, jl.ErrBackendUnavailable)
	_, err = b.ClaimScheduleRun(ctx, jl.ScheduleClaim{ScheduleID: "daily", InstanceID: "a", TriggerSource: jl.TriggerManual})
	code(t, err, jl.ErrBackendUnavailable)
	_, err = b.CacheGet(ctx, "key")
	code(t, err, jl.ErrBackendUnavailable)
	_, err = b.GetJob(ctx, "remote")
	code(t, err, jl.ErrBackendUnavailable)
	_, err = b.RetryDeadJob(ctx, "remote")
	code(t, err, jl.ErrBackendUnavailable)
	_, err = b.CancelRun(ctx, "remote")
	code(t, err, jl.ErrBackendUnavailable)

	job := disposable(t, b, jl.PriorityNormal, time.Time{})
	c := claim(t, b)
	if c.Job.ID != job.ID || b.JobCache(job.ID) != nil || b.LocalBacklog() != 1 {
		t.Fatal("local job lost its original authority")
	}
	_, err = b.JobNow(ctx, job.ID)
	check(t, err)
	complete(t, b, c)
	row, err := b.GetJob(ctx, job.ID)
	check(t, err)
	if b.LocalBacklog() != 0 || !app.Health().Degraded || row.Status != jl.JobStatusCompleted {
		t.Fatal("drain alone cannot restore connectivity")
	}
}

func TestCleanupLostReceiptDoesNotAdvanceAgain(t *testing.T) {
	cfg := config(t)
	cfg.Fallback = jl.FallbackMemory
	link, proxy := proxied(t, cfg, true)
	a, b := open(t, proxy), open(t, cfg)
	ctx := t.Context()
	for range 2 {
		j := disposable(t, b, jl.PriorityNormal, time.Time{})
		_, err := b.CancelJob(ctx, j.ID)
		check(t, err)
	}
	time.Sleep(3 * time.Millisecond)
	link.dropCleanup.Store(true)
	report, err := a.Cleanup(ctx, jl.RetentionPolicy{Jobs: time.Millisecond, Limit: 1})
	code(t, err, jl.ErrOutcomeUnknown)
	connected(t, a, true)
	rows, err := b.ListJobs(ctx, jl.JobFilter{})
	check(t, err)
	if report != (jl.CleanupReport{}) || len(rows) != 1 || link.cleanups.Load() != 1 {
		t.Fatal("unconfirmed deletion was replayed or reported")
	}
}

func TestC24StaleLeaderAfterDisconnect(t *testing.T) {
	t.Parallel()
	cfg := config(t)
	link, proxy := proxied(t, cfg, true)
	a, b := open(t, proxy), open(t, cfg)
	conformance.RunLeaderDisconnect(t, conformance.Fixture{Store: a, Peer: b},
		func(jl.LeaderGuard) { link.setOnline(false) },
		func() {
			link.setOnline(true)
			connected(t, a, true)
		},
	)
}

func TestC25LostAdmissionReply(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	link, proxy := proxied(t, cfg, true)
	proxy.Fallback = jl.FallbackMemory
	// URL preferences must not turn automatic transport replay back on.
	u, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatal("invalid local proxy URL")
	}
	query := u.Query()
	query.Set("max_retries", "4")
	u.RawQuery = query.Encode()
	proxy.URL = u.String()

	a, b := open(t, proxy), open(t, cfg)
	req := jl.EnqueueRequest{JobType: "fetch", Disposable: true, SubmissionID: "stable-receipt"}
	link.drop.Store(true)
	_, err = a.Enqueue(ctx, req)
	code(t, err, jl.ErrOutcomeUnknown)
	if link.admissions.Load() != 1 || a.LocalBacklog() != 0 {
		t.Fatal("lost reply was replayed")
	}
	j := claim(t, b)
	complete(t, b, j)
	connected(t, a, true)
	rows, err := a.ListJobs(ctx, jl.JobFilter{})
	check(t, err)
	if len(rows) != 1 || link.admissions.Load() != 1 {
		t.Fatal("reconnect replayed an uncertain admission")
	}
	out, err := a.Enqueue(ctx, req)
	check(t, err)
	if !out.Deduplicated || out.Job.ID != j.Job.ID || out.Job.Status != jl.JobStatusCompleted || out.Job.Attempts != 1 ||
		link.admissions.Load() != 2 {
		t.Fatal("explicit receipt lookup did not return the original completed job")
	}
	attempts, err := b.ListAttempts(ctx, j.Job.ID, jl.Page{})
	check(t, err)
	if len(attempts) != 1 || attempts[0].ID != j.Attempt.ID {
		t.Fatal("receipt lookup duplicated attempts")
	}

	// Even without a receipt, a lost remote reply is never grounds for a
	// local retry. An independent reader can observe the committed job.
	link.drop.Store(true)
	req.SubmissionID = ""
	_, err = a.Enqueue(ctx, req)
	code(t, err, jl.ErrOutcomeUnknown)
	rows, err = b.ListJobs(ctx, jl.JobFilter{Status: jl.JobStatusPending})
	check(t, err)
	if len(rows) != 1 || link.admissions.Load() != 3 || a.LocalBacklog() > 0 {
		t.Fatal("unsafe disposable replay after ambiguous outcome")
	}
}

func TestC26CutbackDrain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := config(t)
	link, proxy := proxied(t, cfg, false)
	proxy.Fallback = jl.FallbackMemory
	a, b := open(t, proxy), open(t, cfg)

	retry := disposable(t, a, jl.PriorityUrgent, time.Time{})
	live := disposable(t, a, jl.PriorityHigh, time.Time{})
	waiting := disposable(t, a, jl.PriorityNormal, time.Time{})
	retryAt := time.Now().Add(2 * time.Second)
	delayed := disposable(t, a, jl.PriorityNormal, retryAt.Add(400*time.Millisecond))
	one := claim(t, a)
	_, err := a.FailOrRetry(ctx, one.Job.ID, one.Attempt.ID, one.Job.FencingToken, "busy", "retry", &retryAt)
	check(t, err)
	two := claim(t, a)
	if one.Job.ID != retry.ID || two.Job.ID != live.ID || a.LocalBacklog() != 4 {
		t.Fatal("incorrect offline ownership ledger")
	}

	link.setOnline(true)
	connected(t, a, true)
	if a.Mode() != jl.BackendModeRedisMemoryFallback || a.DegradedReason() == "" {
		t.Fatal("successful probe ended degradation before drain")
	}
	fresh := disposable(t, a, jl.PriorityUrgent, time.Time{})
	remote := claim(t, b)
	if remote.Job.ID != fresh.ID || a.LocalBacklog() != 4 || a.JobCache(fresh.ID) == nil || a.JobCache(live.ID) != nil {
		t.Fatal("new submissions or old leases switched authority")
	}
	rows, err := b.ListJobs(ctx, jl.JobFilter{})
	check(t, err)
	if len(rows) != 1 || rows[0].ID != fresh.ID {
		t.Fatal("local work was copied to Redis")
	}
	check(t, a.Heartbeat(ctx, live.ID, two.Attempt.ID, two.Job.FencingToken, 30*time.Second, "local"))
	complete(t, a, two)
	third := claim(t, a)
	if third.Job.ID != waiting.ID {
		t.Fatal("pending local work was stranded")
	}
	complete(t, a, third)

	link.setOnline(false)
	connected(t, a, false)
	_, err = a.Complete(ctx, remote.Job.ID, remote.Attempt.ID, remote.Job.FencingToken, nil)
	code(t, err, jl.ErrBackendUnavailable)
	_, err = a.GetJob(ctx, fresh.ID)
	code(t, err, jl.ErrBackendUnavailable)
	_, err = a.GetJob(ctx, delayed.ID)
	check(t, err)
	_, err = a.JobNow(ctx, retry.ID)
	check(t, err)
	if a.LocalBacklog() != 2 {
		t.Fatal("lost delayed or retry work during second disconnect")
	}
	link.setOnline(true)
	connected(t, a, true)
	current, err := b.GetJob(ctx, fresh.ID)
	check(t, err)
	if a.Mode() != jl.BackendModeRedisMemoryFallback || current.Status != jl.JobStatusRunning {
		t.Fatal("remote job was settled by an offline backend")
	}
	complete(t, b, remote)
	for _, expected := range []jl.Job{retry, delayed} {
		eventually(t, "local work was stranded during drain", func() bool {
			claims, err := a.Claim(ctx, jl.ClaimRequest{WorkerID: "worker"})
			check(t, err)
			if len(claims) == 0 {
				return false
			}
			if len(claims) != 1 || claims[0].Job.ID != expected.ID {
				t.Fatal("local claim repeated or reordered")
			}
			complete(t, a, claims[0])
			return true
		})
	}
	if a.LocalBacklog() != 0 || a.Mode() != jl.BackendModeRedis || a.DegradedReason() != "" {
		t.Fatal("fallback did not clear after drain")
	}
	for store, expected := range map[*Backend]int64{a: 5, b: 1} {
		stats, err := store.QueueStats(ctx)
		check(t, err)
		if len(stats) != 1 || stats[0].Completed != expected {
			t.Fatal("incorrect merged job statistics")
		}
	}
	history, err := a.ListAttempts(ctx, live.ID, jl.Page{})
	check(t, err)
	if len(history) != 1 || history[0].Phase != "local" {
		t.Fatal("local heartbeat/history was not retained")
	}
	seen := make(map[string]bool)
	filter := jl.JobFilter{Page: jl.Page{Limit: 2}}
	for {
		rows, err := a.ListJobs(ctx, filter)
		check(t, err)
		if len(rows) == 0 {
			break
		}
		if len(rows) > 2 {
			t.Fatal("limit applied to each authority but not merged results")
		}
		for _, row := range rows {
			if seen[row.ID] || !filter.Includes(row.CreatedAt, row.ID) {
				t.Fatal("non-exclusive merged cursor")
			}
			filter.Before = &jl.PageCursor{Time: row.CreatedAt, ID: row.ID}
			seen[row.ID] = true
		}
	}
	if len(seen) != 5 {
		t.Fatal("lost history after cutback")
	}
}

func TestC26RemoteSchedulesResumeDuringLocalDrain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := config(t)
	link, proxy := proxied(t, cfg, true)
	proxy.Fallback = jl.FallbackMemory
	a, b := open(t, proxy), open(t, cfg)
	app := jl.New(jl.WithBackend(a), jl.WithRuntime(jl.RuntimeOptions{SchedulerOnly: true,
		SchedulerInterval: 25 * time.Millisecond, RescueInterval: 25 * time.Millisecond}))
	def := jl.Every("refresh", time.Hour)
	due, err := b.Now(ctx)
	check(t, err)
	_, err = b.UpsertSchedule(ctx, def, &due)
	check(t, err)
	_, err = app.RegisterSchedule(ctx, def, func(context.Context) (string, error) { return "", nil })
	check(t, err)
	link.setOnline(false)
	connected(t, a, false)
	_, err = app.TriggerScheduleNow(ctx, def.ID)
	code(t, err, jl.ErrBackendUnavailable)
	local := disposable(t, a, jl.PriorityNormal, due.Add(24*time.Hour))
	stale, err := b.ClaimScheduleRun(ctx, jl.ScheduleClaim{ScheduleID: def.ID, TriggerSource: jl.TriggerManual,
		InstanceID: "crashed", LeaseDuration: 100 * time.Millisecond})
	check(t, err)
	link.setOnline(true)
	connected(t, a, true)
	if !a.ScheduleAvailable() || !app.Health().Degraded {
		t.Fatal("redis dispatch and local degradation must be independent")
	}

	life, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- app.Start(life) }()
	eventually(t, "remote schedule blocked by unrelated delayed local work", func() bool {
		history, err := b.ListScheduleRuns(ctx, def.ID, jl.Page{})
		check(t, err)
		var failed, finished bool
		for _, row := range history {
			if row.ID == stale.ID && row.Status == jl.ScheduleRunFailed {
				failed = true
			}
			if row.ScheduledFor != nil && row.ScheduledFor.Equal(due) && row.Status == jl.ScheduleRunCompleted {
				finished = true
			}
		}
		return failed && finished && len(history) == 2
	})
	stop()
	select {
	case err := <-done:
		check(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler did not stop")
	}
	manual, err := app.TriggerScheduleNow(ctx, def.ID)
	check(t, err)
	history, err := b.ListScheduleRuns(ctx, def.ID, jl.Page{})
	check(t, err)
	if manual.Status != jl.ScheduleRunCompleted || len(history) != 3 || !app.Health().Degraded || a.LocalBacklog() != 1 {
		t.Fatal("remote recovery must not reassign or strand local work")
	}
	_, err = b.GetJob(ctx, local.ID)
	code(t, err, jl.ErrNotFound)
	_, err = a.CancelJob(ctx, local.ID)
	check(t, err)
	if app.Health().Degraded {
		t.Fatal("local drain did not end degradation")
	}
}
