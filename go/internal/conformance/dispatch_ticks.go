package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http/httptest"
	"sync/atomic"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/claimstats"
)

const intentA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const intentB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func allowDispatch(context.Context, jl.DispatchAuthorization) error { return nil }

func dispatcher(b jl.Backend) *jl.Loom {
	return jl.New(jl.WithBackend(b), jl.WithDispatchPolicy("test", allowDispatch))
}

func compactPayload(raw []byte) string {
	var b bytes.Buffer
	_ = json.Compact(&b, raw)
	return b.String()
}

func declaration(id string) jl.ScheduleDeclaration {
	return jl.ScheduleDeclaration{Definition: jl.Every(id, 10*time.Second), Target: jl.DispatchTarget{Queue: "bulk", JobType: "fetch", Payload: json.RawMessage(`{"page":1}`)}}
}

func (s *scenario) install(req jl.ScheduleDeclaration, due time.Time, paused bool) jl.ScheduleState {
	s.Helper()
	v, err := dispatcher(s.Store).DeclareSchedule(s.ctx, req)
	s.check(err)
	s.SetSchedule(v.ID, due, v.Revision, paused)
	return s.scheduleState(v.ID)
}

func automatic(v jl.ScheduleState, proof *jl.LeaderGuard) jl.ScheduleDispatch {
	next := v.NextRunAt.Add(time.Duration(v.IntervalSeconds) * time.Second)
	id := "node"
	if proof != nil {
		id = proof.HolderID
	}
	return jl.ScheduleDispatch{ScheduleID: v.ID, ExpectedRevision: v.Revision, InstanceID: id, TriggerSource: jl.TriggerSchedule,
		ScheduledFor: v.NextRunAt, NextRunAt: &next, Leader: proof}
}

func (s *scenario) deliveries(id string) []jl.ScheduleDelivery {
	s.Helper()
	rows, err := s.Peer.(jl.DispatchReader).ListScheduleDeliveries(s.ctx, id, jl.Page{Limit: 200})
	s.check(err)
	return rows
}

type tickPage struct {
	filter jl.DueScheduleFilter
	rows   []jl.ScheduleState
	work   claimstats.Due
	clocks int32
	proof  *jl.LeaderGuard
	err    error
}

// Suspend the real scheduler after the authoritative read and before its
// policy check. This never fabricates a page, clock, CAS result or proof.
type tickProbe struct {
	jl.Backend
	jl.DispatchStore
	jl.LeaderLock
	app                                *jl.Loom
	pages                              chan tickPage
	proceed                            chan struct{}
	cancel                             context.CancelFunc
	done                               chan error
	preserve                           bool
	guard                              atomic.Pointer[jl.LeaderGuard]
	clocks, inventory, wildcards       atomic.Int32
	elections, renewals                atomic.Int32
	attempts, admissions, claims, gets atomic.Int32
	failNext                           atomic.Bool
}

func (s *scenario) newProbe(b jl.Backend, policy jl.DispatchPolicy, leader bool) *tickProbe {
	p := &tickProbe{Backend: b, DispatchStore: b.(jl.DispatchStore), LeaderLock: b.(jl.LeaderLock), pages: make(chan tickPage), proceed: make(chan struct{}), done: make(chan error, 1)}
	opts := []jl.Option{jl.WithBackend(p), jl.WithRuntime(jl.RuntimeOptions{SchedulerInterval: 15 * time.Millisecond, RescueInterval: time.Minute})}
	if policy != nil {
		opts = append(opts, jl.WithDispatchPolicy("test", policy))
	}
	if leader {
		opts = append(opts, jl.WithDispatchLeadership(), jl.WithRuntime(jl.RuntimeOptions{SchedulerInterval: time.Second, LeaderTTL: 3 * time.Second, RescueInterval: time.Minute}))
	}
	p.app = jl.New(opts...)
	return p
}

func (p *tickProbe) start(s *scenario) {
	ctx, cancel := context.WithCancel(s.ctx)
	p.cancel = cancel
	s.Cleanup(func() { p.stop(s) })
	go func() { p.done <- p.app.Start(ctx) }()
}

func (p *tickProbe) stop(s *scenario) {
	s.Helper()
	if p.cancel == nil {
		return
	}
	p.cancel()
	p.cancel = nil
	select {
	case err := <-p.done:
		s.check(err)
	case <-time.After(8 * time.Second):
		s.Fatal("scheduler shutdown stalled")
	}
	s.want(p.inventory.Load() == 0 && p.wildcards.Load() == 0 && p.gets.Load() == 0, "scheduler used inventory, per-row query or wildcard claim")
}

func (p *tickProbe) page(s *scenario, n int) tickPage {
	s.Helper()
	select {
	case v := <-p.pages:
		s.check(v.err)
		if len(v.rows) != n {
			s.Fatalf("got %d due rows, want %d", len(v.rows), n)
		}
		s.want(v.filter.Limit == 64 && v.work.Rows == n, "unbounded seek or wrong page count")
		return v
	case <-time.After(8 * time.Second):
		s.Fatal("scheduler page timeout")
	}
	return tickPage{}
}

func (p *tickProbe) release() { p.proceed <- struct{}{} }
func (p *tickProbe) Now(ctx context.Context) (time.Time, error) {
	p.clocks.Add(1)
	return p.Backend.Now(ctx)
}
func (p *tickProbe) ListSchedules(context.Context) ([]jl.ScheduleState, error) {
	p.inventory.Add(1)
	return nil, jl.ErrInternal
}
func (p *tickProbe) GetSchedule(ctx context.Context, id string) (jl.ScheduleState, error) {
	p.gets.Add(1)
	return p.Backend.GetSchedule(ctx, id)
}
func (p *tickProbe) Claim(context.Context, jl.ClaimRequest) ([]jl.ClaimedJob, error) {
	p.wildcards.Add(1)
	return nil, jl.ErrInternal
}
func (p *tickProbe) ListDueSchedules(ctx context.Context, filter jl.DueScheduleFilter) ([]jl.ScheduleState, error) {
	var work claimstats.Due
	rows, err := p.DispatchStore.ListDueSchedules(claimstats.MeasureDue(ctx, &work), filter)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case p.pages <- tickPage{filter, rows, work, p.clocks.Load(), p.guard.Load(), err}:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.proceed:
		return rows, err
	}
}
func (p *tickProbe) TryAcquire(ctx context.Context, k, id string, ttl time.Duration) (*jl.LeaderGuard, error) {
	p.elections.Add(1)
	g, err := p.LeaderLock.TryAcquire(ctx, k, id, ttl)
	p.guard.Store(g)
	return g, err
}
func (p *tickProbe) Renew(ctx context.Context, g jl.LeaderGuard, ttl time.Duration) (*jl.LeaderGuard, error) {
	p.renewals.Add(1)
	current, err := p.LeaderLock.Renew(ctx, g, ttl)
	p.guard.Store(current)
	return current, err
}
func (p *tickProbe) Release(ctx context.Context, g jl.LeaderGuard) (bool, error) {
	if p.preserve {
		return false, nil
	}
	return p.LeaderLock.Release(ctx, g)
}
func (p *tickProbe) DispatchSchedule(ctx context.Context, r jl.ScheduleDispatch) (jl.ScheduleDelivery, error) {
	p.attempts.Add(1)
	if p.failNext.Swap(false) {
		return jl.ScheduleDelivery{}, jl.ErrOutcomeUnknown
	}
	v, err := p.DispatchStore.DispatchSchedule(ctx, r)
	if err == nil {
		p.admissions.Add(1)
	}
	return v, err
}
func (p *tickProbe) ClaimScheduleRun(ctx context.Context, r jl.ScheduleClaim) (jl.ScheduleRun, error) {
	p.claims.Add(1)
	return p.Backend.ClaimScheduleRun(ctx, r)
}

func enqueueCompetition(s *scenario) {
	due := s.now().Add(-25 * time.Second)
	s.install(declaration("s"), due, false)
	_, err := s.controls().PauseQueue(s.ctx, "bulk")
	s.check(err)
	a, b := s.newProbe(s.Store, allowDispatch, false), s.newProbe(s.Peer, allowDispatch, false)
	a.start(s)
	b.start(s)
	for _, p := range []*tickProbe{a, b} {
		row := p.page(s, 1).rows[0]
		s.want(row.Revision == 1 && row.NextRunAt.Equal(due), "different occurrence observations")
	}
	race(a.release, b.release)
	a.page(s, 0)
	b.page(s, 0)
	a.stop(s)
	b.stop(s)
	s.want(a.attempts.Load()+b.attempts.Load() == 2 && a.admissions.Load()+b.admissions.Load() == 1, "two ticks did not race a single CAS")
	s.want(len(s.reserve("bulk", 1, time.Minute)) == 0, "paused queue leaked dispatch")
	_, err = s.controls().ResumeQueue(s.ctx, "bulk")
	s.check(err)
	work := s.reserve("bulk", 1, time.Minute)
	s.want(len(work) == 1 && compactPayload(work[0].Job.Payload) == `{"page":1}`, "wrong admitted Job")
	s.fail(work[0], nil)
	rows := s.deliveries("s")
	state := s.scheduleState("s")
	s.want(len(rows) == 1 && rows[0].ScheduleID == "s" && rows[0].JobID == work[0].Job.ID && rows[0].JobStatus == jl.JobStatusDead &&
		rows[0].Outcome == jl.DispatchEnqueued && rows[0].ScheduledFor.Equal(due) && rows[0].Revision == 1 && state.RunningRunID == "" &&
		state.ConsecutiveFailures == 0 && state.NextRunAt.Equal(due.Add(30*time.Second)) && state.LastStatus == jl.ScheduleRunCompleted,
		"failed Job rewrote a delivery or missed ticks were replayed")
	s.totals(1, 0)
}

func idleLeader(s *scenario) {
	d := declaration("s")
	d.Definition.Mode = jl.ScheduleModeLeader
	base := s.now()
	row := s.install(d, base.Add(4*time.Second), false)
	p := s.newProbe(s.Store, allowDispatch, true)
	p.preserve = true
	p.start(s)
	first := p.page(s, 0)
	s.want(first.proof != nil && first.proof.ExpiresAt.Sub(first.filter.Cutoff) > 2500*time.Millisecond, "missing first scheduler term")
	if s.AdvanceTo != nil {
		s.at(base.Add(time.Second))
	}
	p.release()
	second := p.page(s, 0)
	p.stop(s)
	old := first.proof
	s.want(second.proof != nil && second.proof.Generation == old.Generation && second.proof.ExpiresAt.After(old.ExpiresAt) && p.renewals.Load() == 1, "empty sweep did not renew")
	peer := s.Peer.(jl.LeaderLock)
	s.at(old.ExpiresAt.Add(time.Millisecond))
	current, err := peer.TryAcquire(s.ctx, "scheduler", "other", 3*time.Second)
	s.check(err)
	s.want(current == nil, "renewed generation stolen")
	s.at(second.proof.ExpiresAt)
	_, err = s.Store.(jl.DispatchStore).DispatchSchedule(s.ctx, automatic(row, old))
	s.code(err, "fencing_mismatch")
	deadline := time.Now().Add(3 * time.Second)
	for current == nil && time.Now().Before(deadline) {
		current, err = peer.TryAcquire(s.ctx, "scheduler", "other", 3*time.Second)
		s.check(err)
		if current == nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
	s.want(current != nil && current.Generation > old.Generation, "expired term not replaced")
	_, err = s.Store.(jl.DispatchStore).DispatchSchedule(s.ctx, automatic(row, old))
	s.code(err, "fencing_mismatch")
	v, err := s.Peer.(jl.DispatchStore).DispatchSchedule(s.ctx, automatic(row, current))
	s.check(err)
	s.want(v.Outcome == jl.DispatchEnqueued && len(s.history("s")) == 1, "current scheduler proof did not deliver")
	s.totals(1, 0)
}

func manualIdentity(s *scenario) {
	d := declaration("s")
	d.Definition.Mode = jl.ScheduleModeLeader
	start := s.install(d, s.now().Add(5*time.Second), true)
	a, b := dispatcher(s.Store), dispatcher(s.Peer)
	var x, y jl.ScheduleDelivery
	var e1, e2 error
	race(func() { x, e1 = a.DispatchScheduleNow(s.ctx, "s", 1, intentA) }, func() { y, e2 = b.DispatchScheduleNow(s.ctx, "s", 1, intentA) })
	s.check(e1)
	s.check(e2)
	s.want(x.ID == "srun_"+intentA && x.ID == y.ID && x.JobID == y.JobID && x.ScheduledFor == nil, "duplicate manual intent")
	first := s.reserve("bulk", 1, time.Minute)
	s.want(len(first) == 1 && first[0].Job.ID == x.JobID, "wrong first Job")
	again, err := a.DispatchScheduleNow(s.ctx, "s", 1, intentA)
	s.check(err)
	s.want(again.ID == x.ID && again.JobID == x.JobID && again.JobStatus == jl.JobStatusRunning, "retained identity not reused")
	second, err := b.DispatchScheduleNow(s.ctx, "s", 1, intentB)
	s.check(err)
	next := s.reserve("bulk", 1, time.Minute)
	state := s.scheduleState("s")
	s.want(len(next) == 1 && next[0].Job.ID == second.JobID && second.JobID != x.JobID && len(s.deliveries("s")) == 2 &&
		state.Paused && state.RunningRunID == "" && state.NextRunAt.Equal(*start.NextRunAt) && state.LastScheduledFor == nil, "manual intent moved cursor or blocked independent Job")
	z := declaration("other")
	_, err = a.DeclareSchedule(s.ctx, z)
	s.check(err)
	_, err = a.DispatchScheduleNow(s.ctx, "other", 1, intentA)
	s.code(err, "already_exists")
	s.totals(2, 0)
}

func deliveryDedup(s *scenario) {
	due := s.now()
	add := func(id, key, typ string) jl.ScheduleState {
		r := declaration(id)
		r.Target.DedupKey, r.Target.JobType = key, typ
		return s.install(r, due, false)
	}
	fire := func(st jl.ScheduleState, code string) jl.ScheduleDelivery {
		v, err := s.Peer.(jl.DispatchStore).DispatchSchedule(s.ctx, automatic(st, nil))
		if code != "" {
			s.code(err, code)
			s.want(s.scheduleState(st.ID).NextRunAt.Equal(due) && len(s.deliveries(st.ID)) == 0, "incompatible owner consumed occurrence")
		} else {
			s.check(err)
		}
		return v
	}
	j := s.enqueue(jl.EnqueueRequest{Queue: "bulk", Priority: -10, DedupKey: "shared", RunAt: due.Add(5 * time.Second), Payload: json.RawMessage(`{"page":2}`)}).Job
	v := fire(add("s", "shared", "fetch"), "")
	fire(add("other", "shared", "convert"), "already_exists")
	after := s.job(j.ID)
	s.want(v.JobID == j.ID && v.Outcome == jl.DispatchDeduplicated && after.Priority == j.Priority && after.RunAt.Equal(j.RunAt) &&
		after.Attempts == 0 && compactPayload(after.Payload) == compactPayload(j.Payload), "dedup hit changed active owner")
	s.totals(1, 0)
	s.run(jl.SubmitRunRequest{Queue: "bulk", Items: []jl.SubmitRunItem{{DedupKey: "bound"}}})
	fire(add("bound", "bound", "fetch"), "already_exists")
	expiry := s.now().Add(150 * time.Millisecond)
	s.enqueue(jl.EnqueueRequest{Queue: "bulk", DedupKey: "late", ExpiresAt: &expiry})
	s.at(expiry)
	fire(add("expired", "late", "fetch"), "already_exists")
	s.at(s.now().Add(2 * time.Millisecond))
	_, err := s.Store.(jl.RetentionStore).Cleanup(s.ctx, jl.RetentionPolicy{ScheduleRuns: time.Millisecond})
	s.check(err)
	s.want(len(s.deliveries("s")) == 0, "receipt retained after explicit history cleanup")
	app := dispatcher(s.Store)
	_, err = app.UnregisterSchedule(s.ctx, "s", 1)
	s.check(err)
	if s.AdvanceTo != nil {
		s.at(due.Add(-time.Hour))
	}
	r := declaration("s")
	r.ExpectedRevision = 2
	next, err := app.DeclareSchedule(s.ctx, r)
	s.check(err)
	s.want(next.Schedule.NextRunAt.After(due) && s.scheduleState("s").LastScheduledFor.Equal(due), "history trimming rewound high-water cursor")
}

func retireRace(s *scenario) {
	a, b := dispatcher(s.Store), s.Peer.(jl.DispatchStore)
	for i, order := range []string{"retire", "fire", "race"} {
		id := "s" + order
		r := declaration(id)
		r.Definition = jl.Every(id, 2*time.Second)
		_, err := a.DeclareSchedule(s.ctx, r)
		s.check(err)
		if s.AdvanceTo != nil {
			s.at(s.now().Add(100 * time.Millisecond))
		}
		r.Definition = jl.Every(id, time.Second)
		r.ExpectedRevision = 1
		_, err = a.DeclareSchedule(s.ctx, r)
		s.check(err)
		stale := s.scheduleState(id)
		for _, revision := range []int64{2, 3} {
			x, e := a.SetSchedulePaused(s.ctx, id, revision, true)
			s.check(e)
			s.want(x.Revision == 3 && x.Schedule.Paused, "pause not idempotent")
		}
		tomb, err := a.UnregisterSchedule(s.ctx, id, 3)
		s.check(err)
		s.want(tomb.Deleted && tomb.Revision == 4 && tomb.Schedule == nil, "missing tombstone")
		r.ExpectedRevision = 0
		_, err = a.DeclareSchedule(s.ctx, r)
		s.code(err, "invalid_state_transition")
		r.ExpectedRevision = 4
		v, err := a.DeclareSchedule(s.ctx, r)
		s.check(err)
		s.want(v.Revision == 5 && !v.Schedule.Paused, "recreation did not reset controls")
		_, err = a.SetSchedulePaused(s.ctx, id, 3, true)
		s.code(err, "invalid_state_transition")
		_, err = a.UnregisterSchedule(s.ctx, id, 3)
		s.code(err, "invalid_state_transition")
		_, err = a.DeclareSchedule(s.ctx, r)
		s.code(err, "invalid_state_transition")
		due := s.now()
		s.SetSchedule(id, due, 5, false)
		stale.NextRunAt = &due
		_, err = b.DispatchSchedule(s.ctx, automatic(stale, nil))
		s.code(err, "invalid_state_transition")
		fresh := s.scheduleState(id)
		var fireErr, removeErr error
		fire := func() { _, fireErr = b.DispatchSchedule(s.ctx, automatic(fresh, nil)) }
		remove := func() { _, removeErr = a.UnregisterSchedule(s.ctx, id, 5) }
		switch i {
		case 0:
			remove()
			fire()
		case 1:
			fire()
			remove()
		default:
			race(fire, remove)
		}
		s.check(removeErr)
		t := s.scheduleState(id)
		s.want(t.Deleted && t.Revision == 6, "retirement did not serialize")
		rows := s.deliveries(id)
		if fireErr == nil {
			s.want(i != 0 && len(rows) == 1 && s.job(rows[0].JobID).Status == jl.JobStatusPending, "lost accepted Job")
		} else {
			s.code(fireErr, "invalid_state_transition")
			s.want(i != 1 && len(rows) == 0, "orphan delivery")
		}
	}
	s.totals(1+len(s.deliveries("srace")), 0)
	overflow := s.install(declaration("overflow"), s.now(), false)
	s.SetSchedule(overflow.ID, *overflow.NextRunAt, math.MaxInt32, false)
	_, err := a.UnregisterSchedule(s.ctx, overflow.ID, math.MaxInt32)
	s.code(err, "invalid_state_transition")
	_, err = a.SetSchedulePaused(s.ctx, overflow.ID, math.MaxInt32, true)
	s.code(err, "invalid_state_transition")
	s.want(!s.scheduleState(overflow.ID).Paused, "revision overflow mutated state")
}

func retireCallback(s *scenario) {
	before, after := s.newProbe(s.Store, nil, false), s.newProbe(s.Peer, nil, false)
	var old, fresh atomic.Int32
	def := jl.Every("cb", time.Second)
	fn := func(context.Context) (string, error) { old.Add(1); return "", nil }
	x, err := before.app.RegisterSchedule(s.ctx, def, fn)
	s.check(err)
	y, err := before.app.RegisterSchedule(s.ctx, def, fn)
	s.check(err)
	s.want(x.Revision == 1 && y.Revision == 1 && y.NextRunAt.Equal(*x.NextRunAt), "idempotent registration moved cursor")
	run, err := s.Store.ClaimScheduleRun(s.ctx, jl.ScheduleClaim{ScheduleID: "cb", TriggerSource: jl.TriggerManual, InstanceID: "prior", LeaseDuration: time.Minute})
	s.check(err)
	admin := dispatcher(s.Peer)
	_, err = admin.UnregisterSchedule(s.ctx, "cb", 1)
	s.code(err, "schedule_already_running")
	_, err = s.Store.FinishScheduleRun(s.ctx, run.Owner(), jl.ScheduleRunCompleted, "", "")
	s.check(err)
	// Hold the old process after reading revision 1, before claiming it.
	s.SetSchedule("cb", s.now(), 1, false)
	before.start(s)
	before.page(s, 1)
	s.want(before.gets.Swap(0) == 1, "expected one old binding preflight")
	_, err = admin.UnregisterSchedule(s.ctx, "cb", 1)
	s.check(err)
	_, err = before.app.RegisterSchedule(s.ctx, def, fn)
	s.code(err, "invalid_state_transition")
	swap := declaration("cb")
	swap.ExpectedRevision = 2
	_, err = admin.DeclareSchedule(s.ctx, swap)
	s.code(err, "invalid_state_transition")
	v, err := after.app.RegisterScheduleAtRevision(s.ctx, def, func(context.Context) (string, error) { fresh.Add(1); return "", nil }, 2)
	s.check(err)
	s.want(v.Revision == 3, "callback revision not advanced")
	_, err = before.app.RegisterSchedule(s.ctx, jl.Every("cb", 2*time.Second), fn)
	s.code(err, "invalid_state_transition")
	s.SetSchedule("cb", s.now(), 3, false)
	before.release()
	before.page(s, 1)
	before.release()
	before.page(s, 1)
	before.stop(s)
	claims := before.claims.Load()
	s.want(claims == 1, "only the in-flight old page may try a fenced claim")
	// An old process restarting after recreation must fail before even
	// requesting the first page, not merely skip this occurrence.
	ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
	defer cancel()
	started := make(chan struct{})
	s.code(before.app.StartWithReady(ctx, started), "invalid_state_transition")
	select {
	case <-started:
		s.want(false, "stale startup signalled success")
	default:
	}
	s.want(before.claims.Load() == claims, "stale startup attempted a claim")
	_, err = before.app.TriggerScheduleNow(s.ctx, "cb")
	s.code(err, "invalid_state_transition")
	after.start(s)
	after.page(s, 1)
	s.want(after.gets.Swap(0) == 1, "expected one preflight read")
	after.release()
	after.page(s, 0)
	after.stop(s)
	s.want(old.Load() == 0 && fresh.Load() == 1 && len(s.history("cb")) == 2, "old callback reclaimed a retired name or history lost")
	s.totals(0, 0)
}

func dueCursor(s *scenario) {
	due := s.now()
	var calls atomic.Int32
	p := s.newProbe(s.Store, func(_ context.Context, a jl.DispatchAuthorization) error {
		if a.ScheduleID != "s0065" {
			return jl.ErrForbidden
		}
		return nil
	}, false)
	for i := range 66 {
		id := fmt.Sprintf("s%04d", i)
		if i >= 20 && i < 42 || i == 65 {
			s.install(declaration(id), due, false)
			continue
		}
		row := s.schedule(id, false, 10*time.Second, due)
		if i >= 42 {
			_, err := p.app.RegisterSchedule(s.ctx, row.ScheduleDef, func(context.Context) (string, error) { calls.Add(1); return "", nil })
			s.check(err)
			if i < 64 {
				_, err = s.Store.ClaimScheduleRun(s.ctx, jl.ScheduleClaim{ScheduleID: id, InstanceID: "prior", TriggerSource: jl.TriggerManual, LeaseDuration: time.Minute})
				s.check(err)
			}
		}
	}
	future := due.Add(time.Minute)
	if s.AddFuture != nil {
		s.AddFuture(future)
	} else {
		for i := range 4096 {
			s.schedule(fmt.Sprintf("future%d", i), false, 10*time.Second, future)
		}
	}
	p.clocks.Store(0)
	p.start(s)
	a := p.page(s, 64)
	s.want(p.gets.Swap(0) == 23, "only local callbacks should be checked at startup")
	s.want(a.rows[63].ID == "s0063" && a.filter.After == nil && a.clocks == 1, "first due page order")
	if s.AdvanceTo != nil {
		s.at(due.Add(time.Millisecond))
	}
	p.release()
	b := p.page(s, 2)
	if s.ExplainDue != nil {
		s.ExplainDue(b.work)
	}
	s.want(b.rows[0].ID == "s0064" && b.rows[1].ID == "s0065" && b.filter.After.ID == "s0063" && b.filter.Cutoff.Equal(a.filter.Cutoff) &&
		b.clocks == 1 && p.claims.Load() == 0 && p.attempts.Load() == 0, "blocked prefix fetched individual rows or resampled cutoff")
	if s.AdvanceTo != nil {
		s.at(due.Add(2 * time.Millisecond))
	}
	p.release()
	c := p.page(s, 64)
	s.want(c.rows[0].ID == "s0000" && c.filter.After == nil && c.filter.Cutoff.After(a.filter.Cutoff) && c.clocks == 4, "short page did not reset sweep")
	p.release()
	empty := p.page(s, 0)
	s.want(empty.filter.After.ID == "s0063" && empty.filter.Cutoff.Equal(c.filter.Cutoff), "exact page multiple wrapped into a new sweep")
	p.release()
	again := p.page(s, 64)
	s.want(again.filter.After == nil, "empty continuation did not reset")
	p.stop(s)
	s.want(calls.Load() == 1 && p.claims.Load() == 1 && p.attempts.Load() == 1 && len(s.deliveries("s0065")) == 1, "prefix hid eligible tail")
	for i, v := range []tickPage{a, b, c, empty, again} {
		if s.Store.Mode() == jl.BackendModeMemory {
			s.want(v.work.Seeks == 1 && v.work.Statements == 0, "unordered memory discovery")
		} else {
			s.want(v.work.Statements == 1, "multiple storage page requests")
		}
		s.Logf("tick=%d pages=1 rows=%d statements=%d total_clock_reads=%d", i+1, len(v.rows), v.work.Statements, v.clocks)
	}
	if s.ObserveDue != nil {
		stop := s.ObserveDue()
		rows, err := s.Peer.(jl.DispatchStore).ListDueSchedules(s.ctx, a.filter)
		stats := stop()
		s.check(err)
		s.want(stats.Lookups == 1 && stats.Candidates == len(rows) && len(rows) == 64, "unbounded Redis seek")
		s.Logf("Redis ZRANGEBYLEX seeks=%d records=%d", stats.Lookups, stats.Candidates)
	}
	w := httptest.NewRecorder()
	dispatcher(s.Peer).HTTPHandler().ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/schedules", nil))
	var view struct {
		Schedules []jl.ScheduleState `json:"schedules"`
	}
	s.check(json.Unmarshal(w.Body.Bytes(), &view))
	s.want(w.Code == 200 && len(view.Schedules) == 4162, "Ops inventory was truncated")
	n := 0
	for _, v := range view.Schedules {
		if v.ID[:1] == "f" {
			n++
			s.want(v.NextRunAt.Equal(future) && v.LastRunAt == nil, "future row changed")
		}
	}
	s.want(n == 4096, "future rows missing")
	// Move a definition from the future behind an existing exclusive cursor.
	d := s.Store.(jl.DispatchStore)
	first, err := d.ListDueSchedules(s.ctx, jl.DueScheduleFilter{Cutoff: s.now()})
	s.check(err)
	s.SetSchedule("future0", due, 1, false)
	filter := jl.DueScheduleFilter{Cutoff: s.now(), After: &jl.PageCursor{Time: due, ID: first[63].ID}}
	rows, err := d.ListDueSchedules(s.ctx, filter)
	s.check(err)
	s.want(len(rows) == 0, "cursor wrapped")
	filter.After = nil
	rows, err = d.ListDueSchedules(s.ctx, filter)
	s.check(err)
	s.want(rows[0].ID == "future0", "new sweep missed moved row")
	for _, limit := range []int{-1, 65} {
		_, err = d.ListDueSchedules(s.ctx, jl.DueScheduleFilter{Cutoff: s.now(), Limit: limit})
		s.code(err, "invalid_argument")
	}
	app := dispatcher(s.Store)
	_, err = app.SetSchedulePaused(s.ctx, "s0020", 1, true)
	s.check(err)
	checkIndex := func(expected bool) {
		rows, err := d.ListDueSchedules(s.ctx, filter)
		s.check(err)
		found := false
		for _, v := range rows {
			if v.ID == "s0020" {
				found = true
			}
		}
		s.want(found == expected, "index did not track lifecycle")
	}
	checkIndex(false)
	_, err = app.SetSchedulePaused(s.ctx, "s0020", 2, false)
	s.check(err)
	checkIndex(true)
	_, err = app.UnregisterSchedule(s.ctx, "s0020", 3)
	s.check(err)
	checkIndex(false)
	r := declaration("s0020")
	r.ExpectedRevision = 4
	s.install(r, due, false)
	checkIndex(true)
}

func mixedDispatch(s *scenario) {
	now := s.now()
	for _, id := range []string{"left", "right"} {
		s.schedule(id, false, 10*time.Second, now)
	}
	s.install(declaration("s"), now, false)
	var permit atomic.Bool
	policy := func(_ context.Context, a jl.DispatchAuthorization) error {
		if permit.Load() && a.ScheduleID == "s" && string(a.Target.Payload) == `{"page":1}` {
			return nil
		}
		return jl.ErrForbidden
	}
	denied := s.newProbe(s.Peer, policy, false)
	denied.start(s)
	denied.page(s, 3)
	denied.release()
	denied.page(s, 3)
	denied.stop(s)
	_, err := denied.app.DispatchScheduleNow(s.ctx, "s", 1, intentA)
	s.code(err, "forbidden")
	a, b := s.newProbe(s.Store, nil, false), s.newProbe(s.Peer, nil, false)
	var calls atomic.Int32
	started := make(chan struct{}, 2)
	bind := func(p *tickProbe, id string) {
		_, err := p.app.RegisterSchedule(s.ctx, jl.Every(id, 10*time.Second), func(context.Context) (string, error) { calls.Add(1); started <- struct{}{}; return "", nil })
		s.check(err)
		p.start(s)
		p.page(s, 3)
		s.want(p.gets.Swap(0) == 1, "expected one local callback preflight")
	}
	bind(a, "left")
	bind(b, "right")
	race(a.release, b.release)
	for range 2 {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			s.Fatal("callback not started")
		}
	}
	a.stop(s)
	b.stop(s)
	s.want(calls.Load() == 2 && a.claims.Load() == 1 && b.claims.Load() == 1 && len(s.history("left")) == 1 && len(s.history("right")) == 1, "heterogeneous callback registration leaked")
	allowed := s.newProbe(s.Store, policy, false)
	allowed.start(s)
	allowed.page(s, 1)
	permit.Store(true)
	allowed.release()
	allowed.page(s, 0)
	allowed.stop(s)
	s.totals(1, 0)
	s.want(allowed.admissions.Load() == 1 && a.elections.Load()+b.elections.Load()+allowed.elections.Load()+denied.elections.Load() == 0, "CAS elected a leader or consumed a denied occurrence")
	s.SetSchedule("s", s.now().Add(time.Millisecond), 1, false)
	s.at(s.now().Add(2 * time.Millisecond))
	stale := s.newProbe(s.Peer, policy, false)
	stale.start(s)
	stale.page(s, 1)
	_, err = dispatcher(s.Store).SetSchedulePaused(s.ctx, "s", 1, true)
	s.check(err)
	stale.release()
	stale.page(s, 0)
	stale.stop(s)
	s.want(stale.attempts.Load() == 1 && stale.admissions.Load() == 0, "stale discovery admitted")
	_, err = dispatcher(s.Store).SetSchedulePaused(s.ctx, "s", 2, false)
	s.check(err)
	stop := s.newProbe(s.Store, policy, false)
	stop.start(s)
	stop.page(s, 1)
	stop.stop(s)
	s.want(stop.attempts.Load() == 0, "shutdown admitted next operation")
	unindexed := struct{ jl.Backend }{s.Store}
	callbacks := jl.New(jl.WithBackend(unindexed))
	_, err = callbacks.RegisterSchedule(s.ctx, jl.Every("unsupported", 10*time.Second), func(context.Context) (string, error) { return "", nil })
	s.code(err, "backend_unavailable")
	_, err = s.Peer.GetSchedule(s.ctx, "unsupported")
	s.code(err, "not_found")
	unsupported := dispatcher(unindexed)
	_, err = unsupported.DeclareSchedule(s.ctx, declaration("unsupported"))
	s.code(err, "backend_unavailable")
	s.code(unsupported.Start(s.ctx), "backend_unavailable")
	s.totals(1, 0)
	// A lost result ends this pass; inspect only the unread tail on the
	// next tick rather than retrying or skipping the rest of this page.
	late := s.now()
	s.install(declaration("tail"), late, false)
	fault := s.newProbe(s.Store, allowDispatch, false)
	fault.failNext.Store(true)
	fault.start(s)
	full := fault.page(s, 2)
	fault.release()
	tail := fault.page(s, 1)
	s.want(tail.rows[0].ID == "tail" && tail.filter.After.ID == "s" && tail.filter.Cutoff.Equal(full.filter.Cutoff) && fault.attempts.Load() == 1 && fault.admissions.Load() == 0, "uncertain result retried or unread tail lost")
	fault.stop(s)
}
