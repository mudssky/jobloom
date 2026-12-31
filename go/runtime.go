package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"
)

// RuntimeOptions controls a Loom's worker pool, scheduler and reconciler.
// Zero fields use defaults, including one worker. SchedulerOnly disables
// job workers without disabling lease recovery or scheduled executions.
type RuntimeOptions struct {
	Queue             string
	Concurrency       int
	SchedulerOnly     bool
	PollInterval      time.Duration
	SchedulerInterval time.Duration
	RescueInterval    time.Duration
	LeaderTTL         time.Duration
	LeaseDuration     time.Duration
	ShutdownTimeout   time.Duration
	WorkerMetadata    json.RawMessage
}

func (o RuntimeOptions) defaults() RuntimeOptions {
	if o.Queue == "" {
		o.Queue = "default"
	}
	if o.Concurrency == 0 {
		o.Concurrency = 1
	}
	if o.PollInterval == 0 {
		o.PollInterval = 250 * time.Millisecond
	}
	if o.SchedulerInterval == 0 {
		o.SchedulerInterval = time.Second
	}
	if o.RescueInterval == 0 {
		o.RescueInterval = 5 * time.Second
	}
	if o.LeaderTTL == 0 {
		o.LeaderTTL = 15 * time.Second
	}
	if o.LeaseDuration == 0 {
		o.LeaseDuration = DefaultLease
	}
	if o.ShutdownTimeout == 0 {
		o.ShutdownTimeout = 30 * time.Second
	}
	return o
}

func (o RuntimeOptions) validate() error {
	if !validName(o.Queue) || o.Concurrency < 1 || o.Concurrency > 4096 || o.LeaderTTL/3 < o.SchedulerInterval || o.LeaseDuration < 3*time.Millisecond {
		return ErrInvalidArgument
	}
	for _, d := range []time.Duration{o.PollInterval, o.SchedulerInterval, o.RescueInterval, o.LeaderTTL, o.LeaseDuration, o.ShutdownTimeout} {
		if d < time.Millisecond || d > 24*time.Hour {
			return ErrInvalidArgument
		}
	}
	if len(o.WorkerMetadata) > 0 && !validJSON(o.WorkerMetadata) {
		return ErrInvalidArgument
	}
	return nil
}

// WithRuntime configures the local runtime. Invalid settings fail at Start
// or execution, never during a handler's first lease renewal.
func WithRuntime(options RuntimeOptions) Option {
	return func(l *Loom) {
		if len(options.WorkerMetadata) == 0 && len(l.options.WorkerMetadata) > 0 {
			options.WorkerMetadata = l.options.WorkerMetadata
		} else if len(options.WorkerMetadata) > 0 {
			options.WorkerMetadata = bytes.Clone(options.WorkerMetadata)
		}
		l.options = options
	}
}

// WithLeaseDuration overrides the automatically renewed job and schedule
// lease duration for this instance. Valid durations are 3ms through 24h.
func WithLeaseDuration(d time.Duration) Option { return func(l *Loom) { l.options.LeaseDuration = d } }

// ObservationKind identifies a low-cardinality event without task identities.
type ObservationKind string

const (
	ObservedJob        ObservationKind = "job_settled"
	ObservedSchedule   ObservationKind = "schedule_settled"
	ObservedRescue     ObservationKind = "rescued"
	ObservedError      ObservationKind = "error"
	ObservedLeadership ObservationKind = "leadership"
)

// Observation is a public summary, not an audit record. It contains no
// payload, user identifiers, URLs, handler output or raw exception text.
type Observation struct {
	Kind            ObservationKind
	Status          JobStatus
	CacheHit        bool
	ScheduleStatus  ScheduleRunStatus
	Jobs, Schedules int
	Code            string
	Leadership      LeadershipState
}

// Observe returns a bounded, best-effort stream shared by consumers. Slow
// readers drop events and should refresh snapshots. It remains open across
// Start cycles; use a separate cancellation signal to stop the reader.
func (l *Loom) Observe() <-chan Observation { return l.events }

func (l *Loom) emit(v Observation) {
	// Every monitor reader is independent of the existing diagnostics
	// channel. Neither its consumers nor its capacity influence counters.
	if m := l.monitor.Load(); m != nil {
		m.publish(v)
	}
	select {
	case l.events <- v:
	default:
	}
}

func (l *Loom) observeError(err error) {
	if err == nil {
		return
	}
	var ce *CodedError
	code := ErrInternal.Code
	if errors.As(err, &ce) && ce != nil {
		// Third-party backends may include unbounded application codes.
		// Only the finite domain vocabulary is suitable for telemetry.
		switch ce.Code {
		case "not_found", "already_exists", "fencing_mismatch", "schedule_already_running",
			"invalid_state_transition", "rate_limited", "backend_unavailable", "registry_not_configured",
			"invalid_argument", "outcome_unknown", "unauthorized", "forbidden", "internal_error":
			code = ce.Code
		}
	} else if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		code = ErrBackendUnavailable.Code
	}
	l.emit(Observation{Kind: ObservedError, Code: code})
}

// A shutdown stops admissions first. In-flight callbacks retain their own
// cancellation domain until grace elapses; no callback can acknowledge after
// this context is forcibly cancelled.
type runGroup struct {
	admit    context.Context
	work     context.Context
	wg       sync.WaitGroup
	stopping bool // under Loom.mu; serializes manual admission against Wait
}

func (g *runGroup) launch(f func()) {
	g.wg.Add(1)
	go func() { defer g.wg.Done(); f() }()
}

// Start supervises workers, scheduler and reconciler until ctx is cancelled.
// It drains admitted work and returns nil or, on a shutdown timeout,
// ErrBackendUnavailable. Handlers must honor context cancellation: Go cannot
// forcibly interrupt host code. Unacknowledged work is recovered by lease.
func (l *Loom) Start(ctx context.Context) error {
	if !l.queues.valid() {
		return ErrInvalidArgument
	}
	if err := l.options.validate(); err != nil {
		return err
	}
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	g := &runGroup{admit: ctx, work: work}
	l.mu.Lock()
	if l.running != nil {
		l.mu.Unlock()
		return ErrAlreadyExists
	}
	l.running = g
	workers := len(l.jobHandlers) > 0 && !l.options.SchedulerOnly
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.running = nil
		l.leadership = LeadershipSingle
		l.mu.Unlock()
	}()
	if workers {
		for range l.options.Concurrency {
			g.launch(func() { l.worker(g) })
		}
	}
	var workerStore WorkerStore
	var hbDone chan struct{}
	if !l.options.SchedulerOnly {
		if ws, ok := l.backend.(WorkerStore); ok {
			workerStore = ws
			registered := false
			if ctx.Err() == nil {
				if _, err := ws.UpsertWorker(ctx, l.workerRegistration()); err != nil {
					if ctx.Err() == nil {
						l.observeError(err)
					}
				} else {
					registered = true
				}
			}
			hbDone = make(chan struct{})
			go func() {
				defer close(hbDone)
				l.workerPresence(ctx, ws, registered)
			}()
		}
	}
	g.launch(func() { l.scheduler(g) })
	g.launch(func() { l.reconciler(g) })
	<-ctx.Done()
	l.mu.Lock()
	g.stopping = true
	l.mu.Unlock()
	if hbDone != nil {
		<-hbDone
	}
	done := make(chan struct{})
	go func() { g.wg.Wait(); close(done) }()
	grace := time.NewTimer(l.options.ShutdownTimeout)
	defer grace.Stop()
	var shutdownErr error
	select {
	case <-done:
	case <-grace.C:
		cancel()
		l.observeError(ErrBackendUnavailable)
		shutdownErr = ErrBackendUnavailable
	}
	if workerStore != nil {
		deregCtx, stop := context.WithTimeout(context.Background(), min(l.options.ShutdownTimeout, 5*time.Second))
		_, err := workerStore.DeregisterWorker(deregCtx, l.instanceID)
		stop()
		if err != nil {
			l.observeError(err)
		}
	}
	return shutdownErr
}

func (l *Loom) workerRegistration() WorkerRegistration {
	l.mu.RLock()
	jobTypes := make([]string, 0, len(l.jobHandlers))
	for typ := range l.jobHandlers {
		jobTypes = append(jobTypes, typ)
	}
	l.mu.RUnlock()
	slices.Sort(jobTypes)
	var queues []string
	if l.queues != nil {
		queues = slices.Clone(l.queues.names)
	} else {
		queues = []string{l.options.Queue}
	}
	return WorkerRegistration{
		WorkerID:    l.instanceID,
		ServiceName: l.serviceName,
		Queues:      queues,
		JobTypes:    jobTypes,
		Concurrency: l.options.Concurrency,
		Metadata:    bytes.Clone(l.options.WorkerMetadata),
		Status:      WorkerStatusOnline,
		TTL:         l.options.LeaseDuration,
	}
}

func (l *Loom) workerPresence(ctx context.Context, ws WorkerStore, registered bool) {
	period := l.options.LeaseDuration / 3
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			beat, finish := context.WithTimeout(ctx, period)
			reg := l.workerRegistration()
			var err error
			if !registered {
				_, err = ws.UpsertWorker(beat, reg)
				if err == nil {
					registered = true
				}
			} else {
				_, err = ws.HeartbeatWorker(beat, reg)
				if errors.Is(err, ErrNotFound) {
					_, err = ws.UpsertWorker(beat, reg)
				}
			}
			finish()
			if err != nil && ctx.Err() == nil {
				l.observeError(err)
			}
		}
	}
}

func (l *Loom) worker(g *runGroup) {
	var wake <-chan struct{}
	queue := l.options.Queue
	if l.queues != nil {
		queue = ""
	}
	if source, ok := l.backend.(WakeupSource); ok {
		wake = source.Wakeups()
	}
	for g.admit.Err() == nil {
		n, err := l.runOnce(g.admit, g.work, queue, 1)
		if err != nil && (g.admit.Err() == nil || IsCode(err, ErrFencingMismatch.Code)) {
			l.observeError(err)
		}
		if n > 0 {
			continue
		}
		select {
		case <-g.admit.Done():
			return
		case _, open := <-wake:
			if !open {
				wake = nil
			}
		case <-time.After(l.options.PollInterval):
		}
	}
}

func (l *Loom) reconciler(g *runGroup) {
	ticker := time.NewTicker(l.options.RescueInterval)
	defer ticker.Stop()
	for g.admit.Err() == nil {
		jobs, err := l.backend.RescueExpiredLeases(g.admit)
		if err != nil && g.admit.Err() == nil {
			l.observeError(err)
		}
		var schedules []string
		if g.admit.Err() == nil && l.scheduleAvailable() {
			schedules, err = l.backend.RescueScheduleLeases(g.admit)
			if err != nil && g.admit.Err() == nil {
				l.observeError(err)
			}
		}
		if len(jobs) > 0 || len(schedules) > 0 {
			l.emit(Observation{Kind: ObservedRescue, Jobs: len(jobs), Schedules: len(schedules)})
		}
		select {
		case <-g.admit.Done():
			return
		case <-ticker.C:
		}
	}
}
