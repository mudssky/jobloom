package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

func (o RuntimeOptions) defaultsFor(b Backend) RuntimeOptions {
	if o.Queue == "" {
		o.Queue = "default"
	}
	if o.Concurrency == 0 {
		o.Concurrency = 1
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
	defaultPoll := 250 * time.Millisecond
	defaultSched := time.Second
	if b != nil {
		switch b.Mode() {
		case BackendModeSQLite:
			defaultPoll = 750 * time.Millisecond
			defaultSched = 2 * time.Second
		case BackendModePostgres:
			defaultSched = 2 * time.Second
			if src, ok := b.(WakeupSource); ok && src.Wakeups() != nil {
				defaultPoll = 2 * time.Second
			} else {
				defaultPoll = time.Second
			}
		case BackendModeRedis, BackendModeRedisMemoryFallback:
			defaultPoll = 500 * time.Millisecond
			defaultSched = 2 * time.Second
		}
	}
	if o.PollInterval == 0 {
		o.PollInterval = defaultPoll
	}
	if o.SchedulerInterval == 0 {
		o.SchedulerInterval = defaultSched
	}
	return o
}

func (o RuntimeOptions) validate() error {
	if !validName(o.Queue) || o.Concurrency < 1 || o.Concurrency > 4096 || o.LeaseDuration < 3*time.Millisecond {
		return ErrInvalidArgument
	}
	for _, d := range []time.Duration{o.PollInterval, o.SchedulerInterval, o.RescueInterval, o.LeaderTTL, o.LeaseDuration, o.ShutdownTimeout} {
		if d < time.Millisecond || d > 24*time.Hour {
			return ErrInvalidArgument
		}
	}
	if o.LeaderTTL < 3*o.SchedulerInterval {
		return fmt.Errorf("%w: LeaderTTL must be at least %s (3 × SchedulerInterval %s)",
			ErrInvalidArgument, 3*o.SchedulerInterval, o.SchedulerInterval)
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
	stopping bool         // under Loom.mu; serializes manual admission against Wait
	scan     scanProgress // under Loom.mu; never shared across starts

	// A pool belongs to one Start cycle. A late handler from a timed-out
	// shutdown must not release a slot in a subsequent pool. All fields
	// below except the immutable wake channel are protected by Loom.mu.
	workers                  bool
	spawned, inFlight, limit int
	draining                 bool
	poll, schedule           time.Duration
	changed, available       chan struct{}
	scheduleChanged          chan struct{}
	rolesChanged             chan struct{}
	wake                     chan struct{}
}

func (g *runGroup) launch(f func()) {
	g.wg.Add(1)
	go func() { defer g.wg.Done(); f() }()
}

// Start checks the local callback revisions before publishing worker presence
// or starting any loops. A stale binding returns ErrInvalidTransition.
// It then supervises workers, scheduler and reconciler until ctx is cancelled.
// It drains admitted work and returns nil or, on a shutdown timeout,
// ErrBackendUnavailable. Handlers must honor context cancellation: Go cannot
// forcibly interrupt host code. Unacknowledged work is recovered by lease.
func (l *Loom) Start(ctx context.Context) error {
	return l.StartWithReady(ctx, nil)
}

// StartWithReady runs Start and closes started once preflight has passed and
// the configured loops have launched. Supply a fresh channel for each call;
// only the runtime may close it. A nil channel disables notification.
// Startup failure or cancellation before launch leaves the channel open.
// Also wait for the return value: startup does not imply continued health,
// leadership or successful worker registration.
func (l *Loom) StartWithReady(ctx context.Context, started chan<- struct{}) error {
	if reader, ok := l.backend.(interface{ ReadOnly() bool }); ok && reader.ReadOnly() {
		return ErrForbidden
	}
	if l.dispatchLeader && l.dispatchPolicy == nil {
		return ErrForbidden
	}
	if l.dispatchPolicy != nil {
		if _, err := l.dispatchStore(); err != nil {
			return err
		}
		if l.dispatchLeader {
			if _, ok := l.backend.(LeaderLock); !ok {
				return ErrBackendUnavailable
			}
		}
	}
	if !l.queues.valid() {
		return ErrInvalidArgument
	}
	if err := l.options.validate(); err != nil {
		return err
	}
	if m := l.maintenance; m != nil {
		if _, err := l.validateMaintenance(m.interval, m.policy); err != nil {
			return err
		}
	}
	if err := l.checkScheduleBindings(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	g := &runGroup{
		admit: ctx, work: work, limit: l.options.Concurrency, poll: l.options.PollInterval, schedule: l.options.SchedulerInterval,
		changed: make(chan struct{}), scheduleChanged: make(chan struct{}, 1), rolesChanged: make(chan struct{}, 1), wake: make(chan struct{}, 1),
	}
	l.mu.Lock()
	if l.running != nil {
		l.mu.Unlock()
		return ErrAlreadyExists
	}
	l.running = g
	g.workers = len(l.jobHandlers) > 0 && !l.options.SchedulerOnly
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.running = nil
		l.leadership = LeadershipSingle
		l.mu.Unlock()
	}()
	_, configs := l.backend.(ConfigReader)
	previous := make(map[string]EffectiveConfig)
	if configs {
		l.syncConfigsOnce(g, previous)
	}
	workerStore, _ := l.backend.(WorkerStore)
	var hbDone chan struct{}
	// Only deregister if registration was attempted: the initial config read
	// may have been cancelled while waiting on the same exhausted pool.
	if workerStore != nil && !l.options.SchedulerOnly && ctx.Err() == nil {
		_, err := workerStore.UpsertWorker(ctx, l.workerRegistration(g))
		if err != nil && ctx.Err() == nil {
			l.observeError(err)
		}
		hbDone = make(chan struct{})
		go func() {
			defer close(hbDone)
			l.workerPresence(g, workerStore, err == nil)
		}()
	}
	l.mu.Lock()
	l.ensureWorkers(g)
	l.mu.Unlock()
	// Consume each backend hint once. Workers must not steal a config
	// notification from the watcher while waiting for new jobs.
	if configs {
		g.launch(func() { l.configWatcher(g, previous) })
	}
	g.launch(func() { l.scheduler(g) })
	g.launch(func() { l.reconciler(g) })
	if m := l.maintenance; m != nil {
		g.launch(func() {
			if err := l.RunCleanup(ctx, m.interval, m.policy); err != nil && ctx.Err() == nil {
				l.observeError(err)
			}
		})
	}
	if started != nil && ctx.Err() == nil {
		close(started)
	}
	<-ctx.Done()
	l.mu.Lock()
	g.stopping = true
	l.mu.Unlock()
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
	if hbDone != nil {
		// Do not let a slow heartbeat extend the grace for handlers, but
		// never race a still pending presence write with deregistration.
		<-hbDone
		deregCtx, stop := context.WithTimeout(context.Background(), min(l.options.ShutdownTimeout, 5*time.Second))
		_, err := workerStore.DeregisterWorker(deregCtx, l.instanceID)
		stop()
		if err != nil {
			l.observeError(err)
		}
	}
	return shutdownErr
}

func (l *Loom) workerRegistration(g *runGroup) WorkerRegistration {
	l.mu.RLock()
	conc, draining := g.limit, g.draining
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
	status := WorkerStatusOnline
	if draining {
		status = WorkerStatusDraining
	}
	return WorkerRegistration{
		WorkerID:    l.instanceID,
		ServiceName: l.serviceName,
		Queues:      queues,
		JobTypes:    jobTypes,
		Concurrency: conc,
		Metadata:    bytes.Clone(l.options.WorkerMetadata),
		Status:      status,
		TTL:         l.options.LeaseDuration.Truncate(time.Millisecond),
	}
}

func (l *Loom) workerPresence(g *runGroup, ws WorkerStore, registered bool) {
	ctx := g.admit
	period := l.options.LeaseDuration / 3
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			beat, finish := context.WithTimeout(ctx, period)
			reg := l.workerRegistration(g)
			var err error
			if !registered {
				_, err = ws.UpsertWorker(beat, reg)
				if err == nil {
					registered = true
				}
			} else {
				_, err = ws.HeartbeatWorker(beat, reg)
				if errors.Is(err, ErrNotFound) && ctx.Err() == nil {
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

// Called with Loom.mu held, before shutdown can begin waiting for workers.
func (l *Loom) ensureWorkers(g *runGroup) {
	for g.workers && !g.stopping && g.spawned < g.limit {
		slot := g.spawned
		g.spawned++
		g.launch(func() { l.worker(g, slot) })
	}
}

func (l *Loom) syncConfigsOnce(g *runGroup, previous map[string]EffectiveConfig) {
	ctx := g.admit
	if ctx.Err() != nil {
		return
	}
	l.mu.RLock()
	namespaces := []string{ConfigNamespaceRuntime}
	for ns := range l.configSubscribers {
		if ns != ConfigNamespaceRuntime {
			namespaces = append(namespaces, ns)
		}
	}
	l.mu.RUnlock()
	for _, ns := range namespaces {
		if ctx.Err() != nil {
			return
		}
		queue := l.options.Queue
		if l.queues != nil {
			queue = l.queues.names[0]
		}
		eff, err := l.GetEffectiveConfig(ctx, ns, l.serviceName, queue, l.instanceID)
		if err != nil {
			if ctx.Err() == nil {
				l.observeError(err)
			}
			continue
		}
		prev, seen := previous[ns]
		if seen && prev.Revision == eff.Revision && bytes.Equal(prev.Config, eff.Config) {
			continue
		}
		previous[ns] = eff
		if ns == ConfigNamespaceRuntime {
			l.applyRuntimeConfig(g, eff.Config)
		}
		l.mu.RLock()
		handlers := slices.Clone(l.configSubscribers[ns])
		l.mu.RUnlock()
		for _, h := range handlers {
			if ctx.Err() != nil {
				return
			}
			l.deliverConfig(ctx, h, eff)
		}
	}
}

func (l *Loom) deliverConfig(ctx context.Context, h ConfigChangeHandler, eff EffectiveConfig) {
	defer func() {
		if recover() != nil {
			l.observeError(ErrInternal)
		}
	}()
	eff.Config = bytes.Clone(eff.Config)
	h(ctx, eff)
}

func (l *Loom) applyRuntimeConfig(g *runGroup, raw json.RawMessage) {
	var cfg RuntimeDynamicConfig
	if len(raw) > 0 && json.Unmarshal(raw, &cfg) != nil {
		return
	}
	localLimit := l.options.Concurrency
	if cfg.LocalLimit != nil && *cfg.LocalLimit >= 1 && *cfg.LocalLimit <= 4096 {
		localLimit = *cfg.LocalLimit
	}
	draining := false
	if cfg.Draining != nil {
		draining = *cfg.Draining
	}
	poll := l.options.PollInterval
	if cfg.PollIntervalMs != nil && *cfg.PollIntervalMs >= 1 && *cfg.PollIntervalMs <= 86400000 {
		poll = time.Duration(*cfg.PollIntervalMs) * time.Millisecond
	}
	sched := l.options.SchedulerInterval
	if cfg.SchedulerIntervalMs != nil && *cfg.SchedulerIntervalMs >= 1 && *cfg.SchedulerIntervalMs <= 86400000 {
		candidate := time.Duration(*cfg.SchedulerIntervalMs) * time.Millisecond
		if candidate <= l.options.LeaderTTL/3 {
			sched = candidate
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if g.schedule != sched {
		g.schedule = sched
		select {
		case g.scheduleChanged <- struct{}{}:
		default:
		}
	}
	g.limit, g.draining, g.poll = localLimit, draining, poll
	// Closing a generation broadcasts to every sleeper, even if a poll
	// interval was set to hours. Active handlers keep their original leases.
	close(g.changed)
	g.changed = make(chan struct{})
	if g.spawned > 0 {
		l.ensureWorkers(g)
	}
}

func (l *Loom) configWatcher(g *runGroup, previous map[string]EffectiveConfig) {
	ctx := g.admit
	period := min(l.options.LeaseDuration/3, 5*time.Second)
	if period < 50*time.Millisecond {
		period = 50 * time.Millisecond
	}
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	var wake <-chan struct{}
	if src, ok := l.backend.(WakeupSource); ok {
		wake = src.Wakeups()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case _, open := <-wake:
			if !open {
				wake = nil
				continue
			}
			l.syncConfigsOnce(g, previous)
			select {
			case g.wake <- struct{}{}:
			default:
			}
		case <-ticker.C:
			l.syncConfigsOnce(g, previous)
		}
	}
}

// reserveOneShot shares a managed slot with background workers. A one-shot
// invocation admitted before Start continues to occupy a slot across that
// boundary. Once attached to a Start cycle, it releases only that cycle.
func (l *Loom) reserveOneShot() (*runGroup, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	g := l.running
	if g == nil {
		if l.standaloneSlots >= l.options.Concurrency {
			return nil, false
		}
		l.standaloneSlots++
		return nil, true
	}
	if g.stopping || g.admit.Err() != nil || g.draining || g.inFlight+l.standaloneSlots >= g.limit {
		return nil, false
	}
	g.inFlight++
	// Serialize Add with Start closing admission and beginning its Wait.
	g.wg.Add(1)
	return g, true
}

func (l *Loom) releaseSlot(g *runGroup) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if g == nil {
		l.standaloneSlots--
		g = l.running
	} else {
		g.inFlight--
	}
	if g != nil && g.available != nil {
		close(g.available)
		g.available = nil
	}
}

func (l *Loom) worker(g *runGroup, slot int) {
	queue := l.options.Queue
	if l.queues != nil {
		queue = ""
	}
	var wake <-chan struct{} = g.wake
	if _, watches := l.backend.(ConfigReader); !watches {
		if src, ok := l.backend.(WakeupSource); ok {
			wake = src.Wakeups()
		}
	}
	for g.admit.Err() == nil {
		l.mu.Lock()
		poll, changed := g.poll, g.changed
		if g.draining || slot >= g.limit || g.inFlight+l.standaloneSlots >= g.limit {
			var available <-chan struct{}
			if !g.draining && slot < g.limit {
				// A higher-numbered slot is still finishing after a shrink.
				if g.available == nil {
					g.available = make(chan struct{})
				}
				available = g.available
			}
			l.mu.Unlock()
			select {
			case <-g.admit.Done():
				return
			case <-changed:
			case <-available:
			}
			continue
		}
		g.inFlight++
		l.mu.Unlock()

		n, err := l.runOnce(g.admit, g.work, queue, 1, slot)
		l.releaseSlot(g)
		if err != nil && (g.admit.Err() == nil || IsCode(err, ErrFencingMismatch.Code)) {
			l.observeError(err)
		}
		if n > 0 {
			continue
		}
		select {
		case <-g.admit.Done():
			return
		case <-changed:
		case _, open := <-wake:
			if !open {
				wake = nil
			}
		case <-time.After(poll):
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
		if store, ok := l.backend.(JobExpirer); ok && g.admit.Err() == nil && l.governanceEnabled() {
			if _, err := store.ExpireJobs(g.admit, 0); err != nil && g.admit.Err() == nil {
				l.observeError(err)
			}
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
