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
	return o.defaultsFor(nil)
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
	spawned  int  // under Loom.mu; number of worker goroutines launched in this Start cycle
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
	l.dynLocalLimit.Store(int64(l.options.Concurrency))
	l.dynDraining.Store(false)
	l.dynPollNanos.Store(l.options.PollInterval.Nanoseconds())
	l.dynSchedNanos.Store(l.options.SchedulerInterval.Nanoseconds())
	var configDone chan struct{}
	if _, ok := l.backend.(ConfigReader); ok {
		revs := map[string]int64{}
		l.syncConfigsOnce(ctx, g, workers, revs)
		configDone = make(chan struct{})
		go func() {
			defer close(configDone)
			l.configWatcher(ctx, g, workers, revs)
		}()
	}
	if workers {
		l.mu.Lock()
		target := max(int(l.dynLocalLimit.Load()), l.options.Concurrency)
		for g.spawned < target {
			g.spawned++
			g.launch(func() { l.worker(g) })
		}
		l.mu.Unlock()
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
	if configDone != nil {
		<-configDone
	}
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
	status := WorkerStatusOnline
	if l.dynDraining.Load() {
		status = WorkerStatusDraining
	}
	conc := int(l.dynLocalLimit.Load())
	if conc < 1 {
		conc = l.options.Concurrency
	}
	return WorkerRegistration{
		WorkerID:    l.instanceID,
		ServiceName: l.serviceName,
		Queues:      queues,
		JobTypes:    jobTypes,
		Concurrency: conc,
		Metadata:    bytes.Clone(l.options.WorkerMetadata),
		Status:      status,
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

func (l *Loom) effectivePollInterval() time.Duration {
	if ns := l.dynPollNanos.Load(); ns >= int64(time.Millisecond) {
		return time.Duration(ns)
	}
	return l.options.PollInterval
}

func (l *Loom) effectiveSchedulerInterval() time.Duration {
	if ns := l.dynSchedNanos.Load(); ns >= int64(time.Millisecond) {
		return time.Duration(ns)
	}
	return l.options.SchedulerInterval
}

func (l *Loom) notifyConfigWake() {
	select {
	case l.configWake <- struct{}{}:
	default:
	}
}

func (l *Loom) tryAcquireLocalSlot() bool {
	for {
		cur := l.dynInFlight.Load()
		limit := l.dynLocalLimit.Load()
		if limit < 1 {
			limit = 1
		}
		if cur >= limit {
			return false
		}
		if l.dynInFlight.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (l *Loom) releaseLocalSlot() {
	l.dynInFlight.Add(-1)
	select {
	case l.slotSignal <- struct{}{}:
	default:
	}
}

func (l *Loom) syncConfigsOnce(ctx context.Context, g *runGroup, workers bool, revs map[string]int64) {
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
		eff, err := l.GetEffectiveConfig(ctx, ns, l.serviceName, l.options.Queue, l.instanceID)
		if err != nil {
			if ctx.Err() == nil {
				l.observeError(err)
			}
			continue
		}
		prev, seen := revs[ns]
		if seen && prev == eff.Revision {
			continue
		}
		revs[ns] = eff.Revision
		if ns == ConfigNamespaceRuntime {
			l.applyRuntimeConfig(g, workers, eff.Config)
		}
		l.mu.RLock()
		handlers := slices.Clone(l.configSubscribers[ns])
		l.mu.RUnlock()
		for _, h := range handlers {
			h(ctx, eff)
		}
	}
}

func (l *Loom) applyRuntimeConfig(g *runGroup, workers bool, raw json.RawMessage) {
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
	l.dynLocalLimit.Store(int64(localLimit))
	l.dynDraining.Store(draining)
	l.dynPollNanos.Store(poll.Nanoseconds())
	l.dynSchedNanos.Store(sched.Nanoseconds())
	if workers && g != nil {
		l.mu.Lock()
		if !g.stopping {
			for g.spawned < localLimit {
				g.spawned++
				g.launch(func() { l.worker(g) })
			}
		}
		l.mu.Unlock()
	}
	l.notifyConfigWake()
}

func (l *Loom) configWatcher(ctx context.Context, g *runGroup, workers bool, revs map[string]int64) {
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
			l.syncConfigsOnce(ctx, g, workers, revs)
			l.notifyConfigWake()
		case <-ticker.C:
			l.syncConfigsOnce(ctx, g, workers, revs)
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
		if l.dynDraining.Load() {
			select {
			case <-g.admit.Done():
				return
			case <-l.configWake:
			case <-time.After(l.effectivePollInterval()):
			}
			continue
		}
		if !l.tryAcquireLocalSlot() {
			select {
			case <-g.admit.Done():
				return
			case <-l.slotSignal:
			case <-l.configWake:
			case <-time.After(l.effectivePollInterval()):
			}
			continue
		}
		n, err := l.runOnce(g.admit, g.work, queue, 1)
		l.releaseLocalSlot()
		if err != nil && (g.admit.Err() == nil || IsCode(err, ErrFencingMismatch.Code)) {
			l.observeError(err)
		}
		if n > 0 {
			continue
		}
		select {
		case <-g.admit.Done():
			return
		case <-l.configWake:
		case _, open := <-wake:
			if !open {
				wake = nil
			}
		case <-time.After(l.effectivePollInterval()):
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
