package jobloom

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// RunOnce executes at most limit jobs, claiming only when its single execution
// slot is free. It reports acknowledged transitions (including retries), never
// a success count for lost or uncertain writes. It does not start a worker loop.
// An empty queue uses the configured queue policy, legacy rotation, or
// RuntimeOptions.Queue (default "default"). An explicit queue uses no ticket.
// WithQueuePolicy shares the runtime slot limit, including for named queues;
// a full or draining runtime returns idle without probing storage.
func (l *Loom) RunOnce(ctx context.Context, queue string, limit int) (int, error) {
	return l.runOnce(ctx, ctx, queue, limit, -1)
}

func (l *Loom) runOnce(admit, work context.Context, queue string, limit, slot int) (count int, err error) {
	// Stopping admission cancels pending claims, not a running handler or
	// its settlement. Filter cancellation against the phase that actually failed.
	phase := admit
	defer func() {
		if err == nil {
			return
		}
		// Even after cancellation, uncertain writes and stale owners matter.
		if slot < 0 || phase.Err() == nil || IsCode(err, ErrFencingMismatch.Code) || IsCode(err, ErrOutcomeUnknown.Code) {
			l.observeError(err)
		}
	}()
	if limit < 1 || l.options.validate() != nil || !l.queues.valid() {
		return 0, ErrInvalidArgument
	}
	l.mu.RLock()
	types := make([]string, 0, len(l.jobHandlers))
	for typ := range l.jobHandlers {
		types = append(types, typ)
	}
	l.mu.RUnlock()
	if len(types) == 0 {
		return 0, ErrRegistryNotConfigured
	}
	if err := admit.Err(); err != nil {
		return 0, err
	}
	if slot < 0 && l.queues != nil && l.queues.strategy != "" {
		g, ok := l.reserveOneShot()
		if !ok {
			return 0, nil
		}
		if g != nil {
			defer g.wg.Done()
			// Preserve the caller's cancellation and values, but stop new
			// claims immediately on shutdown and let active work drain.
			var cancelAdmit, cancelWork context.CancelFunc
			admit, cancelAdmit = context.WithCancel(admit)
			work, cancelWork = context.WithCancel(work)
			stopAdmit := context.AfterFunc(g.admit, cancelAdmit)
			stopWork := context.AfterFunc(g.work, cancelWork)
			defer func() { stopAdmit(); stopWork(); cancelAdmit(); cancelWork() }()
		}
		defer l.releaseSlot(g)
	}
	req := ClaimRequest{Queue: queue, WorkerID: l.instanceID, Limit: 1,
		LeaseDuration: l.options.LeaseDuration, AcceptedJobTypes: types}
	for n := 0; n < limit; n++ {
		phase = admit
		if err := admit.Err(); err != nil {
			return n, err
		}
		claims, err := l.claimSlot(admit, req, slot)
		if err != nil || len(claims) == 0 {
			return n, err
		}
		phase = work
		c := claims[0]
		l.mu.RLock()
		reg, ok := l.jobHandlers[c.Job.JobType]
		l.mu.RUnlock()
		if !ok {
			return n, ErrRegistryNotConfigured
		}
		if err = l.executeJob(work, c, reg); err != nil {
			return n, err
		}
	}
	return limit, nil
}

// Keep the lease while waiting on gates, reading cache and executing host
// code. On loss, cancel the handler with the real cause, stop renewal, and
// forbid all finalization. Join the renewal goroutine before the fenced write
// so a delayed heartbeat cannot race a successful acknowledgement.
func (l *Loom) leased(parent context.Context, renew, work func(context.Context) error) (result error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(context.Canceled)
	period := l.options.LeaseDuration / 3
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(period)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-ticker.C:
				beat, finish := context.WithTimeout(ctx, period)
				err := renew(beat)
				if err == nil {
					err = beat.Err()
				}
				finish()
				if err != nil {
					if errors.Is(err, context.DeadlineExceeded) {
						err = ErrBackendUnavailable
					}
					cancel(err)
					return
				}
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
		if cause := context.Cause(ctx); cause != nil {
			result = cause
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	return work(ctx)
}

func (l *Loom) jobNow(ctx context.Context, id string) (time.Time, error) {
	if clock, ok := l.backend.(JobClock); ok {
		return clock.JobNow(ctx, id)
	}
	return l.backend.Now(ctx)
}

func (l *Loom) jobCache(j Job, reg registeredJob) CacheStore {
	if reg.cacheTTL == 0 || j.CacheKey == "" {
		return nil
	}
	if provider, ok := l.backend.(JobCacheProvider); ok {
		return provider.JobCache(j.ID)
	}
	cache, _ := l.backend.(CacheStore)
	return cache
}

type phaseUpdaterKey struct{}

type phaseUpdater func(ctx context.Context, phase string) error

// SetPhase updates the active attempt's phase from inside a JobHandler using a
// fenced heartbeat. Use 1–64 Unicode scalar values without controls or
// surrounding whitespace.
func SetPhase(ctx context.Context, phase string) error {
	if ctx == nil || !validPhase(phase) {
		return ErrInvalidArgument
	}
	update, ok := ctx.Value(phaseUpdaterKey{}).(phaseUpdater)
	if !ok || update == nil {
		return ErrInvalidTransition
	}
	return update(ctx, phase)
}

func callJob(ctx context.Context, fn JobHandler, j *Job) (err error) {
	// A host panic is not a diagnostic safe for event or Ops consumers.
	defer func() {
		if recover() != nil {
			err = Permanent(ErrInternal)
		}
	}()
	return fn(ctx, j)
}

func (l *Loom) executeJob(ctx context.Context, c ClaimedJob, reg registeredJob) error {
	// Keep identity and cache scope from the original claim; handler edits
	// to its Job snapshot cannot change either.
	job := c.Job
	monitor := l.monitor.Load()
	if monitor != nil {
		monitor.record(&monitor.counters.wait, c.Job.RunAt, c.Attempt.StartedAt)
	}
	id, attempt, token := c.Job.ID, c.Attempt.ID, c.Job.FencingToken
	if deadline := c.Attempt.ExecutionDeadline; deadline != nil {
		// Anchor the hint to a fresh authority sample, not host wall time.
		// Charge transit time conservatively; only the fenced store write
		// proves settlement, even when a handler ignores cancellation.
		start := time.Now()
		now, err := l.jobNow(ctx, id)
		if err != nil {
			return err
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadlineCause(ctx, start.Add(deadline.Sub(now)), ErrFencingMismatch)
		defer cancel()
	}
	// A rejected progress heartbeat is ownership loss too. Do not wait
	// for the next automatic renewal to signal the handler.
	ctx, lose := context.WithCancelCause(ctx)
	defer lose(context.Canceled)
	cache := l.jobCache(c.Job, reg)
	var handlerErr error
	var entered, hit bool
	var release func()
	defer func() {
		if entered {
			reg.gate.leave()
		}
		if release != nil {
			release()
		}
	}()
	err := l.leased(ctx, func(beat context.Context) error {
		return l.backend.Heartbeat(beat, id, attempt, token, l.options.LeaseDuration, "")
	}, func(active context.Context) error {
		// The lock spans the second cache read, fenced settlement and cache
		// publish. Do not reserve a scarce resource slot while waiting for a
		// different job, or hand that job's unconfirmed result to a waiter.
		if cache != nil && reg.coalesce {
			// A hot key needs no coordination. A miss must be checked again
			// after acquisition: a peer may publish before we own the lane.
			result, err := cache.CacheGet(active, c.Job.CacheKey)
			if err != nil {
				return err
			}
			if result != nil {
				job.Result, hit = result, true
				return nil
			}
			release, err = l.fills.acquire(active, cache, c.Job.CacheKey)
			if err != nil {
				return err
			}
		}
		if err := reg.gate.enter(active); err != nil {
			return err
		}
		entered = true
		if cache != nil {
			result, err := cache.CacheGet(active, c.Job.CacheKey)
			if err != nil {
				return err
			}
			if result != nil {
				job.Result, hit = result, true
				return nil
			}
		}
		if err := reg.gate.pace(active); err != nil {
			return err
		}
		handlerCtx := context.WithValue(active, phaseUpdaterKey{}, phaseUpdater(func(callCtx context.Context, phase string) error {
			err := l.backend.Heartbeat(callCtx, id, attempt, token, l.options.LeaseDuration, phase)
			if errors.Is(err, ErrFencingMismatch) || errors.Is(err, ErrNotFound) {
				lose(err)
			}
			return err
		}))
		// Keep the lifetime separate from caller-derived contexts: even a
		// context.WithoutCancel retained past this callback cannot save work.
		lifetime, finish := context.WithCancel(handlerCtx)
		defer finish()
		store, _ := l.backend.(StepStore)
		scope := &stepScope{lifetime: lifetime, store: store, proof: c.StepProof()}
		handlerErr = callJob(context.WithValue(lifetime, stepContextKey{}, scope), reg.handler, &job)
		// Do not turn a failed lookup or uncertain checkpoint into an
		// acknowledged business retry. Leave the attempt for reconciliation
		// on its original authority (or lease rescue after expiry).
		if handlerErr != nil {
			var storage *stepStorageError
			if errors.As(handlerErr, &storage) {
				return storage
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	var settled Job
	if handlerErr != nil {
		delay, retry, err := reg.retry.decision(c.Job.Attempts, handlerErr)
		if err != nil {
			return err
		}
		var at *time.Time
		if retry {
			now, err := l.jobNow(ctx, id)
			if err != nil {
				return err
			}
			next := instant(now.Add(delay))
			if !ValidInstant(next) {
				return ErrInvalidArgument
			}
			at = &next
		}
		settled, err = l.backend.FailOrRetry(ctx, id, attempt, token, failureCode(handlerErr), handlerErr.Error(), at)
		if err != nil {
			return err
		}
	} else {
		settled, err = l.backend.Complete(ctx, id, attempt, token, job.Result)
		if err != nil {
			return err
		}
		if !hit && cache != nil && settled.Result != nil {
			// Cache publication follows the fenced commit. Its failure must
			// never put confirmed work back into the queue.
			if err = l.publishCache(ctx, cache, id, c.Job.CacheKey, settled.Result, reg.cacheTTL); err != nil {
				l.observeError(err)
			}
		}
	}
	if monitor != nil {
		// The same authority timestamps claim and settlement. RunAt changes
		// across retries; Job.StartedAt denotes only the first attempt.
		monitor.record(&monitor.counters.duration, c.Attempt.StartedAt, settled.UpdatedAt)
	}
	l.emit(Observation{Kind: ObservedJob, Status: settled.Status, CacheHit: hit})
	return nil
}

func (l *Loom) publishCache(ctx context.Context, cache CacheStore, id, key string, result json.RawMessage, ttl time.Duration) error {
	now, err := l.jobNow(ctx, id)
	if err != nil {
		return err
	}
	expires := instant(now.Add(ttl))
	if !ValidInstant(expires) {
		return ErrInvalidArgument
	}
	return cache.CacheSet(ctx, key, result, &expires)
}
