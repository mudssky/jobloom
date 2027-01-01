package jobloom

import (
	"bytes"
	"context"
	"iter"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
)

// QueueStrategy selects only the starting queue for a free local slot.
type QueueStrategy string

const (
	QueueStrict     QueueStrategy = "strict"
	QueueRoundRobin QueueStrategy = "round_robin"
	QueueWeighted   QueueStrategy = "weighted"
)

// QueuePolicy uses declaration order. Only weighted selection accepts
// Weights; each weight is an integer in [1,64]. No producer is rerouted.
type QueuePolicy struct {
	Strategy QueueStrategy `json:"strategy"`
	Queues   []string      `json:"queues"`
	Weights  []int         `json:"weights,omitempty"`
}

type queueRotation struct {
	names    []string
	starts   []uint64
	total    uint64
	strategy QueueStrategy
	invalid  bool
	next     atomic.Uint64
}

func validQueueNames(names []string) bool {
	if len(names) == 0 || len(names) > 64 {
		return false
	}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if !validName(name) || seen[name] {
			return false
		}
		seen[name] = true
	}
	return true
}

// Validate rejects duplicate queues, partial weights and unknown strategies.
func (p QueuePolicy) Validate() error {
	if !validQueueNames(p.Queues) {
		return ErrInvalidArgument
	}
	switch p.Strategy {
	case QueueStrict, QueueRoundRobin:
		if p.Weights != nil {
			return ErrInvalidArgument
		}
	case QueueWeighted:
		if len(p.Weights) != len(p.Queues) {
			return ErrInvalidArgument
		}
		for _, n := range p.Weights {
			if n < 1 || n > 64 {
				return ErrInvalidArgument
			}
		}
	default:
		return ErrInvalidArgument
	}
	return nil
}

// WithQueuePolicy uses an immutable local selection policy. Do not combine
// it with WithFairQueues, another policy or an explicit RuntimeOptions.Queue.
func WithQueuePolicy(p QueuePolicy) Option {
	invalid := p.Validate() != nil
	names := slices.Clone(p.Queues)
	var starts []uint64
	var total uint64
	if !invalid {
		for i := range names {
			starts = append(starts, total)
			n := 1
			if p.Strategy == QueueWeighted {
				n = p.Weights[i]
			}
			total += uint64(n)
		}
	}
	return func(l *Loom) {
		l.queues = &queueRotation{names: names, starts: starts, total: total, strategy: p.Strategy, invalid: invalid || l.queues != nil}
	}
}

// WithFairQueues preserves the original one-ticket-per-turn rotation,
// including its behavior across empty queues.
func WithFairQueues(names ...string) Option {
	names = slices.Clone(names)
	return func(l *Loom) {
		conflict := l.queues != nil && (l.queues.invalid || l.queues.strategy != "")
		l.queues = &queueRotation{names: names, invalid: conflict || !validQueueNames(names)}
	}
}

func (q *queueRotation) valid() bool { return q == nil || !q.invalid }

// Reserve an absolute ticket before I/O. A conditional adjustment can skip
// holes only while that ticket is newest, even after a whole cycle wraps.
func (q *queueRotation) reserve() (int, uint64) {
	if q.strategy == QueueStrict {
		return 0, 0
	}
	ticket := q.next.Add(1) - 1
	if q.strategy == "" {
		return int(ticket % uint64(len(q.names))), ticket
	}
	index, exact := slices.BinarySearch(q.starts, ticket%q.total)
	if !exact {
		index--
	}
	return index, ticket
}

// Called with Loom.mu held, including before the first ticket. A hot shrink
// may have taken effect between probes; don't reserve past the new ceiling.
func (l *Loom) canProbe(slot int) bool {
	g := l.running
	return g == nil || !g.stopping && g.admit.Err() == nil && !g.draining && g.inFlight+l.standaloneSlots <= g.limit && slot < g.limit
}

func (l *Loom) claimSlot(ctx context.Context, req ClaimRequest, slot int) ([]ClaimedJob, error) {
	q := l.queues
	if q == nil || q.strategy == "" && req.Queue != "" {
		if req.Queue == "" {
			req.Queue = l.options.Queue
		}
		return l.backend.Claim(ctx, req)
	}
	l.mu.RLock()
	if !l.canProbe(slot) || ctx.Err() != nil {
		l.mu.RUnlock()
		return nil, ctx.Err()
	}
	if req.Queue != "" {
		l.mu.RUnlock()
		return l.backend.Claim(ctx, req)
	}
	start, ticket := q.reserve()
	l.mu.RUnlock()
	for i := range q.names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if i > 0 {
			l.mu.RLock()
			ok := l.canProbe(slot)
			l.mu.RUnlock()
			if !ok {
				return nil, nil
			}
		}
		index := (start + i) % len(q.names)
		req.Queue = q.names[index]
		claims, err := l.backend.Claim(ctx, req)
		if err != nil {
			return nil, err
		}
		if len(claims) > 0 {
			if i > 0 && (q.strategy == QueueRoundRobin || q.strategy == QueueWeighted) {
				skipped := (q.starts[index] + q.total - ticket%q.total) % q.total
				q.next.CompareAndSwap(ticket+1, ticket+skipped+1)
			}
			return claims, nil
		}
	}
	return nil, nil
}

// EnqueueChunks consumes one chunk (1–1024 jobs) at a time. A successful
// yield acknowledges one independent atomic batch; no later failure rolls
// it back. Stop iterating to stop intake. Source, cancellation and storage
// errors end the stream; an uncertain batch is never automatically retried.
func (l *Loom) EnqueueChunks(ctx context.Context, size int, source iter.Seq2[EnqueueRequest, error]) iter.Seq2[[]Job, error] {
	return func(yield func([]Job, error) bool) {
		if size < 1 || size > 1024 || source == nil {
			yield(nil, ErrInvalidArgument)
			return
		}
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if _, ok := l.backend.(BatchEnqueuer); !ok {
			yield(nil, ErrBackendUnavailable)
			return
		}
		items := make([]EnqueueRequest, 0, size)
		flush := func() bool {
			rows, err := l.EnqueueBatch(ctx, items)
			clear(items)
			items = items[:0]
			if err != nil {
				yield(nil, err)
				return false
			}
			if !yield(rows, nil) {
				return false
			}
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return false
			}
			return true
		}
		for req, err := range source {
			if err != nil {
				yield(nil, err)
				return
			}
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			// The producer may reuse a scanner buffer at the next yield.
			req.Payload = bytes.Clone(req.Payload)
			items = append(items, req)
			if len(items) == size && !flush() {
				return
			}
		}
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if len(items) > 0 {
			flush()
		}
	}
}

type fillKey struct {
	store CacheStore
	key   string
}

type cacheFills struct {
	mu      sync.Mutex
	entries map[fillKey]*fillSlot
}

type fillSlot struct {
	lane  chan struct{}
	users int
}

// A buffered channel grants ownership to just one participant. References
// include waiters, so cancellation can drop its own reference without either
// releasing the current owner or opening a second lane for the same key.
func (f *cacheFills) acquire(ctx context.Context, store CacheStore, key string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// A custom non-comparable driver cannot be used as an authority key.
	// Bypass coalescing rather than accidentally merge unrelated origins.
	if !reflect.ValueOf(store).Comparable() {
		return nil, nil
	}
	id := fillKey{store, key}
	f.mu.Lock()
	if f.entries == nil {
		f.entries = make(map[fillKey]*fillSlot)
	}
	slot := f.entries[id]
	if slot == nil {
		slot = &fillSlot{lane: make(chan struct{}, 1)}
		f.entries[id] = slot
	}
	slot.users++
	f.mu.Unlock()
	drop := func() {
		f.mu.Lock()
		slot.users--
		if slot.users == 0 {
			delete(f.entries, id)
		}
		f.mu.Unlock()
	}
	select {
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	case slot.lane <- struct{}{}:
		release := func() { <-slot.lane; drop() }
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
		return release, nil
	}
}
