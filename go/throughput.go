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

type queueRotation struct {
	names []string
	next  atomic.Uint64
}

// WithFairQueues configures one through 64 distinct queues for Start and
// RunOnce with an empty queue. This overrides RuntimeOptions.Queue but does
// not change the default destination for producers. The cursor is shared by
// this Loom's slots, not by other processes. Invalid lists fail on execution.
func WithFairQueues(names ...string) Option {
	if len(names) > 64 {
		names = nil
	}
	names = slices.Clone(names)
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if !validName(name) || seen[name] {
			names = nil
			break
		}
		seen[name] = true
	}
	return func(l *Loom) { l.queues = &queueRotation{names: names} }
}

func (q *queueRotation) valid() bool {
	return q == nil || len(q.names) > 0 && len(q.names) <= 64
}

func (l *Loom) claimSlot(ctx context.Context, req ClaimRequest) ([]ClaimedJob, error) {
	q := l.queues
	if q == nil || req.Queue != "" {
		return l.backend.Claim(ctx, req)
	}
	start := int((q.next.Add(1) - 1) % uint64(len(q.names)))
	for i := range q.names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req.Queue = q.names[(start+i)%len(q.names)]
		claims, err := l.backend.Claim(ctx, req)
		if err != nil || len(claims) > 0 {
			return claims, err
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
