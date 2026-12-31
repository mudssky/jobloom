package jobloom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

type recordedQueues struct {
	*MemoryBackend
	probes []string
	fail   string
}

func (s *recordedQueues) Claim(ctx context.Context, r ClaimRequest) ([]ClaimedJob, error) {
	s.probes = append(s.probes, r.Queue)
	if r.Queue == s.fail {
		return nil, ErrBackendUnavailable
	}
	return s.MemoryBackend.Claim(ctx, r)
}

func TestRotationValidatesAndBoundsEachSlot(t *testing.T) {
	for _, names := range [][]string{nil, {" "}, {"bulk", "bulk"}, make([]string, 65)} {
		l := New(WithFairQueues(names...))
		if _, err := l.RunOnce(t.Context(), "", 1); !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("accepted invalid list")
		}
		if err := l.Start(t.Context()); !errors.Is(err, ErrInvalidArgument) {
			t.Fatal("invalid worker rotation")
		}
	}
	store := &recordedQueues{MemoryBackend: NewMemoryBackend()}
	names := []string{"empty", "paused", "unsupported", "active"}
	opt := WithFairQueues(names...)
	names[0] = "mutated"
	l := New(WithBackend(store), opt)
	checked(t, l.RegisterJob("f", func(context.Context, *Job) error { return nil }))
	run, err := l.SubmitRun(t.Context(), SubmitRunRequest{Queue: "paused", TaskType: "f", Items: []SubmitRunItem{{}}})
	checked(t, err)
	_, err = store.PauseRun(t.Context(), run.ID)
	checked(t, err)
	_, err = l.Enqueue(t.Context(), "g", nil, WithQueue("unsupported"))
	checked(t, err)
	_, err = l.Enqueue(t.Context(), "f", nil, WithQueue("active"))
	checked(t, err)
	n, err := l.RunOnce(t.Context(), "", 2)
	checked(t, err)
	if n != 1 || !slices.Equal(store.probes, []string{"empty", "paused", "unsupported", "active", "paused", "unsupported", "active", "empty"}) {
		t.Fatal("rotation probed a queue twice or missed eligible work", store.probes)
	}
	store.probes = nil
	store.fail = "active"
	if n, err = l.RunOnce(t.Context(), "", 1); n != 0 || !errors.Is(err, ErrBackendUnavailable) || !slices.Equal(store.probes, []string{"unsupported", "active"}) {
		t.Fatal("storage failure was mistaken for an empty queue")
	}
	store.probes = nil
	_, err = l.RunOnce(t.Context(), "explicit", 1)
	checked(t, err)
	if !slices.Equal(store.probes, []string{"explicit"}) {
		t.Fatal("explicit queue was overridden")
	}
}

func TestWorkersShareQueueCursor(t *testing.T) {
	l := New(WithRuntime(RuntimeOptions{Concurrency: 3, Queue: "unused"}), WithFairQueues("a", "b", "c"))
	entered := make(chan string, 3)
	unblock := make(chan struct{})
	checked(t, l.RegisterJob("work", func(ctx context.Context, j *Job) error {
		entered <- j.Queue
		select {
		case <-unblock:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
	for _, q := range []string{"a", "b", "c"} {
		for range 3 {
			_, err := l.Enqueue(t.Context(), "work", nil, WithQueue(q))
			checked(t, err)
		}
	}
	stop, done := startTest(t, l)
	order := []string{receive(t, entered), receive(t, entered), receive(t, entered)}
	stop()
	close(unblock)
	checked(t, receive(t, done))
	slices.Sort(order)
	if !slices.Equal(order, []string{"a", "b", "c"}) {
		t.Fatal("free slots did not share a cursor", order)
	}
}

type uncertainBatch struct {
	*MemoryBackend
	calls int
}

func (b *uncertainBatch) EnqueueBatch(ctx context.Context, items []EnqueueRequest) ([]Job, error) {
	b.calls++
	rows, err := b.MemoryBackend.EnqueueBatch(ctx, items)
	if b.calls == 2 {
		return nil, ErrOutcomeUnknown
	}
	return rows, err
}

func TestChunksStopAtFirstUnconfirmedAdmission(t *testing.T) {
	store := &uncertainBatch{MemoryBackend: NewMemoryBackend()}
	l := New(WithBackend(store))
	consumed := 0
	source := func(yield func(EnqueueRequest, error) bool) {
		payload := []byte("0")
		for i := range 7 {
			consumed++
			payload[0] = byte('0' + i)
			if !yield(EnqueueRequest{JobType: "f", Payload: payload, SubmissionID: fmt.Sprint(i)}, nil) {
				return
			}
		}
	}
	acks, failures := 0, 0
	for rows, err := range l.EnqueueChunks(t.Context(), 2, source) {
		if err != nil {
			if !errors.Is(err, ErrOutcomeUnknown) || rows != nil {
				t.Fatal("unexpected batch error", err)
			}
			failures++
			continue
		}
		if consumed != 2 || len(rows) != 2 || string(rows[0].Payload) != "0" || string(rows[1].Payload) != "1" {
			t.Fatal("read ahead of acknowledgement or retained producer's buffer")
		}
		acks++
	}
	if acks != 1 || failures != 1 || store.calls != 2 || consumed != 4 {
		t.Fatal("uncertain chunk was retried or skipped")
	}
	all, err := store.ListJobs(t.Context(), JobFilter{})
	checked(t, err)
	if len(all) != 4 {
		t.Fatal("known or unknown admissions lost")
	}
}

func TestChunksCancellationSourceErrorsAndEarlyBreak(t *testing.T) {
	for _, mode := range []string{"break", "source", "cancel", "invalid", "oversize", "conflict"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			l := New()
			stop := errors.New("stop reading")
			consumed := 0
			source := iter.Seq2[EnqueueRequest, error](func(yield func(EnqueueRequest, error) bool) {
				for i := range 6 {
					consumed++
					if mode == "source" && i == 3 {
						yield(EnqueueRequest{}, stop)
						return
					}
					item := EnqueueRequest{JobType: "f"}
					if mode == "conflict" && i > 1 {
						item.DedupKey = "shared"
					}
					if !yield(item, nil) {
						return
					}
				}
			})
			size := 2
			if mode == "invalid" {
				size = 0
			}
			if mode == "oversize" {
				size = 1025
			}
			var got error
			for _, err := range l.EnqueueChunks(ctx, size, source) {
				if err != nil {
					got = err
					continue
				}
				if mode == "break" {
					break
				}
				if mode == "cancel" {
					cancel()
				}
			}
			want := map[string]error{"source": stop, "invalid": ErrInvalidArgument, "oversize": ErrInvalidArgument, "cancel": context.Canceled, "conflict": ErrAlreadyExists}
			reads := map[string]int{"source": 4, "break": 2, "cancel": 2, "conflict": 4}
			jobs, err := l.backend.ListJobs(t.Context(), JobFilter{})
			checked(t, err)
			if !errors.Is(got, want[mode]) || consumed != reads[mode] || len(jobs) != min(2, reads[mode]) {
				t.Fatalf("error %v, consumed %d rows, admitted %d jobs", got, consumed, len(jobs))
			}
		})
	}
}

func (f *cacheFills) users() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, slot := range f.entries {
		n += slot.users
	}
	return n
}

func TestCoalescingKeepsEveryLeaseAndDoesNotInheritFailures(t *testing.T) {
	for _, mode := range []string{"success", "failure", "lost"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			store, advance := controlledStore()
			l := New(WithBackend(store), WithLeaseDuration(300*time.Millisecond))
			entered := make(chan string, 1)
			release := make(chan struct{})
			var calls atomic.Int32
			checked(t, l.RegisterJob("fetch", func(ctx context.Context, j *Job) error {
				if calls.Add(1) == 1 {
					entered <- j.ID
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-release:
					}
					if mode == "failure" {
						return Permanent(ErrInternal)
					}
					if mode == "lost" {
						j.Result = json.RawMessage("123")
						return nil
					}
				}
				j.Result = json.RawMessage("42")
				return nil
			}, WithCache(CachePolicy{TTL: time.Minute}), WithCacheCoalescing()))
			for range 2 {
				_, err := l.Enqueue(ctx, "fetch", nil, WithCacheKey("v1:x"))
				checked(t, err)
			}
			done := make(chan error, 2)
			run := func() { _, err := l.RunOnce(ctx, "default", 1); done <- err }
			go run()
			owner := receive(t, entered)
			go run()
			eventually(t, func() bool { return l.fills.users() == 2 })
			// Move beyond the original deadline without expiring any worker.
			for range 2 {
				advance(200 * time.Millisecond)
				now, err := store.Now(ctx)
				checked(t, err)
				eventually(t, func() bool {
					rows, err := store.ListJobs(ctx, JobFilter{Status: JobStatusRunning})
					return err == nil && len(rows) == 2 && rows[0].LockedUntil.Equal(now.Add(300*time.Millisecond)) && rows[1].LockedUntil.Equal(now.Add(300*time.Millisecond))
				})
			}
			if mode == "lost" {
				_, err := store.CancelJob(ctx, owner)
				checked(t, err)
			}
			close(release)
			lost := 0
			for range 2 {
				err := receive(t, done)
				if errors.Is(err, ErrFencingMismatch) {
					lost++
				} else {
					checked(t, err)
				}
			}
			if (mode == "lost") != (lost == 1) || lost > 1 {
				t.Fatal("lost ownership was not reported")
			}
			wantCalls := int32(2)
			if mode == "success" {
				wantCalls = 1
			}
			if calls.Load() != wantCalls || l.fills.users() != 0 {
				t.Fatal("incorrect fill count or idle lane leaked")
			}
			cached, err := store.CacheGet(ctx, "v1:x")
			checked(t, err)
			if string(cached) != "42" {
				t.Fatal("unconfirmed result reached cache")
			}
			rows, err := store.ListJobs(ctx, JobFilter{})
			checked(t, err)
			for _, job := range rows {
				if job.ID != owner || mode == "success" {
					if job.Status != JobStatusCompleted || string(job.Result) != "42" || job.Attempts != 1 {
						t.Fatal("job did not settle its own lease")
					}
				}
			}
		})
	}
}

func TestCancelledWaiterDoesNotReleaseAnotherFill(t *testing.T) {
	var fills cacheFills
	a, b := NewMemoryBackend(), NewMemoryBackend()
	release, err := fills.acquire(t.Context(), a, "key")
	checked(t, err)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := fills.acquire(ctx, a, "key"); done <- err }()
	eventually(t, func() bool { return fills.users() == 2 })
	stop()
	if !errors.Is(receive(t, done), context.Canceled) || fills.users() != 1 {
		t.Fatal("waiter detached the owner")
	}
	timeout, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	other, err := fills.acquire(timeout, b, "key")
	checked(t, err)
	other()
	release()
	if fills.users() != 0 || len(fills.entries) != 0 {
		t.Fatal("idle key retained")
	}
}
