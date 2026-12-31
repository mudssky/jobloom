package jobloom

import (
	"container/heap"
	"math"
	"slices"
	"time"
)

// A stream is either one Run or the standalone jobs of one type. Paused
// or saturated Runs are skipped in O(1), not scanned one member at a time.
type streamKey struct{ typ, runID string }
type jobStream struct{ ready, delayed jobHeap }

type jobHeap struct {
	byTime bool
	rows   []*Job
	pos    map[string]int
}

func (q *jobHeap) Len() int { return len(q.rows) }
func (q *jobHeap) Swap(i, j int) {
	q.rows[i], q.rows[j] = q.rows[j], q.rows[i]
	q.pos[q.rows[i].ID], q.pos[q.rows[j].ID] = i, j
}
func (q *jobHeap) Less(i, j int) bool { return precedes(q.rows[i], q.rows[j], q.byTime) }
func (q *jobHeap) Push(v any) {
	if q.pos == nil {
		q.pos = make(map[string]int)
	}
	j := v.(*Job)
	q.pos[j.ID] = len(q.rows)
	q.rows = append(q.rows, j)
}
func (q *jobHeap) Pop() any {
	i := len(q.rows) - 1
	j := q.rows[i]
	delete(q.pos, j.ID)
	q.rows[i] = nil
	q.rows = q.rows[:i]
	return j
}

func precedes(a, b *Job, byTime bool) bool {
	if !byTime && a.Priority != b.Priority {
		return a.Priority > b.Priority
	}
	if !a.RunAt.Equal(b.RunAt) {
		return a.RunAt.Before(b.RunAt)
	}
	return a.ID < b.ID
}

func (m *MemoryBackend) push(j *Job, now time.Time) {
	k := streamKey{j.JobType, j.RunID}
	q := m.queues[j.Queue]
	if q == nil {
		q = make(map[streamKey]*jobStream)
		m.queues[j.Queue] = q
	}
	stream := q[k]
	if stream == nil {
		stream = &jobStream{delayed: jobHeap{byTime: true}}
		q[k] = stream
	}
	if j.RunAt.After(now) {
		heap.Push(&stream.delayed, j)
	} else {
		heap.Push(&stream.ready, j)
	}
}

func (m *MemoryBackend) removeWaiting(j *Job) {
	q := m.queues[j.Queue]
	k := streamKey{j.JobType, j.RunID}
	stream := q[k]
	if i, ok := stream.ready.pos[j.ID]; ok {
		heap.Remove(&stream.ready, i)
	} else {
		heap.Remove(&stream.delayed, stream.delayed.pos[j.ID])
	}
	if stream.ready.Len()+stream.delayed.Len() == 0 {
		delete(q, k)
	}
}

func (s *jobStream) peek(now time.Time) *Job {
	for s.delayed.Len() > 0 && !s.delayed.rows[0].RunAt.After(now) {
		heap.Push(&s.ready, heap.Pop(&s.delayed))
	}
	// A wall clock can step backwards. Do not issue a not-yet-due lease.
	for s.ready.Len() > 0 && s.ready.rows[0].RunAt.After(now) {
		heap.Push(&s.delayed, heap.Pop(&s.ready))
	}
	if s.ready.Len() == 0 {
		return nil
	}
	return s.ready.rows[0]
}

// take plans the complete multi-claim before changing any execution state.
// Only the chosen heap heads are removed. Never wrap an exhausted token.
func (m *MemoryBackend) take(req ClaimRequest, now time.Time) ([]*Job, error) {
	q := m.queues[req.Queue]
	reserved := map[string]int{}
	var taken []*Job
	for len(taken) < req.Limit {
		var best *Job
		for k, s := range q {
			if req.AcceptedJobTypes != nil && !slices.Contains(req.AcceptedJobTypes, k.typ) {
				continue
			}
			if k.runID != "" {
				r := m.runs[k.runID]
				if r.ControlStatus != RunControlActive || int(r.RunningItems)+reserved[k.runID] >= r.RunConcurrency {
					continue
				}
			}
			if j := s.peek(now); j != nil && (best == nil || precedes(j, best, false)) {
				best = j
			}
		}
		if best == nil {
			break
		}
		if best.FencingToken == math.MaxInt64 {
			for _, j := range taken {
				m.push(j, now)
			}
			return nil, ErrInvalidTransition
		}
		m.removeWaiting(best)
		reserved[best.RunID]++
		taken = append(taken, best)
	}
	return taken, nil
}
