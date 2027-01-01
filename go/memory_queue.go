package jobloom

import (
	"container/heap"
	"github.com/mudssky/jobloom/go/internal/claimstats"
	"math"
	"slices"
	"time"
)

// A queue merges resource heads. Each resource merges one ready heap
// per Run/type. Hiding a blocked key therefore costs one heap removal,
// even when thousands of its members precede the first eligible Job.
type streamKey struct{ typ, runID string }
type resourceStream struct {
	streams map[streamKey]*jobHeap
	heads   jobHeap
}
type memoryQueue struct {
	resources      map[string]*resourceStream
	ready, delayed jobHeap
}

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

func (h *jobHeap) head() *Job {
	if h.Len() == 0 {
		return nil
	}
	return h.rows[0]
}

func (h *jobHeap) replace(old, next *Job) {
	if old == next {
		return
	}
	if old != nil {
		heap.Remove(h, h.pos[old.ID])
	}
	if next != nil {
		heap.Push(h, next)
	}
}

func (q *memoryQueue) publish(group *resourceStream, old, next *Job) {
	head := group.heads.head()
	group.heads.replace(old, next)
	q.ready.replace(head, group.heads.head())
}

func (q *memoryQueue) addReady(j *Job) {
	g := q.resources[j.ConcurrencyKey]
	if g == nil {
		g = &resourceStream{streams: make(map[streamKey]*jobHeap)}
		q.resources[j.ConcurrencyKey] = g
	}
	k := streamKey{j.JobType, j.RunID}
	h := g.streams[k]
	if h == nil {
		h = &jobHeap{}
		g.streams[k] = h
	}
	prev := h.head()
	heap.Push(h, j)
	q.publish(g, prev, h.head())
}

func (m *MemoryBackend) push(j *Job, now time.Time) {
	q := m.queues[j.Queue]
	if q == nil {
		q = &memoryQueue{resources: make(map[string]*resourceStream), delayed: jobHeap{byTime: true}}
		m.queues[j.Queue] = q
	}
	if j.ExpiresAt != nil {
		m.expiry.set(j.ID, *j.ExpiresAt)
	}
	if j.RunAt.After(now) {
		heap.Push(&q.delayed, j)
	} else {
		q.addReady(j)
	}
}

func (m *MemoryBackend) removeWaiting(j *Job) {
	m.expiry.remove(j.ID)
	q := m.queues[j.Queue]
	if i, ok := q.delayed.pos[j.ID]; ok {
		heap.Remove(&q.delayed, i)
		return
	}
	g := q.resources[j.ConcurrencyKey]
	k := streamKey{j.JobType, j.RunID}
	h := g.streams[k]
	prev := h.head()
	heap.Remove(h, h.pos[j.ID])
	q.publish(g, prev, h.head())
	if h.Len() == 0 {
		delete(g.streams, k)
		if len(g.streams) == 0 {
			delete(q.resources, j.ConcurrencyKey)
		}
	}
}

// Promote a separate bounded page before inspecting candidates. If more
// Jobs became due, yield rather than awarding a lower-priority reservation.
func (q *memoryQueue) promote(now time.Time, stats *claimstats.Counts) bool {
	for n := 0; q.delayed.Len() > 0 && !q.delayed.head().RunAt.After(now); n++ {
		if n == 512 {
			return false
		}
		q.addReady(heap.Pop(&q.delayed).(*Job))
		stats.Add(0, 0, 1)
	}
	return true
}

// Plan all reservations before publishing any. Temporary exclusions are
// strictly local to this claim: reopening a gate restores original priority.
func (m *MemoryBackend) take(req ClaimRequest, now time.Time, stats *claimstats.Counts) ([]*Job, error) {
	q := m.queues[req.Queue]
	if q == nil || m.pauses[queueKey{req.Queue, ""}] != nil || !q.promote(now, stats) {
		return nil, nil
	}
	var taken, hiddenKeys, hiddenStreams, expired []*Job
	reserved := map[string]int{}
	picked := map[string]int{}
	paced := map[string]time.Time{}
	committed := false
	defer func() {
		for _, j := range hiddenKeys {
			heap.Push(&q.ready, j)
		}
		for _, j := range hiddenStreams {
			q.publish(q.resources[j.ConcurrencyKey], nil, j)
		}
		for _, j := range expired {
			m.push(j, now)
		}
		if !committed {
			for _, j := range taken {
				m.push(j, now)
			}
		}
	}()
	budget := min(4096, max(256, min(req.Limit, 256)*16))
	for ; budget > 0 && len(taken) < req.Limit && q.ready.Len() > 0; budget-- {
		stats.Add(1, 1, 0)
		j := q.ready.head()
		key := j.ConcurrencyKey
		rl := m.resourceLimits[key]
		if rl != nil && (rl.Blocked(now, m.runningByKey[key]+picked[key]) || paced[key].After(now)) {
			hiddenKeys = append(hiddenKeys, heap.Pop(&q.ready).(*Job))
			continue
		}
		r := m.runs[j.RunID]
		if req.AcceptedJobTypes != nil && !slices.Contains(req.AcceptedJobTypes, j.JobType) ||
			m.pauses[queueKey{j.Queue, j.JobType}] != nil ||
			r != nil && (r.ControlStatus != RunControlActive || r.FinishedAt != nil || int(r.RunningItems)+reserved[j.RunID] >= r.RunConcurrency) {
			q.publish(q.resources[key], j, nil)
			hiddenStreams = append(hiddenStreams, j)
			continue
		}
		if j.Expired(now) || j.RunAt.After(now) {
			// Clock reversal or elapsed start expiry. Only a separate expiry
			// pass may settle the latter; no claim-time budget charge.
			m.removeWaiting(j)
			expired = append(expired, j)
			continue
		}
		if j.FencingToken == math.MaxInt64 || j.Attempts >= j.MaxAttempts {
			return nil, ErrInvalidTransition
		}
		if _, err := j.ExecutionDeadline(now); err != nil {
			return nil, err
		}
		if rl != nil && rl.MinInterval != nil && *rl.MinInterval > 0 {
			next := now.Add(*rl.MinInterval)
			if !ValidInstant(next) {
				return nil, ErrInvalidArgument
			}
			paced[key] = next
		}
		m.removeWaiting(j)
		reserved[j.RunID]++
		picked[key]++
		taken = append(taken, j)
	}
	for key, t := range paced {
		rl := m.resourceLimits[key]
		rl.NextAllowedAt, rl.UpdatedAt = &t, now
	}
	committed = true
	return taken, nil
}
