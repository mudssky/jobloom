package jobloom

import (
	"container/heap"
	"time"
)

// One live deadline per ID. Updating in place keeps the inspection bound
// independent of heartbeat frequency and the number of old registrations.
type dueEntry struct {
	id string
	at time.Time
}

type dueIndex struct {
	rows []dueEntry
	pos  map[string]int
}

func (q *dueIndex) Len() int { return len(q.rows) }
func (q *dueIndex) Less(i, j int) bool {
	a, b := q.rows[i], q.rows[j]
	return a.at.Before(b.at) || a.at.Equal(b.at) && a.id < b.id
}
func (q *dueIndex) Swap(i, j int) {
	q.rows[i], q.rows[j] = q.rows[j], q.rows[i]
	q.pos[q.rows[i].id], q.pos[q.rows[j].id] = i, j
}
func (q *dueIndex) Push(v any) {
	e := v.(dueEntry)
	q.pos[e.id] = len(q.rows)
	q.rows = append(q.rows, e)
}
func (q *dueIndex) Pop() any {
	n := len(q.rows) - 1
	e := q.rows[n]
	delete(q.pos, e.id)
	q.rows[n] = dueEntry{}
	q.rows = q.rows[:n]
	return e
}
func (q *dueIndex) set(id string, at time.Time) {
	if i, ok := q.pos[id]; ok {
		q.rows[i].at = at
		heap.Fix(q, i)
		return
	}
	if q.pos == nil {
		q.pos = make(map[string]int)
	}
	heap.Push(q, dueEntry{id, at})
}
func (q *dueIndex) remove(id string) {
	if i, ok := q.pos[id]; ok {
		heap.Remove(q, i)
	}
}
func (q *dueIndex) due(now time.Time) string {
	if q.Len() == 0 || q.rows[0].at.After(now) {
		return ""
	}
	return q.rows[0].id
}
