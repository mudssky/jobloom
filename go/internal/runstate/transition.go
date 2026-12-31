// Package runstate applies member changes without depending on a store or the
// public SDK (which itself uses this package for the memory backend).
package runstate

import "time"

// Progress is the part of a locked parent needed to account for one member.
type Progress[Status ~string] struct {
	Status                                Status
	Running, Completed, Failed, Cancelled int64
	Total                                 int64
	ControlCancelled                      bool
	StartedAt, FinishedAt                 *time.Time
}

// Transition applies a validated change once, using the member's timestamp.
// A manual retry takes a dead member out of the terminal count, reopening the
// parent without changing the time of its first claim.
func Transition[Status, JobStatus ~string](p Progress[Status], from, to JobStatus, now *time.Time) Progress[Status] {
	switch from {
	case "running":
		p.Running--
	case "dead":
		p.Failed--
	}
	switch to {
	case "running":
		p.Running++
		if p.StartedAt == nil {
			p.StartedAt = now
		}
	case "completed":
		p.Completed++
	case "dead":
		p.Failed++
	case "cancelled":
		p.Cancelled++
	}
	if p.Completed+p.Failed+p.Cancelled != p.Total {
		p.FinishedAt = nil
		if p.StartedAt != nil {
			p.Status = "running"
		}
		return p
	}
	p.FinishedAt = now
	switch {
	case p.ControlCancelled:
		p.Status = "cancelled"
	case p.Completed == p.Total:
		p.Status = "completed"
	case p.Completed == 0:
		p.Status = "failed"
	default:
		p.Status = "partial_failed"
	}
	return p
}
