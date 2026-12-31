package jobloom

import (
	"encoding/json"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// DefaultLease applies to claims and renewals when a duration is omitted.
const DefaultLease = 30 * time.Second

func instant(t time.Time) time.Time {
	return t.UTC().Truncate(time.Millisecond)
}

// ValidInstant reports whether an absolute time survives the v1 wire range.
// Compare before UnixMilli conversion so an extreme year cannot wrap.
func ValidInstant(t time.Time) bool {
	return !t.Before(time.UnixMilli(0)) && t.Before(time.UnixMilli(100_000_000_000_000))
}

func validJSON(raw json.RawMessage) bool {
	return utf8.Valid(raw) && json.Valid(raw)
}

func validName(v string) bool {
	return strings.TrimSpace(v) != "" && utf8.ValidString(v) && strings.IndexFunc(v, unicode.IsControl) < 0
}

func validID(v string) bool {
	return validName(v) && !strings.ContainsAny(v, `/\`) && v != "." && v != ".."
}

// NormalizeLease applies the default and rejects negative or submillisecond
// durations instead of silently producing an already expired lease.
func NormalizeLease(lease time.Duration) (time.Duration, error) {
	if lease == 0 {
		return DefaultLease, nil
	}
	if lease < time.Millisecond {
		return 0, ErrInvalidArgument
	}
	return lease.Truncate(time.Millisecond), nil
}

// Normalize applies v1 defaults, without changing the caller's request or payload.
func (r EnqueueRequest) Normalize() (EnqueueRequest, error) {
	if r.Queue == "" {
		r.Queue = "default"
	}
	if r.MaxAttempts == 0 {
		r.MaxAttempts = 3
	}
	if len(r.Payload) == 0 {
		r.Payload = json.RawMessage("{}")
	}
	if !validName(r.JobType) || !validName(r.Queue) || r.MaxAttempts < 1 || r.MaxAttempts > math.MaxInt32 || !validJSON(r.Payload) || !r.RunAt.IsZero() && !ValidInstant(r.RunAt) {
		return EnqueueRequest{}, ErrInvalidArgument
	}
	r.RunAt = instant(r.RunAt)
	return r, nil
}

// Normalize sets an omitted limit to one, leaving accepted-type semantics intact.
func (r ClaimRequest) Normalize() (ClaimRequest, error) {
	if r.Queue == "" {
		r.Queue = "default"
	}
	if r.Limit == 0 {
		r.Limit = 1
	}
	if r.Limit < 1 || !validName(r.WorkerID) || !validName(r.Queue) {
		return ClaimRequest{}, ErrInvalidArgument
	}
	for _, typ := range r.AcceptedJobTypes {
		if !validName(typ) {
			return ClaimRequest{}, ErrInvalidArgument
		}
	}
	var err error
	r.LeaseDuration, err = NormalizeLease(r.LeaseDuration)
	return r, err
}

// Normalize validates all items before admission and copies the item slice.
func (r SubmitRunRequest) Normalize() (SubmitRunRequest, error) {
	if r.Queue == "" {
		r.Queue = "default"
	}
	if r.MaxAttempts == 0 {
		r.MaxAttempts = 3
	}
	if r.RunConcurrency == 0 {
		r.RunConcurrency = 1
	}
	if len(r.Items) == 0 || len(r.Items) > math.MaxInt32 || r.RunConcurrency < 1 || r.RunConcurrency > math.MaxInt32 || len(r.Metadata) > 0 && !validJSON(r.Metadata) {
		return SubmitRunRequest{}, ErrInvalidArgument
	}
	items := make([]SubmitRunItem, len(r.Items))
	keys := make(map[string]bool)
	for i, item := range r.Items {
		input, err := item.Request(r).Normalize()
		if err != nil {
			return SubmitRunRequest{}, err
		}
		if item.DedupKey != "" && keys[item.DedupKey] {
			return SubmitRunRequest{}, ErrAlreadyExists
		}
		keys[item.DedupKey] = true
		item.Payload = input.Payload
		items[i] = item
	}
	r.Items = items
	return r, nil
}

// Request expands an item with the enclosing Run's defaults.
func (i SubmitRunItem) Request(r SubmitRunRequest) EnqueueRequest {
	return EnqueueRequest{Queue: r.Queue, JobType: r.TaskType, MaxAttempts: r.MaxAttempts,
		ItemKey: i.ItemKey, DedupKey: i.DedupKey, Priority: i.Priority, Payload: i.Payload,
		TraceParent: i.TraceParent, CacheKey: i.CacheKey}
}

// Normalize validates common scheduling fields before storing a definition.
func (d ScheduleDef) Normalize() (ScheduleDef, error) {
	if !validID(d.ID) {
		return ScheduleDef{}, ErrInvalidArgument
	}
	if d.Name == "" {
		d.Name = d.ID
	}
	if d.Mode == "" {
		d.Mode = ScheduleModeCAS
	}
	if d.Timezone == "" {
		d.Timezone = "UTC"
	}
	if _, err := time.LoadLocation(d.Timezone); err != nil || d.Timezone == "Local" || !validName(d.Name) || (d.Mode != ScheduleModeCAS && d.Mode != ScheduleModeLeader) {
		return ScheduleDef{}, ErrInvalidArgument
	}
	if d.CronExpr == "" {
		if d.IntervalSeconds <= 0 || d.IntervalSeconds > math.MaxInt32 {
			return ScheduleDef{}, ErrInvalidArgument
		}
	} else {
		if _, err := parseCron(d.CronExpr); d.IntervalSeconds != 0 || err != nil {
			return ScheduleDef{}, ErrInvalidArgument
		}
	}
	return d, nil
}

// Normalize applies the default page size. The extra row is for next_cursor.
func (p Page) Normalize() (Page, error) {
	if p.Limit == 0 {
		p.Limit = 50
	}
	if p.Limit < 1 || p.Limit > 201 || (p.Before != nil && (!validID(p.Before.ID) || !ValidInstant(p.Before.Time))) {
		return Page{}, ErrInvalidArgument
	}
	return p, nil
}

// Includes reports if a row falls strictly after the cursor in descending order.
func (p Page) Includes(t time.Time, id string) bool {
	return p.Before == nil || t.Before(p.Before.Time) || t.Equal(p.Before.Time) && id < p.Before.ID
}

// Valid reports whether the status is a lifecycle value, not a wildcard.
func (s JobStatus) Valid() bool {
	switch s {
	case JobStatusPending, JobStatusRunning, JobStatusRetryWait, JobStatusCompleted, JobStatusDead, JobStatusCancelled:
		return true
	}
	return false
}

// Valid reports whether the status is a lifecycle value, not a wildcard.
func (s RunStatus) Valid() bool {
	switch s {
	case RunStatusPending, RunStatusRunning, RunStatusCompleted, RunStatusFailed, RunStatusPartialFailed, RunStatusCancelled:
		return true
	}
	return false
}
