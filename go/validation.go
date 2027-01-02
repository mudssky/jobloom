package jobloom

import (
	"bytes"
	"cmp"
	"encoding/json"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mudssky/jobloom/go/internal/opswire"
	"github.com/mudssky/jobloom/go/internal/timezone"
	"github.com/robfig/cron/v3"
)

// DefaultLease applies to claims and renewals when a duration is omitted.
const DefaultLease = 30 * time.Second

func instant(t time.Time) time.Time {
	return t.UTC().Truncate(time.Millisecond)
}

// ValidInstant reports whether an absolute time survives the v1 wire range.
// Compare before UnixMilli conversion so an extreme year cannot wrap.
func ValidInstant(t time.Time) bool {
	return opswire.ValidInstant(t)
}

func validJSON(raw json.RawMessage) bool {
	return utf8.Valid(raw) && json.Valid(raw)
}

func validName(v string) bool {
	return opswire.ValidText(v)
}

func validPhase(label string) bool {
	return validName(label) && strings.TrimSpace(label) == label && utf8.RuneCountInString(label) <= 64
}

func validID(v string) bool {
	return opswire.ValidID(v)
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
	r.Queue = cmp.Or(r.Queue, "default")
	r.MaxAttempts = cmp.Or(r.MaxAttempts, 3)
	if len(r.Payload) == 0 {
		r.Payload = json.RawMessage("{}")
	}
	if !validName(r.JobType) || !validName(r.Queue) || r.MaxAttempts < 1 || r.MaxAttempts > math.MaxInt32 ||
		!validJSON(r.Payload) || !r.RunAt.IsZero() && !ValidInstant(r.RunAt) ||
		r.ConcurrencyKey != "" && !validName(r.ConcurrencyKey) ||
		r.ExecutionTimeout != nil && !ValidGovernanceDelay(*r.ExecutionTimeout) ||
		r.ExpiresAt != nil && !exactInstant(*r.ExpiresAt) {
		return EnqueueRequest{}, ErrInvalidArgument
	}
	r.RunAt = instant(r.RunAt)
	r.ExecutionTimeout = clonePtr(r.ExecutionTimeout)
	if r.ExpiresAt != nil {
		t := r.ExpiresAt.UTC()
		r.ExpiresAt = &t
	}
	return r, nil
}

// Normalize sets an omitted limit to one, leaving accepted-type semantics intact.
func (r ClaimRequest) Normalize() (ClaimRequest, error) {
	r.Queue = cmp.Or(r.Queue, "default")
	r.Limit = cmp.Or(r.Limit, 1)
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
	r.Queue = cmp.Or(r.Queue, "default")
	r.MaxAttempts = cmp.Or(r.MaxAttempts, 3)
	r.RunConcurrency = cmp.Or(r.RunConcurrency, 1)
	if len(r.Items) == 0 || len(r.Items) > math.MaxInt32 || r.RunConcurrency < 1 || r.RunConcurrency > math.MaxInt32 ||
		len(r.Metadata) > 0 && !validJSON(r.Metadata) {
		return SubmitRunRequest{}, ErrInvalidArgument
	}
	if r.OnFinish != nil {
		p, err := r.OnFinish.Normalize()
		if err != nil {
			return SubmitRunRequest{}, err
		}
		r.OnFinish = &p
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
		item.Payload, item.ExecutionTimeout, item.ExpiresAt = input.Payload, input.ExecutionTimeout, input.ExpiresAt
		items[i] = item
	}
	r.Items = items
	return r, nil
}

// Request expands an item with the enclosing Run's defaults.
func (i SubmitRunItem) Request(r SubmitRunRequest) EnqueueRequest {
	return EnqueueRequest{Queue: r.Queue, JobType: r.TaskType, MaxAttempts: r.MaxAttempts,
		ItemKey: i.ItemKey, DedupKey: i.DedupKey, ConcurrencyKey: i.ConcurrencyKey, Priority: i.Priority, Payload: i.Payload,
		TraceParent: i.TraceParent, CacheKey: i.CacheKey, ExecutionTimeout: i.ExecutionTimeout, ExpiresAt: i.ExpiresAt}
}

// Normalize validates common scheduling fields before storing a definition.
func (d ScheduleDef) Normalize() (ScheduleDef, error) {
	def, _, err := d.normalizedPlan()
	return def, err
}

func (d ScheduleDef) normalizedPlan() (ScheduleDef, cron.Schedule, error) {
	d.Name = cmp.Or(d.Name, d.ID)
	d.Mode = cmp.Or(d.Mode, ScheduleModeCAS)
	var ok bool
	d.Timezone, ok = timezone.Lookup(cmp.Or(d.Timezone, "UTC"))
	if !ok || !d.ValidForInventory() {
		return ScheduleDef{}, nil, ErrInvalidArgument
	}
	if d.CronExpr == "" {
		return d, nil, nil
	}
	plan, err := parseCron(d.CronExpr)
	if err != nil {
		return ScheduleDef{}, nil, err
	}
	return d, plan, nil
}

// ValidForInventory checks the stored shape without granting execution.
// Legacy zones and numeric Cron dialects remain readable for explicit repair.
func (d ScheduleDef) ValidForInventory() bool {
	if !validID(d.ID) || !validName(d.Timezone) || !validName(d.Name) || (d.Mode != ScheduleModeCAS && d.Mode != ScheduleModeLeader) {
		return false
	}
	if d.CronExpr == "" {
		return d.IntervalSeconds > 0 && d.IntervalSeconds <= math.MaxInt32
	}
	return d.IntervalSeconds == 0 && validName(d.CronExpr)
}

// Normalize applies the default page size. The extra row is for next_cursor.
func (p Page) Normalize() (Page, error) {
	p.Limit = cmp.Or(p.Limit, opswire.DefaultLimit)
	if p.Limit < 1 || p.Limit > opswire.MaxLimit+1 || (p.Before != nil && (!validID(p.Before.ID) || !ValidInstant(p.Before.Time))) {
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

// Valid reports whether the status is a defined worker presence state.
func (s WorkerStatus) Valid() bool {
	switch s {
	case WorkerStatusOnline, WorkerStatusDraining, WorkerStatusOffline:
		return true
	}
	return false
}

func validateNameList(items []string, maxLen int) ([]string, error) {
	if len(items) > maxLen {
		return nil, ErrInvalidArgument
	}
	out := make([]string, len(items))
	for i, item := range items {
		if !validName(item) {
			return nil, ErrInvalidArgument
		}
		out[i] = item
	}
	return out, nil
}

// NormalizeUpsert applies defaults and validates a worker registration.
func (r WorkerRegistration) NormalizeUpsert() (WorkerRegistration, error) {
	if !validID(r.WorkerID) {
		return WorkerRegistration{}, ErrInvalidArgument
	}
	r.ServiceName = cmp.Or(r.ServiceName, "default")
	r.Concurrency = cmp.Or(r.Concurrency, 1)
	r.Status = cmp.Or(r.Status, WorkerStatusOnline)
	if !validName(r.ServiceName) || r.Concurrency < 1 || r.Concurrency > 4096 || !r.Status.Valid() {
		return WorkerRegistration{}, ErrInvalidArgument
	}
	var err error
	if r.Queues, err = validateNameList(r.Queues, 64); err != nil {
		return WorkerRegistration{}, err
	}
	if r.JobTypes, err = validateNameList(r.JobTypes, 1024); err != nil {
		return WorkerRegistration{}, err
	}
	if bytes.Equal(bytes.TrimSpace(r.Metadata), []byte("null")) {
		r.Metadata = nil
	}
	return r.normalizeMetadataAndTTL()
}

// NormalizeHeartbeat validates a worker heartbeat refresh without overwriting
// omitted optional slices or concurrency.
func (r WorkerRegistration) NormalizeHeartbeat() (WorkerRegistration, error) {
	if !validID(r.WorkerID) {
		return WorkerRegistration{}, ErrInvalidArgument
	}
	if r.Status != "" && !r.Status.Valid() {
		return WorkerRegistration{}, ErrInvalidArgument
	}
	if r.Concurrency != 0 && (r.Concurrency < 1 || r.Concurrency > 4096) {
		return WorkerRegistration{}, ErrInvalidArgument
	}
	var err error
	if r.Queues != nil {
		if r.Queues, err = validateNameList(r.Queues, 64); err != nil {
			return WorkerRegistration{}, err
		}
	}
	if r.JobTypes != nil {
		if r.JobTypes, err = validateNameList(r.JobTypes, 1024); err != nil {
			return WorkerRegistration{}, err
		}
	}
	return r.normalizeMetadataAndTTL()
}

func (r WorkerRegistration) normalizeMetadataAndTTL() (WorkerRegistration, error) {
	if r.TTL%time.Millisecond != 0 {
		return WorkerRegistration{}, ErrInvalidArgument
	}
	if len(r.Metadata) > 0 {
		if !validJSON(r.Metadata) {
			return WorkerRegistration{}, ErrInvalidArgument
		}
		r.Metadata = bytes.Clone(bytes.TrimSpace(r.Metadata))
	} else {
		r.Metadata = nil
	}
	ttl, err := NormalizeLease(r.TTL)
	if err != nil {
		return WorkerRegistration{}, err
	}
	r.TTL = ttl
	return r, nil
}

// Normalize validates exact worker filter predicates.
func (f WorkerFilter) Normalize() (WorkerFilter, error) {
	if f.Status != "" && !f.Status.Valid() {
		return WorkerFilter{}, ErrInvalidArgument
	}
	if f.Queue != "" && !validName(f.Queue) {
		return WorkerFilter{}, ErrInvalidArgument
	}
	if f.JobType != "" && !validName(f.JobType) {
		return WorkerFilter{}, ErrInvalidArgument
	}
	return f, nil
}

// Project applies a normalized filter to a worker at the store's read time.
// Expiry affects the returned status, never the registered worker or its TTL.
func (f WorkerFilter) Project(w Worker, now time.Time) (Worker, bool) {
	if !w.ExpiresAt.After(now) {
		w.Status = WorkerStatusOffline
	}
	return w, (f.Status == "" || w.Status == f.Status) &&
		(f.Queue == "" || slices.Contains(w.Queues, f.Queue)) &&
		(f.JobType == "" || slices.Contains(w.JobTypes, f.JobType))
}

// Normalize validates a shared resource limit configuration. At least one of
// MaxConcurrency (>0) or MinInterval (>=0, whole milliseconds) must be set.
func (l ResourceLimit) Normalize() (ResourceLimit, error) {
	if !validName(l.ResourceKey) || (l.MaxConcurrency == nil && l.MinInterval == nil) {
		return ResourceLimit{}, ErrInvalidArgument
	}
	out := ResourceLimit{ResourceKey: l.ResourceKey}
	if l.MaxConcurrency != nil {
		mc := *l.MaxConcurrency
		if mc < 1 || mc > math.MaxInt32 {
			return ResourceLimit{}, ErrInvalidArgument
		}
		out.MaxConcurrency = &mc
	}
	if l.MinInterval != nil {
		mi := *l.MinInterval
		if mi < 0 || mi%time.Millisecond != 0 {
			return ResourceLimit{}, ErrInvalidArgument
		}
		out.MinInterval = &mi
	}
	return out, nil
}

// ValidWorkerID reports whether a worker identifier satisfies v1 ID rules.
func ValidWorkerID(id string) bool { return validID(id) }

// ValidResourceKey reports whether a concurrency_key / resource_key is valid.
func ValidResourceKey(key string) bool { return validName(key) }

// CloneStrings copies a string slice while guaranteeing a non-nil slice.
func CloneStrings(items []string) []string {
	if len(items) == 0 {
		return []string{}
	}
	return slices.Clone(items)
}
