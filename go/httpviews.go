package jobloom

import (
	"encoding/json"
	"time"

	"github.com/mudssky/jobloom/go/internal/opswire"
	"github.com/mudssky/jobloom/go/internal/timezone"
)

// Public DTOs are explicit allowlists, not aliases or embeddings of storage
// records. A new backend field must never implicitly become an Ops field.
type jobView struct {
	ID            string    `json:"id"`
	RunID         string    `json:"run_id,omitempty"`
	Queue         string    `json:"queue"`
	JobType       string    `json:"job_type"`
	Priority      Priority  `json:"priority"`
	Status        JobStatus `json:"status"`
	Phase         string    `json:"phase,omitempty"`
	Attempts      int       `json:"attempts"`
	MaxAttempts   int       `json:"max_attempts"`
	FencingToken  int64     `json:"fencing_token,string"`
	LastErrorCode string    `json:"last_error_code,omitempty"`
	CreatedAt     string    `json:"created_at"`
	RunAt         string    `json:"run_at"`
	StartedAt     string    `json:"started_at,omitempty"`
	FinishedAt    string    `json:"finished_at,omitempty"`
}

type attemptView struct {
	ID           string        `json:"id"`
	JobID        string        `json:"job_id"`
	AttemptNo    int64         `json:"attempt_no,string"`
	FencingToken int64         `json:"fencing_token,string"`
	Status       AttemptStatus `json:"status"`
	Phase        string        `json:"phase,omitempty"`
	ErrorCode    string        `json:"error_code,omitempty"`
	StartedAt    string        `json:"started_at"`
	FinishedAt   string        `json:"finished_at,omitempty"`
}

type runView struct {
	ID             string           `json:"id"`
	TaskType       string           `json:"task_type"`
	Queue          string           `json:"queue"`
	Status         RunStatus        `json:"status"`
	ControlStatus  RunControlStatus `json:"control_status"`
	ParentRunID    string           `json:"parent_run_id,omitempty"`
	RerunKind      string           `json:"rerun_kind,omitempty"`
	RunConcurrency int              `json:"run_concurrency"`
	TotalItems     int64            `json:"total_items"`
	CompletedItems int64            `json:"completed_items"`
	FailedItems    int64            `json:"failed_items"`
	CancelledItems int64            `json:"cancelled_items"`
	RunningItems   int64            `json:"running_items"`
	CreatedAt      string           `json:"created_at"`
	StartedAt      string           `json:"started_at,omitempty"`
	FinishedAt     string           `json:"finished_at,omitempty"`
}

type scheduleView struct {
	ID                  string            `json:"id"`
	Name                string            `json:"name"`
	CronExpr            string            `json:"cron_expr,omitempty"`
	IntervalSeconds     int64             `json:"interval_seconds,omitempty"`
	Timezone            string            `json:"timezone"`
	Mode                ScheduleMode      `json:"mode"`
	AllowConcurrent     bool              `json:"allow_concurrent"`
	Enabled             bool              `json:"enabled"`
	Paused              bool              `json:"paused"`
	RunningRunID        string            `json:"running_run_id,omitempty"`
	NextRunAt           string            `json:"next_run_at,omitempty"`
	LastRunAt           string            `json:"last_run_at,omitempty"`
	LastStatus          ScheduleRunStatus `json:"last_status,omitempty"`
	LastDurationMs      *int64            `json:"last_duration_ms,omitempty"`
	ConsecutiveFailures int               `json:"consecutive_failures"`
}

type scheduleRunView struct {
	ID            string            `json:"id"`
	ScheduleID    string            `json:"schedule_id"`
	InstanceID    string            `json:"instance_id"`
	Status        ScheduleRunStatus `json:"status"`
	TriggerSource TriggerSource     `json:"trigger_source"`
	ScheduledFor  string            `json:"scheduled_for,omitempty"`
	StartedAt     string            `json:"started_at"`
	FinishedAt    string            `json:"finished_at,omitempty"`
	DurationMs    *int64            `json:"duration_ms,omitempty"`
}

// workerView is the sanitized public Ops DTO; raw metadata_json is never exposed.
type workerView struct {
	WorkerID        string       `json:"worker_id"`
	ServiceName     string       `json:"service_name"`
	Queues          []string     `json:"queues"`
	JobTypes        []string     `json:"job_types"`
	Concurrency     int          `json:"concurrency"`
	Status          WorkerStatus `json:"status"`
	StartedAt       string       `json:"started_at"`
	LastHeartbeatAt string       `json:"last_heartbeat_at"`
	ExpiresAt       string       `json:"expires_at"`
}

type configView struct {
	ScopeType ConfigScopeType `json:"scope_type"`
	ScopeID   string          `json:"scope_id"`
	Namespace string          `json:"namespace"`
	Config    json.RawMessage `json:"config"`
	Revision  int64           `json:"revision"`
	UpdatedBy *string         `json:"updated_by,omitempty"`
	UpdatedAt string          `json:"updated_at"`
}

type configSchemaView struct {
	Namespace   string          `json:"namespace"`
	Schema      json.RawMessage `json:"schema"`
	Description *string         `json:"description,omitempty"`
	UpdatedAt   string          `json:"updated_at"`
}

func stamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

// MarshalJSON keeps the v1 UTC millisecond wire form even at an exact
// second, where time.Time would otherwise omit the fractional component.
func (s HealthSnapshot) MarshalJSON() ([]byte, error) {
	type snapshot HealthSnapshot
	return json.Marshal(struct {
		snapshot
		Timestamp string `json:"timestamp"`
	}{snapshot(s), stamp(s.Timestamp)})
}

func optionalStamp(t *time.Time) string {
	if t == nil {
		return ""
	}
	return stamp(*t)
}

func (o *ops) label(v string) string {
	if o.labels[v] {
		return v
	}
	return ""
}

func (o *ops) job(j Job) jobView {
	return jobView{
		ID: j.ID, RunID: j.RunID, Queue: j.Queue, JobType: j.JobType, Priority: j.Priority,
		Status: j.Status, Phase: o.label(j.Phase), Attempts: j.Attempts, MaxAttempts: j.MaxAttempts,
		FencingToken: j.FencingToken, LastErrorCode: o.label(j.LastErrorCode),
		CreatedAt: stamp(j.CreatedAt), RunAt: stamp(j.RunAt),
		StartedAt: optionalStamp(j.StartedAt), FinishedAt: optionalStamp(j.FinishedAt),
	}
}

func (o *ops) attempt(a Attempt) attemptView {
	return attemptView{ID: a.ID, JobID: a.JobID, AttemptNo: a.AttemptNo, FencingToken: a.FencingToken,
		Status: a.Status, Phase: o.label(a.Phase), ErrorCode: o.label(a.ErrorCode),
		StartedAt: stamp(a.StartedAt), FinishedAt: optionalStamp(a.FinishedAt)}
}

func runDTO(r Run) runView {
	return runView{
		ID: r.ID, TaskType: r.TaskType, Queue: r.Queue, Status: r.Status, ControlStatus: r.ControlStatus,
		ParentRunID: r.ParentRunID, RerunKind: r.RerunKind, RunConcurrency: r.RunConcurrency,
		TotalItems: r.TotalItems, CompletedItems: r.CompletedItems, FailedItems: r.FailedItems,
		CancelledItems: r.CancelledItems, RunningItems: r.RunningItems,
		CreatedAt: stamp(r.CreatedAt), StartedAt: optionalStamp(r.StartedAt), FinishedAt: optionalStamp(r.FinishedAt),
	}
}

func scheduleDTO(s ScheduleState) scheduleView {
	s.Timezone, _ = timezone.Lookup(s.Timezone)
	return scheduleView{ID: s.ID, Name: s.Name, CronExpr: s.CronExpr, IntervalSeconds: s.IntervalSeconds,
		Timezone: s.Timezone, Mode: s.Mode, AllowConcurrent: s.AllowConcurrent, Enabled: s.Enabled,
		Paused: s.Paused, RunningRunID: s.RunningRunID, NextRunAt: optionalStamp(s.NextRunAt),
		LastRunAt: optionalStamp(s.LastRunAt), LastStatus: s.LastStatus, LastDurationMs: s.LastDurationMs,
		ConsecutiveFailures: s.ConsecutiveFailures}
}

func executionDTO(r ScheduleRun) scheduleRunView {
	return scheduleRunView{ID: r.ID, ScheduleID: r.ScheduleID, InstanceID: r.InstanceID, Status: r.Status,
		TriggerSource: r.TriggerSource, ScheduledFor: optionalStamp(r.ScheduledFor),
		StartedAt: stamp(r.StartedAt), FinishedAt: optionalStamp(r.FinishedAt), DurationMs: r.DurationMs}
}

func workerDTO(w Worker) workerView {
	return workerView{
		WorkerID:        w.WorkerID,
		ServiceName:     w.ServiceName,
		Queues:          CloneStrings(w.Queues),
		JobTypes:        CloneStrings(w.JobTypes),
		Concurrency:     w.Concurrency,
		Status:          w.Status,
		StartedAt:       stamp(w.StartedAt),
		LastHeartbeatAt: stamp(w.LastHeartbeatAt),
		ExpiresAt:       stamp(w.ExpiresAt),
	}
}

func configDTO(c ConfigEntry) configView {
	var updatedBy *string
	if c.UpdatedBy != "" {
		v := c.UpdatedBy
		updatedBy = &v
	}
	cfg := c.Config
	if len(cfg) == 0 {
		cfg = json.RawMessage(`{}`)
	}
	return configView{
		ScopeType: c.ScopeType,
		ScopeID:   c.ScopeID,
		Namespace: c.Namespace,
		Config:    cfg,
		Revision:  c.Revision,
		UpdatedBy: updatedBy,
		UpdatedAt: stamp(c.UpdatedAt),
	}
}

func configSchemaDTO(s ConfigSchema) configSchemaView {
	var desc *string
	if s.Description != "" {
		v := s.Description
		desc = &v
	}
	return configSchemaView{
		Namespace:   s.Namespace,
		Schema:      s.Schema,
		Description: desc,
		UpdatedAt:   stamp(s.UpdatedAt),
	}
}

func project[T, V any](rows []T, view func(T) V) []V {
	out := make([]V, len(rows))
	for i, v := range rows {
		out[i] = view(v)
	}
	return out
}

// fetch.Limit includes one lookahead. A full last page is not a promise
// that another page exists; the cursor identifies the last returned row.
func pageDTO[T, V any](name string, fetch Page, rows []T, view func(T) V, key func(T) (time.Time, string)) map[string]any {
	out := make(map[string]any, 2)
	if len(rows) >= fetch.Limit {
		rows = rows[:fetch.Limit-1]
		t, id := key(rows[len(rows)-1])
		out["next_cursor"] = opswire.EncodeCursor(t, id)
	}
	out[name] = project(rows, view)
	return out
}
