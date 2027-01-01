package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"time"
	"unicode/utf8"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/dispatchwire"
	"github.com/mudssky/jobloom/go/internal/timezone"
)

func newID(kind string) string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	return kind + "_" + hex.EncodeToString(raw[:])
}

// A zero Go time is not a valid store instant. Nullable wire timestamps
// remain nil; all other times are integral UTC Unix milliseconds.
type stamp struct{ time.Time }

func (s *stamp) UnmarshalJSON(raw []byte) error {
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || n < 0 || n >= 100_000_000_000_000 {
		return jl.ErrInternal
	}
	s.Time = time.UnixMilli(n).UTC()
	return nil
}

func (s *stamp) ptr() *time.Time {
	if s == nil {
		return nil
	}
	return &s.Time
}

func (m args) putTime(key string, t *time.Time) error {
	if t == nil {
		return nil
	}
	if !jl.ValidInstant(*t) {
		return jl.ErrInvalidArgument
	}
	m[key] = t.UnixMilli()
	return nil
}

func (m args) page(p jl.Page) error {
	normalized, err := p.Normalize()
	if err != nil {
		return err
	}
	m["limit"] = normalized.Limit
	if p.Before != nil {
		m["before_ms"] = p.Before.Time.UnixMilli()
		m["before_id"] = p.Before.ID
	}
	return nil
}

func validJSON(value json.RawMessage) bool {
	return utf8.Valid(value) && json.Valid(value)
}

// The dispatcher stores *strings* containing JSON. Never pass application
// numbers through Lua cjson or Go's float64 interface{} representation.
// "null" as data must remain distinct from an absent storage column.
func unwrap(field *json.RawMessage) error {
	if len(*field) == 0 {
		return nil
	}
	var text string
	if err := json.Unmarshal(*field, &text); err != nil {
		return err
	}
	value := json.RawMessage(text)
	if !validJSON(value) {
		return jl.ErrInternal
	}
	*field = value
	return nil
}

// Native domain structs already give IDs, enums and decimal-string int64
// ordinals their exact types. Shadow only the columns encoded differently
// by Redis instead of maintaining a second complete domain model.
type row[T any] struct{ value T }

func (r *row[T]) UnmarshalJSON(raw []byte) error {
	switch dst := any(&r.value).(type) {
	case *jl.Job:
		v := struct {
			*jl.Job
			Created  stamp  `json:"created_at"`
			Updated  stamp  `json:"updated_at"`
			Run      stamp  `json:"run_at"`
			Started  *stamp `json:"started_at"`
			Finished *stamp `json:"finished_at"`
			Locked   *stamp `json:"locked_until"`
			Expiry   *stamp `json:"expires_at"`
			Timeout  *int64 `json:"execution_timeout_ms"`
		}{Job: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if dst.ID == "" || !dst.Status.Valid() || len(dst.Payload) == 0 || dst.FencingToken < 0 ||
			v.Created.IsZero() || v.Updated.IsZero() || v.Run.IsZero() {
			return jl.ErrInternal
		}
		dst.CreatedAt, dst.UpdatedAt, dst.RunAt = v.Created.Time, v.Updated.Time, v.Run.Time
		dst.StartedAt, dst.FinishedAt, dst.LockedUntil = v.Started.ptr(), v.Finished.ptr(), v.Locked.ptr()
		dst.ExpiresAt = v.Expiry.ptr()
		if v.Timeout != nil {
			if *v.Timeout < 1 || *v.Timeout > 86400000 {
				return jl.ErrInternal
			}
			d := time.Duration(*v.Timeout) * time.Millisecond
			dst.ExecutionTimeout = &d
		}
		if err := unwrap(&dst.Payload); err != nil {
			return err
		}
		return unwrap(&dst.Result)
	case *jl.Attempt:
		v := struct {
			*jl.Attempt
			Started  stamp  `json:"started_at"`
			Finished *stamp `json:"finished_at"`
			Deadline *stamp `json:"execution_deadline"`
		}{Attempt: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if dst.ID == "" || dst.JobID == "" || dst.AttemptNo <= 0 || dst.FencingToken <= 0 || v.Started.IsZero() {
			return jl.ErrInternal
		}
		dst.StartedAt, dst.FinishedAt = v.Started.Time, v.Finished.ptr()
		dst.ExecutionDeadline = v.Deadline.ptr()
		return unwrap(&dst.Result)
	case *jl.Run:
		v := struct {
			*jl.Run
			Created  stamp  `json:"created_at"`
			Updated  stamp  `json:"updated_at"`
			Started  *stamp `json:"started_at"`
			Finished *stamp `json:"finished_at"`
		}{Run: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if dst.ID == "" || !dst.Status.Valid() || v.Created.IsZero() || v.Updated.IsZero() {
			return jl.ErrInternal
		}
		dst.CreatedAt, dst.UpdatedAt = v.Created.Time, v.Updated.Time
		dst.StartedAt, dst.FinishedAt = v.Started.ptr(), v.Finished.ptr()
		return unwrap(&dst.Metadata)
	case *jl.ScheduleState:
		v := struct {
			*jl.ScheduleState
			Updated   stamp           `json:"updated_at"`
			Next      *stamp          `json:"next_run_at"`
			Last      *stamp          `json:"last_run_at"`
			Scheduled *stamp          `json:"last_scheduled_for"`
			Target    json.RawMessage `json:"target"`
		}{ScheduleState: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if dst.ID == "" || dst.Revision < 1 || v.Updated.IsZero() {
			return jl.ErrInternal
		}
		dst.UpdatedAt, dst.NextRunAt, dst.LastRunAt = v.Updated.Time, v.Next.ptr(), v.Last.ptr()
		dst.Timezone, _ = timezone.Lookup(dst.Timezone)
		dst.LastScheduledFor = v.Scheduled.ptr()
		if len(v.Target) > 0 {
			p, err := dispatchwire.Decode(v.Target, false)
			if err != nil {
				return err
			}
			dst.Target = &p.Target
		}
	case *jl.ScheduleDefinition:
		return decodeDefinition(raw, dst)
	case *jl.ScheduleDelivery:
		return decodeDelivery(raw, dst)
	case *jl.RunFinish:
		return decodeFinish(raw, dst)
	case *jl.ScheduleRun:
		v := struct {
			*jl.ScheduleRun
			Started   stamp  `json:"started_at"`
			Finished  *stamp `json:"finished_at"`
			Scheduled *stamp `json:"scheduled_for"`
			Locked    *stamp `json:"locked_until"`
		}{ScheduleRun: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if dst.ID == "" || dst.ScheduleID == "" || v.Started.IsZero() {
			return jl.ErrInternal
		}
		dst.StartedAt, dst.FinishedAt = v.Started.Time, v.Finished.ptr()
		dst.ScheduledFor, dst.LockedUntil = v.Scheduled.ptr(), v.Locked.ptr()
	case *jl.LeaderGuard:
		v := struct {
			*jl.LeaderGuard
			Expires stamp `json:"expires_at"`
		}{LeaderGuard: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if dst.Generation <= 0 || dst.LockName == "" || dst.HolderID == "" || v.Expires.IsZero() {
			return jl.ErrInternal
		}
		dst.ExpiresAt = v.Expires.Time
	case *jl.ClaimedJob:
		var v struct {
			Job     row[jl.Job]     `json:"job"`
			Attempt row[jl.Attempt] `json:"attempt"`
		}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		dst.Job, dst.Attempt = v.Job.value, v.Attempt.value
		if dst.Job.ID == "" || dst.Job.ID != dst.Attempt.JobID || dst.Job.ActiveAttemptID != dst.Attempt.ID ||
			dst.Job.FencingToken != dst.Attempt.FencingToken {
			return jl.ErrInternal
		}
	case *jl.EnqueueOutcome:
		var v struct {
			Job            row[jl.Job] `json:"job"`
			Deduplicated   *bool       `json:"deduplicated"`
			PriorityBumped *bool       `json:"priority_bumped"`
		}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if v.Job.value.ID == "" || v.Deduplicated == nil || v.PriorityBumped == nil {
			return jl.ErrInternal
		}
		dst.Job, dst.Deduplicated, dst.PriorityBumped = v.Job.value, *v.Deduplicated, *v.PriorityBumped
	case *jl.Worker:
		v := struct {
			*jl.Worker
			QueuesJSON   string `json:"queues_json"`
			JobTypesJSON string `json:"job_types_json"`
			Started      stamp  `json:"started_at"`
			Heartbeat    stamp  `json:"last_heartbeat_at"`
			Expires      stamp  `json:"expires_at"`
			Updated      stamp  `json:"updated_at"`
		}{Worker: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if dst.WorkerID == "" || dst.ServiceName == "" || dst.Concurrency < 1 || !dst.Status.Valid() ||
			v.Started.IsZero() || v.Heartbeat.IsZero() || v.Expires.IsZero() || v.Updated.IsZero() {
			return jl.ErrInternal
		}
		if v.QueuesJSON == "" {
			v.QueuesJSON = "[]"
		}
		if v.JobTypesJSON == "" {
			v.JobTypesJSON = "[]"
		}
		if err := json.Unmarshal([]byte(v.QueuesJSON), &dst.Queues); err != nil {
			return jl.ErrInternal
		}
		if err := json.Unmarshal([]byte(v.JobTypesJSON), &dst.JobTypes); err != nil {
			return jl.ErrInternal
		}
		dst.Queues = jl.CloneStrings(dst.Queues)
		dst.JobTypes = jl.CloneStrings(dst.JobTypes)
		dst.StartedAt, dst.LastHeartbeatAt = v.Started.Time, v.Heartbeat.Time
		dst.ExpiresAt, dst.UpdatedAt = v.Expires.Time, v.Updated.Time
		return unwrap(&dst.Metadata)
	case *jl.ResourceLimit:
		v := struct {
			*jl.ResourceLimit
			MinIntervalMs *int64 `json:"min_interval_ms"`
			NextAllowed   *stamp `json:"next_allowed_at"`
			Cooldown      *stamp `json:"cooldown_until"`
			Updated       stamp  `json:"updated_at"`
		}{ResourceLimit: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if dst.ResourceKey == "" || (dst.MaxConcurrency == nil && v.MinIntervalMs == nil) || v.Updated.IsZero() {
			return jl.ErrInternal
		}
		if v.MinIntervalMs != nil {
			if *v.MinIntervalMs < 0 {
				return jl.ErrInternal
			}
			d := time.Duration(*v.MinIntervalMs) * time.Millisecond
			dst.MinInterval = &d
		}
		dst.NextAllowedAt = v.NextAllowed.ptr()
		dst.CooldownUntil = v.Cooldown.ptr()
		dst.UpdatedAt = v.Updated.Time
	case *jl.QueuePause:
		var v struct {
			ID      string `json:"id"`
			Queue   string `json:"queue"`
			JobType string `json:"job_type"`
			At      stamp  `json:"paused_at"`
		}
		if err := json.Unmarshal(raw, &v); err != nil || v.ID == "" || v.Queue == "" || v.At.IsZero() {
			return jl.ErrInternal
		}
		*dst = jl.QueuePause{ID: v.ID, Queue: v.Queue, JobType: v.JobType, PausedAt: v.At.Time}
	case *jl.DeadJob:
		var v struct {
			ID            string       `json:"id"`
			Queue         string       `json:"queue"`
			JobType       string       `json:"job_type"`
			LastErrorCode string       `json:"last_error_code"`
			Finished      stamp        `json:"finished_at"`
			Token         *int64       `json:"fencing_token,string"`
			Status        jl.JobStatus `json:"status"`
			RunID         string       `json:"run_id"`
		}
		if err := json.Unmarshal(raw, &v); err != nil || v.ID == "" || v.Queue == "" || v.JobType == "" || v.Finished.IsZero() ||
			v.Token == nil || *v.Token < 0 || v.RunID != "" || v.Status != jl.JobStatusDead {
			return jl.ErrInternal
		}
		*dst = jl.DeadJob{ID: v.ID, Queue: v.Queue, JobType: v.JobType, LastErrorCode: v.LastErrorCode, FinishedAt: v.Finished.Time, FencingToken: *v.Token}
	case *jl.ConfigEntry:
		v := struct {
			*jl.ConfigEntry
			Updated stamp `json:"updated_at"`
		}{ConfigEntry: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if !jl.ValidConfigScopeType(dst.ScopeType) || dst.ScopeID == "" || dst.Namespace == "" || dst.Revision < 1 || v.Updated.IsZero() {
			return jl.ErrInternal
		}
		dst.UpdatedAt = v.Updated.Time
		return unwrap(&dst.Config)
	case *jl.ConfigSchema:
		v := struct {
			*jl.ConfigSchema
			Updated stamp `json:"updated_at"`
		}{ConfigSchema: dst}
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		if dst.Namespace == "" || v.Updated.IsZero() {
			return jl.ErrInternal
		}
		dst.UpdatedAt = v.Updated.Time
		return unwrap(&dst.Schema)
	default:
		return jl.ErrInternal
	}
	return nil
}

func one[T any](ctx context.Context, b *Backend, op string, params args) (T, error) {
	var r row[T]
	if err := b.dispatch(ctx, op, params, &r); err != nil {
		var zero T
		return zero, err
	}
	return r.value, nil
}

func many[T any](ctx context.Context, b *Backend, op string, params args) ([]T, error) {
	var rows []row[T]
	if err := b.dispatch(ctx, op, params, &rows); err != nil {
		return nil, err
	}
	if rows == nil {
		return nil, malformed(readOperation(op))
	}
	out := make([]T, len(rows))
	for i := range rows {
		out[i] = rows[i].value
	}
	return out, nil
}
