package jobloom

import (
	"encoding/json"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/mudssky/jobloom/go/internal/opswire"
)

// MarshalJSON keeps the nested live Schedule on the public allowlist.
func (v ScheduleDefinition) MarshalJSON() ([]byte, error) {
	if !validDefinition(v) {
		return nil, ErrInvalidArgument
	}
	return json.Marshal(definitionDTO(v))
}

// MarshalJSON preserves an explicit null Job status after target cleanup.
func (v ScheduleDelivery) MarshalJSON() ([]byte, error) { return json.Marshal(deliveryDTO(v)) }

// MarshalJSON keeps the exact decimal generation and the skipped branch.
func (v RunFinish) MarshalJSON() ([]byte, error) { return json.Marshal(finishDTO(v)) }

func definitionDTO(v ScheduleDefinition) map[string]any {
	out := map[string]any{"id": v.ID, "kind": v.Kind, "revision": v.Revision, "deleted": v.Deleted}
	if !v.Deleted {
		out["schedule"] = scheduleDTO(*v.Schedule)
		if v.Kind == ScheduleEnqueue {
			out["queue"], out["job_type"] = v.Queue, v.JobType
		}
	}
	return out
}

func jobStatusDTO(status JobStatus) any {
	if status == "" {
		return nil
	}
	return status
}

func deliveryDTO(v ScheduleDelivery) map[string]any {
	out := map[string]any{"id": v.ID, "schedule_id": v.ScheduleID, "revision": v.Revision, "trigger_source": v.TriggerSource,
		"scheduled_for": nil, "started_at": stamp(v.StartedAt), "outcome": v.Outcome, "job_id": v.JobID, "job_status": jobStatusDTO(v.JobStatus)}
	if v.ScheduledFor != nil {
		out["scheduled_for"] = stamp(*v.ScheduledFor)
	}
	return out
}

func finishDTO(v RunFinish) map[string]any {
	out := map[string]any{"run_id": v.RunID, "terminal_generation": strconv.FormatInt(v.TerminalGeneration, 10),
		"status": v.Status, "total_items": v.TotalItems, "completed_items": v.CompletedItems, "failed_items": v.FailedItems,
		"cancelled_items": v.CancelledItems, "finished_at": stamp(v.FinishedAt), "outcome": v.Outcome}
	if v.Outcome == DispatchEnqueued {
		out["job_id"], out["job_status"] = v.JobID, jobStatusDTO(v.JobStatus)
	}
	return out
}

func validDefinition(v ScheduleDefinition) bool {
	if !validID(v.ID) || v.Revision < 1 || v.Revision > math.MaxInt32 || v.Kind != ScheduleCallback && v.Kind != ScheduleEnqueue {
		return false
	}
	if v.Deleted {
		return v.Schedule == nil && v.Queue == "" && v.JobType == ""
	}
	s := v.Schedule
	if s == nil || s.ID != v.ID || s.Deleted || s.Target != nil || s.ConsecutiveFailures < 0 || s.LastDurationMs != nil && *s.LastDurationMs < 0 {
		return false
	}
	if s.LastStatus != "" && s.LastStatus != ScheduleRunCompleted && s.LastStatus != ScheduleRunFailed && s.LastStatus != ScheduleRunSkipped ||
		s.RunningRunID != "" && !validID(s.RunningRunID) || s.NextRunAt != nil && !exactInstant(*s.NextRunAt) || s.LastRunAt != nil && !exactInstant(*s.LastRunAt) {
		return false
	}
	if d, err := s.ScheduleDef.Normalize(); err != nil || d != s.ScheduleDef {
		return false
	}
	if v.Kind == ScheduleEnqueue {
		return validName(v.Queue) && validName(v.JobType) && !s.AllowConcurrent && s.RunningRunID == ""
	}
	return v.Queue == "" && v.JobType == ""
}

func validDelivery(v ScheduleDelivery, id string) bool {
	if !validID(v.ID) || v.ScheduleID != id || v.Revision < 1 || v.Revision > math.MaxInt32 || !exactInstant(v.StartedAt) ||
		v.Outcome != DispatchEnqueued && v.Outcome != DispatchDeduplicated || !validID(v.JobID) || v.JobStatus != "" && !v.JobStatus.Valid() {
		return false
	}
	if v.TriggerSource == TriggerManual {
		req, ok := strings.CutPrefix(v.ID, "srun_")
		return ok && opswire.ValidIntent(req) && v.ScheduledFor == nil
	}
	return v.TriggerSource == TriggerSchedule && v.ScheduledFor != nil && exactInstant(*v.ScheduledFor) && !v.ScheduledFor.After(v.StartedAt)
}

func validFinishes(h RunFinishHistory, id string) bool {
	var newest int64
	if len(h.Finishes) > 0 {
		newest = h.Finishes[0].TerminalGeneration
	}
	if len(h.Finishes) != int(min(newest, 16)) || h.Truncated != (newest > 16) {
		return false
	}
	for i, v := range h.Finishes {
		if v.RunID != id || v.TerminalGeneration != newest-int64(i) || v.TerminalGeneration < 1 || !exactInstant(v.FinishedAt) ||
			!opswire.ValidTerminalCounts(string(v.Status), v.TotalItems, v.CompletedItems, v.FailedItems, v.CancelledItems) {
			return false
		}
		switch v.Outcome {
		case DispatchEnqueued:
			if !validID(v.JobID) || v.JobStatus != "" && !v.JobStatus.Valid() {
				return false
			}
		case DispatchSkipped:
			if v.JobID != "" || v.JobStatus != "" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (o *ops) listDefinitions(r *http.Request) (any, error) {
	q, err := inventoryQuery(r.URL.RawQuery, "id")
	if err != nil {
		return nil, err
	}
	id := q.Get("id")
	if id != "" && !validID(id) {
		return nil, ErrInvalidArgument
	}
	reader, ok := o.reader.(DispatchReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	rows, err := reader.ListScheduleDefinitions(r.Context(), id)
	if err != nil {
		return nil, err
	}
	for i, v := range rows {
		if !validDefinition(v) || id == "" && v.Deleted || id != "" && v.ID != id || i > 0 && v.ID <= rows[i-1].ID {
			return nil, ErrInternal
		}
	}
	return map[string]any{"definitions": project(rows, definitionDTO)}, nil
}

func (o *ops) listDeliveries(r *http.Request) (any, error) {
	p, _, err := queryPage(r)
	if err != nil {
		return nil, err
	}
	reader, ok := o.reader.(DispatchReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	id := r.PathValue("id")
	rows, err := reader.ListScheduleDeliveries(r.Context(), id, p)
	if err != nil {
		return nil, err
	}
	if len(rows) > p.Limit {
		return nil, ErrInternal
	}
	order := p
	for _, v := range rows {
		if !validDelivery(v, id) || !order.Includes(v.StartedAt, v.ID) {
			return nil, ErrInternal
		}
		order.Before = &PageCursor{Time: v.StartedAt, ID: v.ID}
	}
	return pageDTO("deliveries", p, rows, deliveryDTO, func(v ScheduleDelivery) (time.Time, string) { return v.StartedAt, v.ID }), nil
}

func (o *ops) listFinishes(r *http.Request) (any, error) {
	reader, ok := o.reader.(DispatchReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	id := r.PathValue("id")
	h, err := reader.ListRunFinishes(r.Context(), id)
	if err != nil {
		return nil, err
	}
	if !validFinishes(h, id) {
		return nil, ErrInternal
	}
	return map[string]any{"finishes": project(h.Finishes, finishDTO), "truncated": h.Truncated}, nil
}

func (o *ops) dispatchAction(op string) action {
	return func(r *http.Request) (any, error) {
		if o.control.dispatchPolicy == nil || !validName(o.control.dispatchNamespace) {
			return nil, ErrForbidden
		}
		if r.URL.RawQuery != "" {
			return nil, ErrInvalidArgument
		}
		raw, err := readJSONBody(r)
		if err != nil {
			return nil, err
		}
		a, ok := opswire.DecodeDispatchAction(op, raw, RejectSensitiveConfig)
		if !ok {
			return nil, ErrInvalidArgument
		}
		ctx := r.Context()
		var def ScheduleDefinition
		switch op {
		case "declare":
			req := ScheduleDeclaration{ExpectedRevision: a.Revision, Definition: ScheduleDef{ID: a.ID, Name: a.Name, Mode: ScheduleMode(a.Mode), Timezone: a.Timezone, IntervalSeconds: a.Interval, CronExpr: a.Cron},
				Target: DispatchTarget{Queue: a.Queue, JobType: a.JobType, Payload: a.Input}}
			def, err = o.control.declareSchedule(ctx, req, true)
		case "set-paused":
			def, err = o.control.SetSchedulePaused(ctx, a.ID, a.Revision, a.Paused)
		case "unregister":
			def, err = o.control.unregisterSchedule(ctx, a.ID, a.Revision, true)
		case "dispatch":
			v, err := o.control.DispatchScheduleNow(ctx, a.ID, a.Revision, a.RequestID)
			if err != nil {
				return nil, err
			}
			return deliveryDTO(v), nil
		default:
			return nil, ErrInvalidArgument
		}
		if err != nil {
			return nil, err
		}
		if !validDefinition(def) {
			return nil, ErrOutcomeUnknown
		}
		return definitionDTO(def), nil
	}
}
