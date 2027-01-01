package redis

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/claimstats"
	"github.com/mudssky/jobloom/go/internal/opswire"
	"github.com/mudssky/jobloom/go/internal/timezone"
)

var _ jl.DispatchStore = (*Backend)(nil)
var _ jl.RunFinishStore = (*Backend)(nil)

// DeclareSchedule stores the entire definition and its initial cursor in one script.
func (b *Backend) DeclareSchedule(ctx context.Context, req jl.ScheduleDeclaration, next time.Time) (jl.ScheduleState, error) {
	if b.local != nil {
		return jl.ScheduleState{}, jl.ErrInvalidTransition
	}
	if !jl.ValidInstant(next) || next.Nanosecond()%int(time.Millisecond) != 0 {
		return jl.ScheduleState{}, jl.ErrInvalidArgument
	}
	req, err := req.Normalize()
	if err != nil {
		return jl.ScheduleState{}, err
	}
	return b.writeSchedule(ctx, req.Definition, &next, &req.ExpectedRevision, &req.Target)
}

// SetSchedulePaused compares the observed Enqueue revision before changing it.
func (b *Backend) SetSchedulePaused(ctx context.Context, id string, revision int64, paused bool) (jl.ScheduleState, error) {
	if b.local != nil {
		return jl.ScheduleState{}, jl.ErrInvalidTransition
	}
	if !opswire.ValidID(id) {
		return jl.ScheduleState{}, jl.ErrInvalidArgument
	}
	return one[jl.ScheduleState](ctx, b, "set_schedule_paused", args{"schedule_id": id, "expected_revision": revision, "paused": paused})
}

// UnregisterSchedule preserves a revisioned tombstone and its retained history.
func (b *Backend) UnregisterSchedule(ctx context.Context, id string, revision int64) (jl.ScheduleState, error) {
	if b.local != nil {
		return jl.ScheduleState{}, jl.ErrInvalidTransition
	}
	if !opswire.ValidID(id) {
		return jl.ScheduleState{}, jl.ErrInvalidArgument
	}
	return one[jl.ScheduleState](ctx, b, "unregister_schedule", args{"schedule_id": id, "expected_revision": revision})
}

// ListDueSchedules seeks a bounded page by the exclusive (time, id) tuple.
func (b *Backend) ListDueSchedules(ctx context.Context, f jl.DueScheduleFilter) ([]jl.ScheduleState, error) {
	f, err := f.Normalize()
	if err != nil {
		return nil, err
	}
	p := args{"limit": f.Limit, "cutoff": f.Cutoff.UnixMilli()}
	if f.After != nil {
		p["after_ms"], p["after_id"] = f.After.Time.UnixMilli(), f.After.ID
	}
	rows, err := many[jl.ScheduleState](ctx, b, "list_due_schedules", p)
	if d := claimstats.DueFrom(ctx); d != nil {
		d.Rows, d.Statements = len(rows), 1
	}
	return rows, err
}

// DispatchSchedule authorizes the observed occurrence and admits its stored
// Job in the same Redis operation. There is never a local substitute.
func (b *Backend) DispatchSchedule(ctx context.Context, r jl.ScheduleDispatch) (jl.ScheduleDelivery, error) {
	if b.local != nil {
		return jl.ScheduleDelivery{}, jl.ErrInvalidTransition
	}
	if err := r.Validate(); err != nil {
		return jl.ScheduleDelivery{}, err
	}
	p := args{"schedule_id": r.ScheduleID, "instance_id": r.InstanceID, "expected_revision": r.ExpectedRevision, "job_id": newID("job"), "trigger_source": r.TriggerSource, "history_limit": b.historyLimit}
	if r.TriggerSource == jl.TriggerManual {
		p["request_id"] = r.RequestID
	} else {
		p["run_id"], p["scheduled_for"], p["next_run_at"] = newID("srun"), r.ScheduledFor.UnixMilli(), r.NextRunAt.UnixMilli()
		if g := r.Leader; g != nil {
			if g.LockName != "scheduler" || g.HolderID != r.InstanceID || g.Generation < 1 {
				return jl.ScheduleDelivery{}, jl.ErrFencingMismatch
			}
			select {
			case <-g.Lost():
				return jl.ScheduleDelivery{}, jl.ErrFencingMismatch
			default:
			}
			p["generation"] = strconv.FormatInt(g.Generation, 10)
		}
	}
	return one[jl.ScheduleDelivery](ctx, b, "dispatch_schedule", p)
}

// ListScheduleDefinitions is public-safe; an exact ID also finds a tombstone.
func (b *Backend) ListScheduleDefinitions(ctx context.Context, id string) ([]jl.ScheduleDefinition, error) {
	p := args{}
	if id != "" {
		if !opswire.ValidID(id) {
			return nil, jl.ErrInvalidArgument
		}
		p["schedule_id"] = id
	}
	return many[jl.ScheduleDefinition](ctx, b, "list_schedule_definitions", p)
}

// ListScheduleDeliveries includes the current status of retained target Jobs.
func (b *Backend) ListScheduleDeliveries(ctx context.Context, id string, page jl.Page) ([]jl.ScheduleDelivery, error) {
	p := args{"schedule_id": id}
	if !opswire.ValidID(id) {
		return nil, jl.ErrInvalidArgument
	}
	if err := p.page(page); err != nil {
		return nil, err
	}
	return many[jl.ScheduleDelivery](ctx, b, "list_schedule_deliveries", p)
}

// SubmitRunWithFinish validates the policy before submitting any members.
func (b *Backend) SubmitRunWithFinish(ctx context.Context, r jl.SubmitRunRequest) (jl.Run, error) {
	if r.OnFinish == nil {
		return jl.Run{}, jl.ErrInvalidArgument
	}
	return b.SubmitRun(ctx, r)
}

// ListRunFinishes reports immutable snapshots in descending generation order.
func (b *Backend) ListRunFinishes(ctx context.Context, id string) (jl.RunFinishHistory, error) {
	if !opswire.ValidID(id) {
		return jl.RunFinishHistory{}, jl.ErrInvalidArgument
	}
	rows, err := many[jl.RunFinish](ctx, b, "list_run_finishes", args{"run_id": id})
	return jl.RunFinishHistory{Finishes: rows, Truncated: len(rows) > 0 && rows[0].TerminalGeneration > 16}, err
}

func decodeDefinition(raw []byte, d *jl.ScheduleDefinition) error {
	var v struct {
		ID       string          `json:"id"`
		Kind     jl.ScheduleKind `json:"kind"`
		Revision int64           `json:"revision"`
		Deleted  bool            `json:"deleted"`
		Queue    string          `json:"queue"`
		JobType  string          `json:"job_type"`
		Schedule *struct {
			jl.ScheduleState
			Next *stamp `json:"next_run_at"`
			Last *stamp `json:"last_run_at"`
		} `json:"schedule"`
	}
	if json.Unmarshal(raw, &v) != nil || v.ID == "" || v.Revision < 1 || v.Deleted != (v.Schedule == nil) {
		return jl.ErrInternal
	}
	*d = jl.ScheduleDefinition{ID: v.ID, Kind: v.Kind, Revision: v.Revision, Deleted: v.Deleted, Queue: v.Queue, JobType: v.JobType}
	if s := v.Schedule; s != nil {
		if s.ID != d.ID {
			return jl.ErrInternal
		}
		s.NextRunAt, s.LastRunAt, s.Revision, s.Kind = s.Next.ptr(), s.Last.ptr(), d.Revision, d.Kind
		s.Timezone, _ = timezone.Lookup(s.Timezone)
		d.Schedule = &s.ScheduleState
	}
	return nil
}

func decodeDelivery(raw []byte, d *jl.ScheduleDelivery) error {
	var v struct {
		ID         string             `json:"id"`
		ScheduleID string             `json:"schedule_id"`
		Revision   int64              `json:"revision"`
		Trigger    jl.TriggerSource   `json:"trigger_source"`
		Scheduled  *stamp             `json:"scheduled_for"`
		Started    stamp              `json:"started_at"`
		Outcome    jl.DispatchOutcome `json:"outcome"`
		JobID      string             `json:"job_id"`
		Status     jl.JobStatus       `json:"job_status"`
	}
	if json.Unmarshal(raw, &v) != nil || v.ID == "" || v.ScheduleID == "" || v.Revision < 1 || v.Started.IsZero() || v.JobID == "" {
		return jl.ErrInternal
	}
	*d = jl.ScheduleDelivery{ID: v.ID, ScheduleID: v.ScheduleID, Revision: v.Revision, TriggerSource: v.Trigger, ScheduledFor: v.Scheduled.ptr(), StartedAt: v.Started.Time, Outcome: v.Outcome, JobID: v.JobID, JobStatus: v.Status}
	return nil
}

func decodeFinish(raw []byte, f *jl.RunFinish) error {
	var v struct {
		RunID      string             `json:"run_id"`
		Generation string             `json:"terminal_generation"`
		Status     jl.RunStatus       `json:"status"`
		Total      int64              `json:"total_items"`
		Completed  int64              `json:"completed_items"`
		Failed     int64              `json:"failed_items"`
		Cancelled  int64              `json:"cancelled_items"`
		Finished   stamp              `json:"finished_at"`
		Outcome    jl.DispatchOutcome `json:"outcome"`
		JobID      string             `json:"job_id"`
		JobStatus  jl.JobStatus       `json:"job_status"`
	}
	if json.Unmarshal(raw, &v) != nil || v.RunID == "" || !v.Status.Terminal() || v.Finished.IsZero() ||
		!opswire.ValidTerminalCounts(string(v.Status), v.Total, v.Completed, v.Failed, v.Cancelled) {
		return jl.ErrInternal
	}
	generation, err := strconv.ParseInt(v.Generation, 10, 64)
	if err != nil || generation < 1 || strconv.FormatInt(generation, 10) != v.Generation {
		return jl.ErrInternal
	}
	*f = jl.RunFinish{RunID: v.RunID, TerminalGeneration: generation, Status: v.Status, TotalItems: v.Total, CompletedItems: v.Completed, FailedItems: v.Failed, CancelledItems: v.Cancelled, FinishedAt: v.Finished.Time, Outcome: v.Outcome, JobID: v.JobID, JobStatus: v.JobStatus}
	return nil
}
