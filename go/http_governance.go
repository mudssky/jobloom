package jobloom

import (
	"net/http"
	"time"

	"github.com/mudssky/jobloom/go/internal/opswire"
)

type pauseView struct {
	ID       string `json:"id"`
	Queue    string `json:"queue"`
	JobType  string `json:"job_type,omitempty"`
	PausedAt string `json:"paused_at"`
}

type deathView struct {
	ID            string `json:"id"`
	Queue         string `json:"queue"`
	JobType       string `json:"job_type"`
	FinishedAt    string `json:"finished_at"`
	FencingToken  int64  `json:"fencing_token,string"`
	LastErrorCode string `json:"last_error_code,omitempty"`
}

func (o *ops) listQueuePauses(r *http.Request) (any, error) {
	p, v, err := queryPage(r, "queue")
	if err != nil {
		return nil, err
	}
	reader, ok := o.reader.(GovernanceReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	rows, err := reader.ListQueuePauses(r.Context(), QueuePauseFilter{Page: p, Queue: v.Get("queue")})
	return pageDTO("pauses", p, rows, func(x QueuePause) pauseView {
		return pauseView{ID: x.ID, Queue: x.Queue, JobType: x.JobType, PausedAt: stamp(x.PausedAt)}
	}, func(x QueuePause) (time.Time, string) { return x.PausedAt, x.ID }), err
}

func (o *ops) previewDeadJobs(r *http.Request) (any, error) {
	p, v, err := queryPage(r, "queue", "job_type", "error_code", "finished_from", "finished_before")
	code := v.Get("error_code")
	from, before, valid := opswire.DeadWindow(v)
	// Reject an unreviewed filter before lookup, including empty result
	// sets: otherwise an empty page would still be a private-code oracle.
	if err != nil || p.Limit > 101 || !valid || code != "" && !o.labels[code] {
		return nil, ErrInvalidArgument
	}
	reader, ok := o.reader.(GovernanceReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	rows, err := reader.PreviewDeadJobs(r.Context(), DeadJobFilter{Page: p, Queue: v.Get("queue"),
		JobType: v.Get("job_type"), ErrorCode: code, FinishedFrom: from, FinishedBefore: before})
	return pageDTO("jobs", p, rows, func(j DeadJob) deathView {
		return deathView{ID: j.ID, Queue: j.Queue, JobType: j.JobType, FinishedAt: stamp(j.FinishedAt),
			FencingToken: j.FencingToken, LastErrorCode: o.label(j.LastErrorCode)}
	}, func(j DeadJob) (time.Time, string) { return j.FinishedAt, j.ID }), err
}

func governanceBody[T any](r *http.Request, decode func([]byte) (T, bool)) (T, error) {
	var zero T
	if r.URL.RawQuery != "" {
		return zero, ErrInvalidArgument
	}
	raw, err := readJSONBody(r)
	if err != nil {
		return zero, err
	}
	value, ok := decode(raw)
	if !ok {
		return zero, ErrInvalidArgument
	}
	return value, nil
}

func (o *ops) setPause(paused bool) action {
	return func(r *http.Request) (any, error) {
		p, err := governanceBody(r, opswire.DecodePauseTarget)
		if err != nil {
			return nil, err
		}
		switch {
		case p.JobType != "" && paused:
			return o.control.PauseJobType(r.Context(), p.Queue, p.JobType)
		case p.JobType != "":
			return o.control.ResumeJobType(r.Context(), p.Queue, p.JobType)
		case paused:
			return o.control.PauseQueue(r.Context(), p.Queue)
		default:
			return o.control.ResumeQueue(r.Context(), p.Queue)
		}
	}
}

func (o *ops) replayDeadJobs(r *http.Request) (any, error) {
	body, err := governanceBody(r, opswire.DecodeReplay)
	if err != nil {
		return nil, err
	}
	req := ReplayRequest{MaxPerSecond: body.MaxPerSecond, Targets: make([]ReplayTarget, len(body.Targets))}
	for i, t := range body.Targets {
		req.Targets[i] = ReplayTarget{ID: t.ID, FencingToken: t.Token}
	}
	rows, err := o.control.ReplayDeadJobs(r.Context(), req)
	if err != nil {
		return nil, err
	}
	if len(rows) != len(body.Targets) {
		return nil, ErrOutcomeUnknown
	}
	results := make([]retryResult, len(rows))
	for i, row := range rows {
		if row.ID != body.Targets[i].ID {
			return nil, ErrOutcomeUnknown
		}
		results[i] = retryResult{ID: row.ID, OK: row.Err == nil}
		if row.Err != nil {
			p := publicProblem(row.Err)
			results[i].Error = &p.body
		}
	}
	return map[string]any{"results": results}, nil
}

func (o *ops) expireJobs(r *http.Request) (any, error) {
	body, err := governanceBody(r, opswire.DecodeExpire)
	if err != nil {
		return nil, err
	}
	expired, err := o.control.ExpireJobs(r.Context(), body.Limit)
	return map[string]int{"expired": expired}, err
}
