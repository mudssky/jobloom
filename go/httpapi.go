package jobloom

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mudssky/jobloom/go/internal/opswire"
)

// Permission identifies an independent host-authorized capability.
type Permission string

const (
	OpsRead        Permission = "ops:read"
	OpsControl     Permission = "ops:control"
	OpsReplay      Permission = "ops:replay"
	OpsMaintenance Permission = "ops:maintenance"
	OpsDispatch    Permission = "ops:dispatch"
)

// HTTPOption configures one mount independently of other handlers.
type HTTPOption func(*ops)

// WithOpsWrites explicitly enables the write routes. Without a non-nil
// authorizer or controller this option grants no permission.
func WithOpsWrites() HTTPOption { return func(o *ops) { o.writes = true } }

// WithOpsAuthorizer requires a host decision before all resource access.
// Return nil to grant just the requested capability, ErrUnauthorized for
// missing credentials or any other error to deny. Cookie-based mounts must
// enforce CSRF protection in the host as well.
func WithOpsAuthorizer(fn func(*http.Request, Permission) error) HTTPOption {
	return func(o *ops) { o.authorize = fn }
}

// WithPublicLabels allows reviewed phase, error and step labels in Ops
// views. By default all handler-provided labels and messages are private.
func WithPublicLabels(labels ...string) HTTPOption {
	return func(o *ops) {
		for _, v := range labels {
			if validPhase(v) {
				o.labels[v] = true
			}
		}
	}
}

type ops struct {
	reader    OpsReader
	control   *Loom
	health    func() HealthSnapshot
	authorize func(*http.Request, Permission) error
	writes    bool
	labels    map[string]bool
}

// HTTPHandler returns a net/http handler with read-only access by default.
// Mount with http.StripPrefix("/_jobloom", loom.HTTPHandler(...)).
func (l *Loom) HTTPHandler(options ...HTTPOption) http.Handler {
	return (&ops{reader: l.backend, control: l, health: l.Health}).routes(options)
}

// ReadOnlyHTTPHandler mounts an OpsReader without a worker, registry or
// mutation capability. Even WithOpsWrites cannot enable control routes.
func ReadOnlyHTTPHandler(reader OpsReader, health func() HealthSnapshot, options ...HTTPOption) http.Handler {
	return (&ops{reader: reader, health: health}).routes(options)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

// Only public literal messages may cross the HTTP boundary. In particular,
// never forward arbitrary text from a wrapped CodedError or backend driver.
type problem struct {
	status int
	body   CodedError
}

var problems = map[string]problem{
	ErrNotFound.Code:               {404, *ErrNotFound},
	ErrAlreadyExists.Code:          {409, *ErrAlreadyExists},
	ErrFencingMismatch.Code:        {409, *ErrFencingMismatch},
	ErrScheduleAlreadyRunning.Code: {409, *ErrScheduleAlreadyRunning},
	ErrInvalidTransition.Code:      {409, *ErrInvalidTransition},
	ErrRateLimited.Code:            {429, *ErrRateLimited},
	ErrBackendUnavailable.Code:     {503, *ErrBackendUnavailable},
	ErrRegistryNotConfigured.Code:  {503, *ErrRegistryNotConfigured},
	ErrOutcomeUnknown.Code:         {503, *ErrOutcomeUnknown},
	ErrInternal.Code:               {500, *ErrInternal},
	ErrInvalidArgument.Code:        {400, *ErrInvalidArgument},
	ErrUnauthorized.Code:           {401, *ErrUnauthorized},
	ErrForbidden.Code:              {403, *ErrForbidden},
}

func publicProblem(err error) problem {
	var ce *CodedError
	if errors.As(err, &ce) && ce != nil {
		if p, ok := problems[ce.Code]; ok {
			return p
		}
	}
	return problems["internal_error"]
}

func writeErr(w http.ResponseWriter, err error) {
	p := publicProblem(err)
	if p.status == 401 {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	writeJSON(w, p.status, p.body)
}

func (o *ops) allowed(r *http.Request, p Permission) error {
	if p != OpsRead && (!o.writes || o.control == nil || o.authorize == nil) {
		return ErrForbidden
	}
	if p == OpsDispatch {
		if backend, ok := o.reader.(interface{ ReadOnly() bool }); ok && backend.ReadOnly() {
			return ErrForbidden
		}
	}
	if o.authorize != nil {
		if err := o.authorize(r, p); err != nil {
			if IsCode(err, ErrUnauthorized.Code) {
				return ErrUnauthorized
			}
			return ErrForbidden
		}
	}
	return nil
}

type action func(*http.Request) (any, error)

func allowsJSON(pattern string) bool {
	switch pattern {
	case "POST /api/v1/schedules/declare", "POST /api/v1/schedules/set-paused", "POST /api/v1/schedules/unregister", "POST /api/v1/schedules/dispatch",
		"POST /api/v1/jobs/retry-batch", "POST /api/v1/configs", "POST /api/v1/configs/delete",
		"POST /api/v1/queues/pause", "POST /api/v1/queues/resume", "POST /api/v1/jobs/replay", "POST /api/v1/maintenance/expire":
		return true
	}
	return false
}

func (o *ops) routes(options []HTTPOption) http.Handler {
	o.labels = make(map[string]bool)
	for _, opt := range options {
		opt(o)
	}
	mux := http.NewServeMux()
	mount := func(pattern string, p Permission, status int, fn action) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			if err := o.allowed(r, p); err != nil {
				writeErr(w, err)
				return
			}
			if strings.Contains(pattern, "{id}") && !validID(r.PathValue("id")) {
				writeErr(w, ErrInvalidArgument)
				return
			}
			if r.Method == http.MethodPost && !allowsJSON(pattern) && r.ContentLength != 0 {
				writeErr(w, ErrInvalidArgument)
				return
			}
			v, err := fn(r)
			if err != nil {
				writeErr(w, err)
				return
			}
			writeJSON(w, status, v)
		})
	}
	// Check the raw query after authorization: parsing can discard empty
	// segments, and these snapshots never accept even a pagination hint.
	snapshot := func(pattern string, read action) {
		mount(pattern, OpsRead, http.StatusOK, func(r *http.Request) (any, error) {
			if r.URL.RawQuery != "" {
				return nil, ErrInvalidArgument
			}
			return read(r)
		})
	}
	snapshot("GET /api/v1/health", func(*http.Request) (any, error) {
		s := o.health()
		// Even a directly provided snapshot may include a private reason.
		if s.BackendMode == BackendModeRedisMemoryFallback {
			s.Degraded, s.DegradedReason = true, "local memory fallback"
		} else if s.Degraded {
			s.DegradedReason = "backend degraded"
		} else {
			s.DegradedReason = ""
		}
		s.Timestamp = instant(s.Timestamp)
		return s, nil
	})
	snapshot("GET /api/v1/queues/stats", func(r *http.Request) (any, error) {
		stats, err := o.reader.QueueStats(r.Context())
		if stats == nil {
			stats = []QueueStats{}
		}
		return map[string]any{"queues": stats}, err
	})
	snapshot("GET /api/v1/schedules", func(r *http.Request) (any, error) {
		items, err := o.reader.ListSchedules(r.Context())
		return map[string]any{"schedules": project(items, scheduleDTO)}, err
	})
	mount("GET /api/v1/schedules/{id}/runs", OpsRead, 200, o.listExecutions)
	mount("GET /api/v1/schedules/definitions", OpsRead, 200, o.listDefinitions)
	mount("GET /api/v1/schedules/{id}/deliveries", OpsRead, 200, o.listDeliveries)
	snapshot("GET /api/v1/runs/{id}/finishes", o.listFinishes)
	for _, op := range []string{"declare", "set-paused", "unregister", "dispatch"} {
		mount("POST /api/v1/schedules/"+op, OpsDispatch, 200, o.dispatchAction(op))
	}
	mount("GET /api/v1/queues/pauses", OpsRead, 200, o.listQueuePauses)
	mount("GET /api/v1/jobs/dead", OpsRead, 200, o.previewDeadJobs)
	mount("GET /api/v1/jobs", OpsRead, 200, o.listJobs)
	snapshot("GET /api/v1/jobs/{id}/steps", o.listJobSteps)
	mount("GET /api/v1/jobs/{id}/attempts", OpsRead, 200, o.listAttempts)
	mount("GET /api/v1/runs", OpsRead, 200, o.listRuns)
	mount("GET /api/v1/workers", OpsRead, 200, o.listWorkers)
	mount("GET /api/v1/configs", OpsRead, 200, o.listConfigs)
	snapshot("GET /api/v1/config-schemas", o.listConfigSchemas)

	// Handlers stay registered even on a read-only mount so a forbidden
	// operation returns the same JSON response regardless of resource ID.
	mount("POST /api/v1/queues/pause", OpsControl, 200, o.setPause(true))
	mount("POST /api/v1/queues/resume", OpsControl, 200, o.setPause(false))
	mount("POST /api/v1/jobs/replay", OpsReplay, 200, o.replayDeadJobs)
	mount("POST /api/v1/maintenance/expire", OpsMaintenance, 200, o.expireJobs)
	mount("POST /api/v1/configs", OpsControl, 200, o.upsertConfig)
	mount("POST /api/v1/configs/delete", OpsControl, 200, o.deleteConfig)
	mount("POST /api/v1/schedules/{id}/run", OpsControl, 202, o.runNow)
	mount("POST /api/v1/schedules/{id}/pause", OpsControl, 200, func(r *http.Request) (any, error) {
		s, err := o.control.backend.PauseSchedule(r.Context(), r.PathValue("id"))
		return scheduleDTO(s), err
	})
	mount("POST /api/v1/schedules/{id}/resume", OpsControl, 200, func(r *http.Request) (any, error) {
		s, err := o.control.backend.ResumeSchedule(r.Context(), r.PathValue("id"))
		return scheduleDTO(s), err
	})
	mount("POST /api/v1/runs/{id}/pause", OpsControl, 200, func(r *http.Request) (any, error) {
		v, err := o.control.backend.PauseRun(r.Context(), r.PathValue("id"))
		return runDTO(v), err
	})
	mount("POST /api/v1/runs/{id}/resume", OpsControl, 200, func(r *http.Request) (any, error) {
		v, err := o.control.backend.ResumeRun(r.Context(), r.PathValue("id"))
		return runDTO(v), err
	})
	mount("POST /api/v1/runs/{id}/cancel", OpsControl, 200, func(r *http.Request) (any, error) {
		v, err := o.control.backend.CancelRun(r.Context(), r.PathValue("id"))
		return runDTO(v), err
	})
	mount("POST /api/v1/runs/{id}/rerun-failed", OpsReplay, 201, func(r *http.Request) (any, error) {
		v, err := o.control.RerunFailed(r.Context(), r.PathValue("id"), "api rerun-failed")
		return runDTO(v), err
	})
	mount("POST /api/v1/runs/{id}/clone", OpsReplay, 201, func(r *http.Request) (any, error) {
		v, err := o.control.backend.CloneRun(r.Context(), r.PathValue("id"), "api clone")
		return runDTO(v), err
	})
	mount("POST /api/v1/jobs/{id}/retry", OpsReplay, 200, func(r *http.Request) (any, error) {
		j, err := o.control.backend.RetryDeadJob(r.Context(), r.PathValue("id"))
		return o.job(j), err
	})
	mount("POST /api/v1/jobs/{id}/cancel", OpsControl, 200, func(r *http.Request) (any, error) {
		j, err := o.control.backend.CancelJob(r.Context(), r.PathValue("id"))
		return o.job(j), err
	})
	mount("POST /api/v1/jobs/retry-batch", OpsReplay, 200, o.retryBatch)
	return mux
}

func (o *ops) runNow(r *http.Request) (any, error) {
	run, err := o.control.AcceptScheduleNow(r.Context(), r.PathValue("id"))
	return executionDTO(run), err
}

func queryPage(r *http.Request, filters ...string) (Page, url.Values, error) {
	if r.URL.RawQuery != "" && slices.Contains(strings.Split(r.URL.RawQuery, "&"), "") {
		return Page{}, nil, ErrInvalidArgument
	}
	v, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return Page{}, nil, ErrInvalidArgument
	}
	allowed := map[string]bool{"limit": true, "cursor": true}
	for _, k := range filters {
		allowed[k] = true
	}
	for k, values := range v {
		if !allowed[k] || len(values) != 1 || !validName(values[0]) {
			return Page{}, nil, ErrInvalidArgument
		}
	}
	limit := opswire.DefaultLimit
	if s := v.Get("limit"); s != "" {
		var ok bool
		limit, ok = opswire.ParseLimit(s)
		if !ok {
			return Page{}, nil, ErrInvalidArgument
		}
	}
	p := Page{Limit: limit + 1}
	if cursor := v.Get("cursor"); cursor != "" {
		t, id, ok := opswire.DecodeCursor(cursor)
		if !ok {
			return Page{}, nil, ErrInvalidArgument
		}
		p.Before = &PageCursor{Time: t, ID: id}
	}
	return p, v, nil
}

func (o *ops) listJobs(r *http.Request) (any, error) {
	p, q, err := queryPage(r, "queue", "status", "job_type", "run_id")
	status := JobStatus(q.Get("status"))
	if err != nil || status != "" && !status.Valid() {
		return nil, ErrInvalidArgument
	}
	rows, err := o.reader.ListJobs(r.Context(), JobFilter{Page: p, Status: status, Queue: q.Get("queue"), JobType: q.Get("job_type"), RunID: q.Get("run_id")})
	return pageDTO("jobs", p, rows, o.job, func(j Job) (time.Time, string) { return j.CreatedAt, j.ID }), err
}

func (o *ops) listAttempts(r *http.Request) (any, error) {
	p, _, err := queryPage(r)
	if err != nil {
		return nil, err
	}
	rows, err := o.reader.ListAttempts(r.Context(), r.PathValue("id"), p)
	return pageDTO("attempts", p, rows, o.attempt, func(a Attempt) (time.Time, string) { return a.StartedAt, a.ID }), err
}

func (o *ops) listRuns(r *http.Request) (any, error) {
	p, q, err := queryPage(r, "status")
	status := RunStatus(q.Get("status"))
	if err != nil || status != "" && !status.Valid() {
		return nil, ErrInvalidArgument
	}
	rows, err := o.reader.ListRuns(r.Context(), RunFilter{Page: p, Status: status})
	return pageDTO("runs", p, rows, runDTO, func(v Run) (time.Time, string) { return v.CreatedAt, v.ID }), err
}

func (o *ops) listExecutions(r *http.Request) (any, error) {
	p, _, err := queryPage(r)
	if err != nil {
		return nil, err
	}
	rows, err := o.reader.ListScheduleRuns(r.Context(), r.PathValue("id"), p)
	return pageDTO("runs", p, rows, executionDTO, func(s ScheduleRun) (time.Time, string) { return s.StartedAt, s.ID }), err
}

func inventoryQuery(raw string, allowed ...string) (url.Values, error) {
	if raw != "" && slices.Contains(strings.Split(raw, "&"), "") {
		return nil, ErrInvalidArgument
	}
	values, err := url.ParseQuery(raw)
	if err != nil {
		return nil, ErrInvalidArgument
	}
	for key, items := range values {
		if !slices.Contains(allowed, key) || len(items) != 1 || !validName(items[0]) {
			return nil, ErrInvalidArgument
		}
	}
	return values, nil
}

func (o *ops) listWorkers(r *http.Request) (any, error) {
	v, err := inventoryQuery(r.URL.RawQuery, "status", "queue", "job_type")
	if err != nil {
		return nil, err
	}
	filter, err := (WorkerFilter{
		Status: WorkerStatus(v.Get("status")), Queue: v.Get("queue"), JobType: v.Get("job_type"),
	}).Normalize()
	if err != nil {
		return nil, err
	}
	reader, ok := o.reader.(WorkerReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	items, err := reader.ListWorkers(r.Context(), filter)
	return map[string]any{"workers": project(items, workerDTO)}, err
}

func (o *ops) listConfigs(r *http.Request) (any, error) {
	v, err := inventoryQuery(r.URL.RawQuery, "namespace", "scope_type", "scope_id")
	if err != nil {
		return nil, err
	}
	filter, err := (ConfigFilter{
		Namespace: v.Get("namespace"), ScopeType: ConfigScopeType(v.Get("scope_type")), ScopeID: v.Get("scope_id"),
	}).Normalize()
	if err != nil {
		return nil, err
	}
	reader, ok := o.reader.(ConfigReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	items, err := reader.ListConfigs(r.Context(), filter)
	return map[string]any{"configs": project(items, configDTO)}, err
}

func (o *ops) listConfigSchemas(r *http.Request) (any, error) {
	reader, ok := o.reader.(ConfigReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	out, err := listConfigSchemas(r.Context(), reader)
	if err != nil {
		return nil, err
	}
	return map[string]any{"schemas": project(out, configSchemaDTO)}, nil
}

func readJSONBody(r *http.Request) ([]byte, error) {
	const maxBytes = 64 << 10
	if r.Body == nil || r.ContentLength > maxBytes || r.Header.Get("Content-Encoding") != "" || len(r.Header.Values("Content-Type")) > 1 {
		return nil, ErrInvalidArgument
	}
	if content := r.Header.Get("Content-Type"); content != "" {
		if typ, _, err := mime.ParseMediaType(content); err != nil || typ != "application/json" {
			return nil, ErrInvalidArgument
		}
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil || len(raw) > maxBytes {
		return nil, ErrInvalidArgument
	}
	return raw, nil
}

func configAction(r *http.Request, deleting bool) (opswire.ConfigAction, error) {
	if r.URL.RawQuery != "" {
		return opswire.ConfigAction{}, ErrInvalidArgument
	}
	raw, err := readJSONBody(r)
	if err != nil {
		return opswire.ConfigAction{}, err
	}
	body, ok := opswire.DecodeConfigAction(raw, deleting)
	if !ok {
		return opswire.ConfigAction{}, ErrInvalidArgument
	}
	return body, nil
}

func (o *ops) upsertConfig(r *http.Request) (any, error) {
	body, err := configAction(r, false)
	if err != nil {
		return nil, err
	}
	entry, err := o.control.UpsertConfig(r.Context(), UpsertConfigRequest{
		ScopeType:        ConfigScopeType(body.ScopeType),
		ScopeID:          body.ScopeID,
		Namespace:        body.Namespace,
		Config:           body.Config,
		ExpectedRevision: body.ExpectedRevision,
		UpdatedBy:        body.UpdatedBy,
	})
	if err != nil {
		return nil, err
	}
	return configDTO(entry), nil
}

func (o *ops) deleteConfig(r *http.Request) (any, error) {
	body, err := configAction(r, true)
	if err != nil {
		return nil, err
	}
	deleted, err := o.control.DeleteConfig(r.Context(), ConfigScopeType(body.ScopeType), body.ScopeID, body.Namespace)
	if err != nil {
		return nil, err
	}
	return map[string]any{"deleted": deleted}, nil
}

type retryResult struct {
	ID    string      `json:"id"`
	OK    bool        `json:"ok"`
	Error *CodedError `json:"error,omitempty"`
}

// Decode exactly one job_ids key. Normal struct unmarshalling accepts
// duplicate or differently cased keys, which would obscure the selection.
func batchIDs(r *http.Request) ([]string, error) {
	raw, err := readJSONBody(r)
	if err != nil || !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, ErrInvalidArgument
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if tok, _ := d.Token(); tok != json.Delim('{') {
		return nil, ErrInvalidArgument
	}
	if tok, _ := d.Token(); tok != "job_ids" {
		return nil, ErrInvalidArgument
	}
	var ids []string
	if err := d.Decode(&ids); err != nil || d.More() || len(ids) < 1 || len(ids) > 100 {
		return nil, ErrInvalidArgument
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if !validID(id) || len(id) > 255 || seen[id] {
			return nil, ErrInvalidArgument
		}
		seen[id] = true
	}
	return ids, nil
}

func (o *ops) retryBatch(r *http.Request) (any, error) {
	ids, err := batchIDs(r)
	if err != nil {
		return nil, err
	}
	results := make([]retryResult, len(ids))
	for i, id := range ids {
		_, err := o.control.backend.RetryDeadJob(r.Context(), id)
		results[i] = retryResult{ID: id, OK: err == nil}
		if err != nil {
			p := publicProblem(err)
			results[i].Error = &p.body
		}
	}
	return map[string]any{"results": results}, nil
}
