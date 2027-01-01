package relay

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/opswire"
)

const (
	apiPrefix = "/api/v1/"
	maxBody   = 64 << 10
	maxURI    = 16 << 10
)

// Keep action, grant, success status and response projection together.
// An unknown SDK route never implicitly becomes a federated capability.
type route struct {
	permission jl.Permission
	status     int
	view       string
	list       string
	paged      bool
}

var routes = map[string]route{
	"GET schedules/definitions":     {jl.OpsRead, 200, "definition", "definitions", false},
	"GET schedules/{id}/deliveries": {jl.OpsRead, 200, "delivery", "deliveries", true},
	"GET runs/{id}/finishes":        {jl.OpsRead, 200, "finish", "finishes", false},
	"POST schedules/declare":        {jl.OpsDispatch, 200, "definition", "", false},
	"POST schedules/set-paused":     {jl.OpsDispatch, 200, "definition", "", false},
	"POST schedules/unregister":     {jl.OpsDispatch, 200, "definition", "", false},
	"POST schedules/dispatch":       {jl.OpsDispatch, 200, "delivery", "", false},
	"GET queues/pauses":             {jl.OpsRead, 200, "pause", "pauses", true},
	"POST queues/pause":             {jl.OpsControl, 200, "pauseState", "", false},
	"POST queues/resume":            {jl.OpsControl, 200, "pauseState", "", false},
	"GET jobs/dead":                 {jl.OpsRead, 200, "death", "jobs", true},
	"POST jobs/replay":              {jl.OpsReplay, 200, "batch", "", false},
	"POST maintenance/expire":       {jl.OpsMaintenance, 200, "expiry", "", false},
	"GET configs":                   {jl.OpsRead, 200, "config", "configs", false},
	"GET config-schemas":            {jl.OpsRead, 200, "configSchema", "schemas", false},
	"POST configs":                  {jl.OpsControl, 200, "config", "", false},
	"POST configs/delete":           {jl.OpsControl, 200, "configDelete", "", false},
	"GET health":                    {jl.OpsRead, 200, "health", "", false},
	"GET queues/stats":              {jl.OpsRead, 200, "queue", "queues", false},
	"GET schedules":                 {jl.OpsRead, 200, "schedule", "schedules", false},
	"GET workers":                   {jl.OpsRead, 200, "worker", "workers", false},
	"GET schedules/{id}/runs":       {jl.OpsRead, 200, "execution", "runs", true},
	"GET runs":                      {jl.OpsRead, 200, "run", "runs", true},
	"GET jobs":                      {jl.OpsRead, 200, "job", "jobs", true},
	"GET jobs/{id}/steps":           {jl.OpsRead, 200, "steps", "", false},
	"GET jobs/{id}/attempts":        {jl.OpsRead, 200, "attempt", "attempts", true},
	"POST schedules/{id}/run":       {jl.OpsControl, 202, "execution", "", false},
	"POST schedules/{id}/pause":     {jl.OpsControl, 200, "schedule", "", false},
	"POST schedules/{id}/resume":    {jl.OpsControl, 200, "schedule", "", false},
	"POST runs/{id}/pause":          {jl.OpsControl, 200, "run", "", false},
	"POST runs/{id}/resume":         {jl.OpsControl, 200, "run", "", false},
	"POST runs/{id}/cancel":         {jl.OpsControl, 200, "run", "", false},
	"POST runs/{id}/clone":          {jl.OpsReplay, 201, "run", "", false},
	"POST runs/{id}/rerun-failed":   {jl.OpsReplay, 201, "run", "", false},
	"POST jobs/{id}/retry":          {jl.OpsReplay, 200, "job", "", false},
	"POST jobs/{id}/cancel":         {jl.OpsControl, 200, "job", "", false},
	"POST jobs/retry-batch":         {jl.OpsReplay, 200, "batch", "", false},
}

type operation struct {
	route
	key, path, id string
	limit         int
	ids           []string
	config        *opswire.ConfigAction
	dispatch      *opswire.DispatchAction
	pause         *opswire.PauseTarget
	expiryLimit   int
	filters       url.Values
}

func validID(s string) bool {
	return opswire.ValidID(s)
}

// Match the escaped path, not URL.Path. Decode an identifier exactly once,
// reject separators and rebuild a single segment independently of the origin.
func lookup(method, path string) (operation, *jl.CodedError) {
	var op operation
	if len(path) > maxURI || !opswire.ValidText(path) || strings.ContainsAny(path, "?#\\") {
		return op, jl.ErrInvalidArgument
	}
	key, ok := strings.CutPrefix(path, apiPrefix)
	if !ok {
		return op, jl.ErrNotFound
	}
	parts := strings.Split(key, "/")
	if len(parts) == 3 {
		id, err := url.PathUnescape(parts[1])
		if err != nil || !validID(id) {
			return op, jl.ErrInvalidArgument
		}
		op.id = id
		key = parts[0] + "/{id}/" + parts[2]
		path = apiPrefix + parts[0] + "/" + url.PathEscape(id) + "/" + parts[2]
	}
	r, ok := routes[method+" "+key]
	if !ok || (method != http.MethodGet && method != http.MethodPost) {
		return op, jl.ErrNotFound
	}
	op.route, op.key, op.path = r, key, path
	return op, nil
}

func (op *operation) query(values url.Values) bool {
	op.limit = opswire.DefaultLimit
	if len(values) == 0 {
		return true
	}
	if !op.paged && op.list != "workers" && op.list != "configs" && op.list != "definitions" {
		return false
	}
	if op.view == "death" {
		if _, _, ok := opswire.DeadWindow(values); !ok {
			return false
		}
	}
	if op.list == "definitions" || op.list == "deliveries" || op.list == "configs" || op.view == "death" || op.view == "pause" {
		op.filters = values
	}
	for k, items := range values {
		if len(items) != 1 || !opswire.ValidText(items[0]) {
			return false
		}
		v := items[0]
		switch k {
		case "id":
			if op.list != "definitions" || !validID(v) {
				return false
			}
		case "namespace", "scope_type", "scope_id":
			if op.list != "configs" || k == "namespace" && !jl.ValidConfigNamespace(v) ||
				k == "scope_type" && !jl.ValidConfigScopeType(jl.ConfigScopeType(v)) {
				return false
			}
		case "cursor":
			if !op.paged {
				return false
			}
			if _, _, ok := opswire.DecodeCursor(v); !ok {
				return false
			}
		case "limit":
			if !op.paged {
				return false
			}
			n, ok := opswire.ParseLimit(v)
			if !ok {
				return false
			}
			if op.view == "death" && n > 100 {
				return false
			}
			op.limit = n
		case "status":
			if !(op.key == "jobs" && jl.JobStatus(v).Valid() ||
				op.key == "runs" && jl.RunStatus(v).Valid() ||
				op.key == "workers" && jl.WorkerStatus(v).Valid()) {
				return false
			}
		case "error_code", "finished_from", "finished_before":
			if op.view != "death" {
				return false
			}
		case "queue", "job_type":
			if op.key != "jobs" && op.key != "workers" && op.view != "death" && !(op.view == "pause" && k == "queue") {
				return false
			}
		case "run_id":
			if op.key != "jobs" || !validID(v) {
				return false
			}
		default:
			return false
		}
	}
	op.path += "?" + values.Encode()
	return len(op.path) <= maxURI
}

func (op operation) acceptsBody() bool {
	return op.permission == jl.OpsDispatch || op.view == "pauseState" || op.view == "expiry" || op.view == "batch" || op.permission == jl.OpsControl && (op.key == "configs" || op.key == "configs/delete")
}

// Rebuild a checked envelope; never forward an arbitrary browser body.
func (op *operation) body(raw []byte) ([]byte, bool) {
	if !op.acceptsBody() {
		return nil, len(raw) == 0
	}
	if len(raw) > maxBody {
		return nil, false
	}
	if op.permission == jl.OpsDispatch {
		action, ok := opswire.DecodeDispatchAction(strings.TrimPrefix(op.key, "schedules/"), raw, jl.RejectSensitiveConfig)
		if !ok {
			return nil, false
		}
		if op.key == "schedules/declare" {
			def, err := (jl.ScheduleDef{ID: action.ID, Name: action.Name, Timezone: action.Timezone, Mode: jl.ScheduleMode(action.Mode), CronExpr: action.Cron, IntervalSeconds: action.Interval}).Normalize()
			if err != nil {
				return nil, false
			}
			if action.Timezone != def.Timezone {
				action.Timezone = def.Timezone
				raw, ok = replaceZone(raw, action.Timezone)
				if !ok {
					return nil, false
				}
			}
		}
		op.dispatch = &action
		op.id = action.ID
		// The closed envelope has already been inspected, including duplicate
		// keys. Re-encoding it would silently change the authorized input.
		return raw, true
	}
	switch op.key {
	case "queues/pause", "queues/resume":
		action, ok := opswire.DecodePauseTarget(raw)
		if !ok {
			return nil, false
		}
		op.pause = &action
		return checkedBody(action)
	case "maintenance/expire":
		action, ok := opswire.DecodeExpire(raw)
		if !ok {
			return nil, false
		}
		op.expiryLimit = action.Limit
		if op.expiryLimit == 0 {
			op.expiryLimit = 16
		}
		return checkedBody(action)
	case "jobs/replay":
		action, ok := opswire.DecodeReplay(raw)
		if !ok {
			return nil, false
		}
		for _, target := range action.Targets {
			op.ids = append(op.ids, target.ID)
		}
		return checkedBody(action)
	}
	if op.view != "batch" {
		deleting := op.view == "configDelete"
		action, ok := opswire.DecodeConfigAction(raw, deleting)
		scope := jl.ConfigScopeType(action.ScopeType)
		if !ok || !jl.ValidConfigScopeType(scope) || action.Namespace != "" && !jl.ValidConfigNamespace(action.Namespace) {
			return nil, false
		}
		if action.Namespace == "" {
			action.Namespace = jl.ConfigNamespaceRuntime
		}
		if !deleting {
			request := jl.UpsertConfigRequest{
				ScopeType: scope, ScopeID: action.ScopeID, Namespace: action.Namespace,
				Config: action.Config, ExpectedRevision: action.ExpectedRevision, UpdatedBy: action.UpdatedBy,
			}
			normalized, err := request.Normalize()
			if err != nil {
				return nil, false
			}
			action.Config = normalized.Config
		}
		op.config = &action
		return checkedBody(action)
	}
	data, ok := parseObject(raw)
	items, array := data["job_ids"].([]any)
	if !ok || !array || len(data) != 1 || len(items) < 1 || len(items) > 100 {
		return nil, false
	}
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		id, ok := item.(string)
		if !ok || !validID(id) || len(id) > 255 || seen[id] {
			return nil, false
		}
		seen[id] = true
		op.ids = append(op.ids, id)
	}
	return checkedBody(map[string][]string{"job_ids": op.ids})
}

// Patch only the already-validated top-level timezone token. Marshaling an
// object, even with RawMessage values, could compact the authorized input.
func replaceZone(raw []byte, canonical string) ([]byte, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if _, err := dec.Token(); err != nil {
		return nil, false
	}
	for dec.More() {
		name, err := dec.Token()
		var value json.RawMessage
		if err != nil || dec.Decode(&value) != nil {
			return nil, false
		}
		if name == "timezone" {
			end := int(dec.InputOffset())
			encoded, _ := json.Marshal(canonical)
			body := append(bytes.Clone(raw[:end-len(value)]), encoded...)
			body = append(body, raw[end:]...)
			return body, len(body) <= maxBody
		}
	}
	return nil, false
}

func checkedBody(action any) ([]byte, bool) {
	body, err := json.Marshal(action)
	return body, err == nil && len(body) <= maxBody
}
