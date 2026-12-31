package relay

import (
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
	"health":                 {jl.OpsRead, 200, "health", "", false},
	"queues/stats":           {jl.OpsRead, 200, "queue", "queues", false},
	"schedules":              {jl.OpsRead, 200, "schedule", "schedules", false},
	"workers":                {jl.OpsRead, 200, "worker", "workers", false},
	"schedules/{id}/runs":    {jl.OpsRead, 200, "execution", "runs", true},
	"runs":                   {jl.OpsRead, 200, "run", "runs", true},
	"jobs":                   {jl.OpsRead, 200, "job", "jobs", true},
	"jobs/{id}/attempts":     {jl.OpsRead, 200, "attempt", "attempts", true},
	"schedules/{id}/run":     {jl.OpsControl, 202, "execution", "", false},
	"schedules/{id}/pause":   {jl.OpsControl, 200, "schedule", "", false},
	"schedules/{id}/resume":  {jl.OpsControl, 200, "schedule", "", false},
	"runs/{id}/pause":        {jl.OpsControl, 200, "run", "", false},
	"runs/{id}/resume":       {jl.OpsControl, 200, "run", "", false},
	"runs/{id}/cancel":       {jl.OpsControl, 200, "run", "", false},
	"runs/{id}/clone":        {jl.OpsReplay, 201, "run", "", false},
	"runs/{id}/rerun-failed": {jl.OpsReplay, 201, "run", "", false},
	"jobs/{id}/retry":        {jl.OpsReplay, 200, "job", "", false},
	"jobs/{id}/cancel":       {jl.OpsControl, 200, "job", "", false},
	"jobs/retry-batch":       {jl.OpsReplay, 200, "batch", "", false},
}

type operation struct {
	route
	key, path, id string
	limit         int
	ids           []string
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
	r, ok := routes[key]
	if !ok || (r.permission == jl.OpsRead && method != http.MethodGet) ||
		(r.permission != jl.OpsRead && method != http.MethodPost) {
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
	if !op.paged && op.key != "workers" {
		return false
	}
	for k, items := range values {
		if len(items) != 1 || !opswire.ValidText(items[0]) {
			return false
		}
		v := items[0]
		switch k {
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
			op.limit = n
		case "status":
			if !(op.key == "jobs" && jl.JobStatus(v).Valid() ||
				op.key == "runs" && jl.RunStatus(v).Valid() ||
				op.key == "workers" && jl.WorkerStatus(v).Valid()) {
				return false
			}
		case "queue", "job_type":
			if op.key != "jobs" && op.key != "workers" {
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

// Only retry-batch has a body. Decode the entire selection before sending
// anything, then build a fresh request instead of forwarding arbitrary JSON.
func (op *operation) body(raw []byte) ([]byte, bool) {
	if op.view != "batch" {
		return nil, len(raw) == 0
	}
	if len(raw) > maxBody {
		return nil, false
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
	body, err := json.Marshal(map[string][]string{"job_ids": op.ids})
	return body, err == nil && len(body) <= maxBody
}
