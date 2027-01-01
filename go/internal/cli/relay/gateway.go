package relay

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	jl "github.com/mudssky/jobloom/go"
)

var serviceID = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

type grants map[jl.Permission]bool

func permissions(raw string) (grants, bool) {
	if raw == "" {
		return grants{jl.OpsRead: true}, true
	}
	g := make(grants)
	for _, s := range strings.Split(raw, ",") {
		p := jl.Permission(strings.TrimSpace(s))
		if g[p] || p != jl.OpsRead && p != jl.OpsControl && p != jl.OpsReplay && p != jl.OpsMaintenance && p != jl.OpsDispatch {
			return nil, false
		}
		g[p] = true
	}
	return g, true
}

type service struct {
	ID       string `json:"id"`
	BasePath string `json:"base_path"`
}

type target struct {
	client *Client
	grants grants
}

type gateway struct {
	token    string
	caller   grants
	writes   bool
	services []service
	targets  map[string]target
	reader   http.Handler
}

func (gateway) String() string     { return "relay.gateway{redacted}" }
func (g gateway) GoString() string { return g.String() }

func newGateway(getenv func(string) string) (*gateway, error) {
	if getenv == nil {
		return nil, jl.ErrInvalidArgument
	}
	token := getenv("JOBLOOM_UI_TOKEN")
	scopes, ok := permissions(getenv("JOBLOOM_UI_SCOPES"))
	if !ok || !validToken(token) {
		return nil, jl.ErrInvalidArgument
	}
	return &gateway{token: token, caller: scopes}, nil
}

// NewDirect mounts one local, read-only viewer. The supplied reader should
// itself use a read-only connection; a POST never reaches it.
func NewDirect(reader http.Handler, getenv func(string) string) (http.Handler, error) {
	g, err := newGateway(getenv)
	if err != nil || reader == nil {
		return nil, jl.ErrInvalidArgument
	}
	g.services = []service{{ID: "local"}}
	g.reader = reader
	return g, nil
}

// NewFederation resolves the fixed service list, credentials and grants once
// at startup. Only an ID and a known operation are selected by the request.
func NewFederation(endpoints string, allowWrites bool, getenv func(string) string) (http.Handler, error) {
	g, err := newGateway(getenv)
	if err != nil {
		return nil, err
	}
	g.writes = allowWrites
	g.targets = make(map[string]target)
	for i, item := range strings.Split(endpoints, ",") {
		item = strings.TrimSpace(item)
		id, base := "service"+strconv.Itoa(i+1), item
		if key, value, ok := strings.Cut(item, "="); ok && !strings.Contains(key, "://") {
			id, base = strings.TrimSpace(key), strings.TrimSpace(value)
		}
		if !serviceID.MatchString(id) || g.targets[id].client != nil {
			return nil, jl.ErrInvalidArgument
		}
		prefix := "JOBLOOM_UPSTREAM_" + strings.ToUpper(id) + "_"
		scope, ok := permissions(getenv(prefix + "SCOPES"))
		c, err := NewClient(base, getenv(prefix+"TOKEN"))
		if !ok || err != nil {
			return nil, jl.ErrInvalidArgument
		}
		g.services = append(g.services, service{ID: id, BasePath: "/services/" + id})
		g.targets[id] = target{client: c, grants: scope}
	}
	return g, nil
}

func (g *gateway) authenticated(h http.Header) bool {
	if g.token == "" {
		return true
	}
	scheme, token, ok := strings.Cut(h.Get("Authorization"), " ")
	return len(h.Values("Authorization")) == 1 && ok && strings.EqualFold(scheme, "Bearer") &&
		subtle.ConstantTimeCompare([]byte(token), []byte(g.token)) == 1
}

// Use the same checks for inventory hints and actual forwarding. Reading the
// inventory doesn't exercise an upstream credential or grant any extra access.
func (g *gateway) allowsCaller(permission jl.Permission) bool {
	return g.caller[permission] && (permission == jl.OpsRead || g.writes && g.token != "")
}

func (t target) allows(permission jl.Permission) bool {
	return t.client != nil && t.grants[permission] && (permission == jl.OpsRead || t.client.token != "")
}

func (g *gateway) inventory() []byte {
	type entry struct {
		service
		Permissions []jl.Permission `json:"permissions"`
	}
	rows := make([]entry, 0, len(g.services))
	for _, s := range g.services {
		hints := []jl.Permission{}
		for _, p := range []jl.Permission{jl.OpsRead, jl.OpsControl, jl.OpsReplay, jl.OpsMaintenance, jl.OpsDispatch} {
			if g.allowsCaller(p) && (g.reader != nil && p == jl.OpsRead || g.targets[s.ID].allows(p)) {
				hints = append(hints, p)
			}
		}
		rows = append(rows, entry{s, hints})
	}
	payload, _ := json.Marshal(map[string][]entry{"services": rows})
	return payload
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	status, payload, err := g.handle(r)
	if err != nil {
		p, ok := err.(*jl.CodedError)
		if !ok {
			p = jl.ErrInternal
		}
		status = problems[p.Code].status
		payload, _ = json.Marshal(p)
	}
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}

func (g *gateway) handle(r *http.Request) (int, []byte, error) {
	if !g.authenticated(r.Header) {
		return failure(jl.ErrUnauthorized)
	}
	path := r.URL.EscapedPath()
	if r.URL.IsAbs() || r.URL.Host != "" || len(path)+len(r.URL.RawQuery) > maxURI {
		return failure(jl.ErrInvalidArgument)
	}
	if path == "/services" && r.Method == http.MethodGet {
		if !g.caller[jl.OpsRead] {
			return failure(jl.ErrForbidden)
		}
		if r.Header.Get("Content-Encoding") != "" || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
			return failure(jl.ErrInvalidArgument)
		}
		if r.URL.RawQuery == "permissions=1" {
			return http.StatusOK, g.inventory(), nil
		}
		if r.URL.RawQuery != "" {
			return failure(jl.ErrInvalidArgument)
		}
		payload, _ := json.Marshal(map[string][]service{"services": g.services})
		return http.StatusOK, payload, nil
	}
	var id string
	if g.reader == nil {
		tail, ok := strings.CutPrefix(path, "/services/")
		if !ok {
			return failure(jl.ErrNotFound)
		}
		var rest string
		id, rest, ok = strings.Cut(tail, "/")
		if !ok {
			return failure(jl.ErrNotFound)
		}
		path = "/" + rest
	}
	// Every GET is a read. Check both grants before lookup decodes a
	// resource ID, so a rejected reader cannot use validation as an oracle.
	dst := g.targets[id]
	if r.Method == http.MethodGet && (!g.allowsCaller(jl.OpsRead) || dst.client != nil && !dst.allows(jl.OpsRead)) {
		return failure(jl.ErrForbidden)
	}
	op, err := lookup(r.Method, path)
	if err != nil {
		return failure(err)
	}
	if !g.allowsCaller(op.permission) {
		return failure(jl.ErrForbidden)
	}
	if g.reader == nil {
		if dst.client == nil {
			return failure(jl.ErrNotFound)
		}
		if !dst.allows(op.permission) {
			return failure(jl.ErrForbidden)
		}
	}
	if r.Header.Get("Content-Encoding") != "" || r.ContentLength > maxBody {
		return failure(jl.ErrInvalidArgument)
	}
	// Reject raw separators before ParseQuery drops them. Config writes
	// never take a target or a revision from the query string.
	if r.URL.RawQuery != "" {
		if !op.paged && op.list != "workers" && op.list != "configs" && op.list != "definitions" {
			return failure(jl.ErrInvalidArgument)
		}
		for _, seg := range strings.Split(r.URL.RawQuery, "&") {
			if seg == "" {
				return failure(jl.ErrInvalidArgument)
			}
		}
	}
	query, parseErr := url.ParseQuery(r.URL.RawQuery)
	if parseErr != nil {
		return failure(jl.ErrInvalidArgument)
	}
	var body []byte
	if op.acceptsBody() {
		if !jsonContent(r.Header) || r.Body == nil {
			return failure(jl.ErrInvalidArgument)
		}
		var readErr error
		body, readErr = io.ReadAll(io.LimitReader(r.Body, maxBody+1))
		if readErr != nil || len(body) > maxBody {
			return failure(jl.ErrInvalidArgument)
		}
	} else if r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		return failure(jl.ErrInvalidArgument)
	}
	if g.reader != nil {
		return g.local(r.Context(), op, query)
	}
	return dst.client.send(r.Context(), op, query, body)
}

// Do not pass browser credentials, cookies, request headers or a writer to
// the local handler. Project its output through the same bounded v1 views.
func (g *gateway) local(ctx context.Context, op operation, query url.Values) (int, []byte, error) {
	if !op.query(query) {
		return failure(jl.ErrInvalidArgument)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, op.path, nil)
	if err != nil {
		return failure(jl.ErrInvalidArgument)
	}
	dst := capture{header: make(http.Header)}
	g.reader.ServeHTTP(&dst, req)
	if dst.overflow || !jsonContent(dst.header) {
		return op.unconfirmed()
	}
	return op.reply(dst.status, dst.data.Bytes(), "")
}

type capture struct {
	header   http.Header
	status   int
	overflow bool
	data     bytes.Buffer
}

func (c *capture) Header() http.Header { return c.header }
func (c *capture) WriteHeader(status int) {
	if c.status == 0 {
		c.status = status
	}
}
func (c *capture) Write(p []byte) (int, error) {
	c.WriteHeader(http.StatusOK)
	if c.overflow || len(p) > maxReply-c.data.Len() {
		c.overflow = true
		return 0, io.ErrShortWrite
	}
	return c.data.Write(p)
}
