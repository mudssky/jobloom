package relay

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	jl "github.com/mudssky/jobloom/go"
)

type env map[string]string

func (e env) get(k string) string { return e[k] }

func request(t *testing.T, h http.Handler, method, path, token, body string, want int) string {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Cookie", "private=PRIVATE")
	r.Header.Set("Origin", "https://example.org")
	r.Header.Set("Idempotency-Key", "PRIVATE")
	r.Header.Set("X-Private", "PRIVATE")
	r.Header.Set("X-Forwarded-Host", "PRIVATE")
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != want || !json.Valid(w.Body.Bytes()) || !jsonContent(w.Header()) {
		t.Fatalf("unexpected reply %s %s: got %d, want %d", method, path, w.Code, want)
	}
	if w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("X-Content-Type-Options") != "nosniff" ||
		w.Header().Get("Set-Cookie") != "" || w.Header().Get("Location") != "" || w.Header().Get("X-Private") != "" {
		t.Fatal("unsafe response headers")
	}
	if want == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatal("missing Bearer challenge")
	}
	data := w.Body.String()
	if strings.Contains(data, "PRIVATE") || strings.Contains(data, "://") {
		t.Fatal("unsafe response data")
	}
	return data
}

func TestUnpagedQueriesNeverReachReaders(t *testing.T) {
	var calls atomic.Int32
	reader := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) })
	upstream := httptest.NewServer(reader)
	defer upstream.Close()
	config := env{"JOBLOOM_UI_TOKEN": "PRIVATE_UI"}
	local, err := NewDirect(reader, config.get)
	must(t, err)
	remote, err := NewFederation("alpha="+upstream.URL, false, config.get)
	must(t, err)
	for prefix, handler := range map[string]http.Handler{"": local, "/services/alpha": remote} {
		for _, route := range []string{"health", "queues/stats", "schedules", "workers"} {
			path := prefix + "/api/v1/" + route + "?"
			request(t, handler, "GET", path+"limit=5", "", "", 401)
			for _, query := range []string{"limit=5", "limit=", "cursor=x", "limit=1&limit=2", "other=PRIVATE", "&"} {
				body := request(t, handler, "GET", path+query, "PRIVATE_UI", "", 400)
				if !strings.Contains(body, `"code":"invalid_argument"`) {
					t.Fatal("wrong query rejection")
				}
			}
		}
	}
	if calls.Load() != 0 {
		t.Fatal("forwarded an invalid inventory query")
	}
}

func TestFederationIsolation(t *testing.T) {
	var calls atomic.Int32
	up := func(label, token string) string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.Header.Get("Authorization") != "Bearer "+token || len(r.Header.Values("Authorization")) != 1 {
				t.Error("wrong upstream credential")
			}
			for _, k := range []string{"Cookie", "Origin", "Idempotency-Key", "X-Private", "X-Forwarded-Host", "Referer"} {
				if r.Header.Get(k) != "" {
					t.Error("browser headers reached upstream")
				}
			}
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("Set-Cookie", "private=PRIVATE")
			w.Header().Set("Location", "https://example.org")
			w.Header().Set("X-Private", "PRIVATE")
			switch r.URL.EscapedPath() {
			case "/nested/ops/api/v1/jobs":
				if r.URL.Query().Get("queue") != "foo & bar" {
					t.Error("query not forwarded as a single value")
				}
				fmt.Fprintf(w, `{"jobs":[%s],"source":"PRIVATE"}`, jobJSON(label, "pending"))
			case "/nested/ops/api/v1/jobs/shared/cancel":
				_, _ = io.WriteString(w, jobJSON("shared", "cancelled"))
			case "/nested/ops/api/v1/jobs/shared/retry":
				_, _ = io.WriteString(w, jobJSON("shared", "pending"))
			case "/nested/ops/api/v1/jobs/retry-batch":
				raw, _ := io.ReadAll(r.Body)
				if !jsonContent(r.Header) || string(raw) != `{"job_ids":["shared","missing"]}` {
					t.Error("upstream did not receive a canonical selection")
				}
				_, _ = io.WriteString(w, `{"results":[{"id":"shared","ok":true},{"id":"missing","ok":false,"error":{"code":"not_found","message":"PRIVATE"}}]}`)
			default:
				t.Error("mount or resource escaped routing boundary")
				w.WriteHeader(404)
			}
		}))
		t.Cleanup(server.Close)
		return server.URL + "/nested/ops/"
	}
	list := "alpha=" + up("a", "PRIVATE_A") + "," + up("b", "PRIVATE_B")
	config := env{"JOBLOOM_UI_TOKEN": "PRIVATE_UI", "JOBLOOM_UI_SCOPES": "ops:read,ops:replay,ops:control",
		"JOBLOOM_UPSTREAM_ALPHA_TOKEN": "PRIVATE_A", "JOBLOOM_UPSTREAM_ALPHA_SCOPES": "ops:read,ops:control",
		"JOBLOOM_UPSTREAM_SERVICE2_TOKEN": "PRIVATE_B", "JOBLOOM_UPSTREAM_SERVICE2_SCOPES": "ops:read,ops:replay"}
	h, err := NewFederation(list, true, config.get)
	must(t, err)
	clear(config) // startup configuration cannot be swapped by a request
	call := func(method, path, body string, want int) string {
		t.Helper()
		return request(t, h, method, path, "PRIVATE_UI", body, want)
	}
	request(t, h, "GET", "/services", "", "", 401)
	request(t, h, "GET", "/services", "PRIVATE_A", "", 401)
	request(t, h, "GET", "/services?permissions=1", "PRIVATE_A", "", 401)
	request(t, h, "GET", "/services/alpha/api/v1/jobs", "wrong", "", 401)
	if got := call("GET", "/services", "", 200); got != `{"services":[{"id":"alpha","base_path":"/services/alpha"},{"id":"service2","base_path":"/services/service2"}]}` {
		t.Fatal("inventory revealed an endpoint or lost configured order")
	}
	if got := call("GET", "/services?permissions=1", "", 200); got != `{"services":[{"id":"alpha","base_path":"/services/alpha","permissions":["ops:read","ops:control"]},{"id":"service2","base_path":"/services/service2","permissions":["ops:read","ops:replay"]}]}` {
		t.Fatal("unexpected scope disclosure or grants")
	}
	for _, q := range []string{"permissions=1&permissions=1", "permissions=0", "url=x", "permissions=1&extra=y"} {
		call("GET", "/services?"+q, "", 400)
	}
	a, b := "/services/alpha/api/v1/jobs", "/services/service2/api/v1/jobs"
	for path, label := range map[string]string{a: "a", b: "b"} {
		got := call("GET", path+"?queue=foo+%26+bar", "", 200)
		if !strings.Contains(got, `"id":"`+label+`"`) {
			t.Fatal("service identity crossed")
		}
	}
	call("POST", a+"/shared/cancel", "", 200)
	call("POST", b+"/shared/retry", "", 200)
	got := call("POST", b+"/retry-batch", `{ "job_ids" : ["shared", "missing"] }`, 200)
	if !strings.Contains(got, jl.ErrNotFound.Message) {
		t.Fatal("nested error was not reconstructed")
	}
	call("POST", a+"/shared/retry", "", 403)
	call("POST", b+"/shared/cancel", "", 403)
	call("GET", "/services/missing/api/v1/jobs", "", 404)
	call("GET", "/api/v1/jobs", "", 404)
	call("GET", "/services/alpha%2Fapi/v1/jobs", "", 404)
	call("GET", a+"?url=https://example.org", "", 400)
	call("GET", a+"?queue=a&queue=b", "", 400)
	call("GET", a+"?queue=bad%zz", "", 400)
	call("POST", a+"/%2f/cancel", "", 400)
	call("POST", a+"/%2E./cancel", "", 400)
	call("POST", a+"/shared/cancel", "{}", 400)
	call("POST", b+"/retry-batch", strings.Repeat(" ", maxBody)+"{}", 400)
	call("POST", b+"/retry-batch", `{"job_ids":["a","a"]}`, 400)
	call("PUT", a+"/shared/cancel", "", 404)
	call("GET", "https://example.org"+a, "", 400)
	if calls.Load() != 5 {
		t.Fatalf("expected exactly five authorized requests; got %d", calls.Load())
	}
}

func TestWriteRequiresEveryGrant(t *testing.T) {
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer up.Close()
	base := env{"JOBLOOM_UI_TOKEN": "PRIVATE_UI", "JOBLOOM_UI_SCOPES": "ops:control",
		"JOBLOOM_UPSTREAM_A_TOKEN": "PRIVATE_A", "JOBLOOM_UPSTREAM_A_SCOPES": "ops:control"}
	for _, tc := range []struct {
		key, value string
		allow      bool
	}{
		{"", "", false}, {"JOBLOOM_UI_TOKEN", "", true}, {"JOBLOOM_UPSTREAM_A_TOKEN", "", true},
		{"JOBLOOM_UI_SCOPES", "", true}, {"JOBLOOM_UPSTREAM_A_SCOPES", "", true},
		{"JOBLOOM_UI_SCOPES", "ops:replay", true}, {"JOBLOOM_UPSTREAM_A_SCOPES", "ops:replay", true},
	} {
		e := maps.Clone(base)
		e[tc.key] = tc.value
		h, err := NewFederation("a="+up.URL, tc.allow, e.get)
		must(t, err)
		request(t, h, "POST", "/services/a/api/v1/jobs/j/cancel", e["JOBLOOM_UI_TOKEN"], "", 403)
	}
	h, err := NewFederation("a="+up.URL, true, base.get)
	must(t, err)
	request(t, h, "GET", "/services", "PRIVATE_UI", "", 403)
	request(t, h, "GET", "/services/a/api/v1/jobs", "PRIVATE_UI", "", 403)
	r := httptest.NewRequest("POST", "/services/a/api/v1/jobs/j/cancel", nil)
	r.Header["Authorization"] = []string{"Bearer PRIVATE_UI", "Bearer another"}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 401 || calls.Load() != 0 {
		t.Fatal("missing or ambiguous authorization reached service")
	}
}

func TestDirectReader(t *testing.T) {
	var calls int
	local := jl.New().HTTPHandler()
	h, err := NewDirect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || len(r.Header) != 0 {
			t.Fatal("viewer passed browser state to local reader")
		}
		local.ServeHTTP(w, r)
	}), env{"JOBLOOM_UI_TOKEN": "PRIVATE_UI", "JOBLOOM_UI_SCOPES": "ops:read,ops:control,ops:replay"}.get)
	must(t, err)
	request(t, h, "GET", "/services", "", "", 401)
	got := request(t, h, "GET", "/services", "PRIVATE_UI", "", 200)
	if got != `{"services":[{"id":"local","base_path":""}]}` {
		t.Fatal("unexpected direct inventory")
	}
	if request(t, h, "GET", "/services?permissions=1", "PRIVATE_UI", "", 200) != `{"services":[{"id":"local","base_path":"","permissions":["ops:read"]}]}` {
		t.Fatal("direct access must never advertise a mutation")
	}
	request(t, h, "GET", "/api/v1/health", "PRIVATE_UI", "", 200)
	request(t, h, "GET", "/api/v1/jobs?limit=1", "PRIVATE_UI", "", 200)
	request(t, h, "GET", "/api/v1/jobs?bad=value", "PRIVATE_UI", "", 400)
	request(t, h, "GET", "/services/local/api/v1/jobs", "PRIVATE_UI", "", 404)
	request(t, h, "POST", "/api/v1/jobs/j/retry", "PRIVATE_UI", "", 403)
	request(t, h, "POST", "/api/v1/schedules/s/run", "PRIVATE_UI", "", 403)
	if calls != 2 {
		t.Fatal("viewer forwarded unapproved operations")
	}
	h, err = NewDirect(local, env{}.get)
	must(t, err)
	request(t, h, "GET", "/services", "", "", 200)
	request(t, h, "GET", "/api/v1/jobs", "", "", 200)
	request(t, h, "POST", "/api/v1/jobs/j/cancel", "", "", 403)
}

func TestInventoryExcludesDisabledMutations(t *testing.T) {
	const all = "ops:read,ops:control,ops:replay"
	for _, tc := range []struct {
		caller, upstream, scopes string
		writes                   bool
	}{
		{"PRIVATE_UI", "PRIVATE_A", all, false},
		{"", "PRIVATE_A", all, true},
		{"PRIVATE_UI", "", all, true},
		{"PRIVATE_UI", "PRIVATE_A", "ops:read", true},
	} {
		cfg := env{"JOBLOOM_UI_TOKEN": tc.caller, "JOBLOOM_UI_SCOPES": tc.scopes,
			"JOBLOOM_UPSTREAM_A_TOKEN": tc.upstream, "JOBLOOM_UPSTREAM_A_SCOPES": all}
		g, err := NewFederation("a=https://example.org", tc.writes, cfg.get)
		must(t, err)
		if got := request(t, g, "GET", "/services?permissions=1", tc.caller, "", 200); got != `{"services":[{"id":"a","base_path":"/services/a","permissions":["ops:read"]}]}` {
			t.Fatal("inventory over-claimed permission")
		}
	}
}

func TestInvalidConfiguration(t *testing.T) {
	const base = "https://example.org"
	for _, raw := range []string{"", ",", base + ",", "x=" + base + ",x=" + base, base + ",service1=" + base,
		"Bad=" + base, "1bad=" + base, "bad-id=" + base, strings.Repeat("a", 33) + "=" + base, "x=" + base + "?access=PRIVATE"} {
		if _, err := NewFederation(raw, true, env{}.get); err != jl.ErrInvalidArgument {
			t.Fatal("unsafe service configuration accepted")
		}
	}
	for _, cfg := range []env{
		{"JOBLOOM_UI_SCOPES": "ops:admin"}, {"JOBLOOM_UI_SCOPES": "ops:read,ops:read"},
		{"JOBLOOM_UPSTREAM_A_SCOPES": "ops:read,"}, {"JOBLOOM_UI_TOKEN": "bad\nheader"},
		{"JOBLOOM_UPSTREAM_A_TOKEN": "bad token"},
	} {
		if _, err := NewFederation("a="+base, false, cfg.get); err != jl.ErrInvalidArgument {
			t.Fatal("unsafe permissions accepted")
		}
	}
	if _, err := NewDirect(nil, env{}.get); err != jl.ErrInvalidArgument {
		t.Fatal("missing reader accepted")
	}
}

func TestConfigGatewayUsesExistingGrantsAndCAS(t *testing.T) {
	app := jl.New()
	var calls atomic.Int32
	handler := app.HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(func(r *http.Request, p jl.Permission) error {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer upstream-test" || r.Header.Get("Cookie") != "" {
			return jl.ErrUnauthorized
		}
		return nil
	}))
	server := httptest.NewServer(handler)
	defer server.Close()
	config := env{
		"JOBLOOM_UI_TOKEN": "PRIVATE_UI", "JOBLOOM_UI_SCOPES": "ops:read,ops:control",
		"JOBLOOM_UPSTREAM_A_TOKEN": "upstream-test", "JOBLOOM_UPSTREAM_A_SCOPES": "ops:read,ops:control",
		"JOBLOOM_UPSTREAM_B_TOKEN": "upstream-test", "JOBLOOM_UPSTREAM_B_SCOPES": "ops:read",
	}
	gateway, err := NewFederation("a="+server.URL+",b="+server.URL, true, config.get)
	must(t, err)
	local, err := NewDirect(app.HTTPHandler(), config.get)
	must(t, err)
	const base = "/services/a/api/v1/configs"
	const target = `{"namespace":"app","scope_type":"queue","scope_id":"a & b"`
	const valid = target + `,"config":{"nested":{"a":1},"reset":null},"expected_revision":0}`
	request(t, gateway, "POST", "/services/b/api/v1/configs", "PRIVATE_UI", valid, 403)
	request(t, local, "POST", "/api/v1/configs", "PRIVATE_UI", valid, 403)
	request(t, gateway, "POST", base, "", valid, 401)
	for _, invalid := range []string{
		target + `,"config":{"items":[{"password":"bad"}]}}`,
		target + `,"config":{},"expected_revision":"1"}`,
		target + `,"config":{},"scope_id":"other"}`,
		target + `,"config":{},"updated_by":null}`,
		`{"scope_type":"global","config":{}}`,
	} {
		request(t, gateway, "POST", base, "PRIVATE_UI", invalid, 400)
	}
	request(t, gateway, "POST", base+"?&", "PRIVATE_UI", valid, 400)
	request(t, gateway, "GET", base+"?namespace=app&namespace=app", "PRIVATE_UI", "", 400)
	if calls.Load() != 0 {
		t.Fatal("invalid operation reached the upstream")
	}
	request(t, gateway, "POST", base, "PRIVATE_UI", valid, 200)
	request(t, gateway, "POST", base, "PRIVATE_UI", valid, 409)
	for prefix, h := range map[string]http.Handler{"": local, "/services/a": gateway} {
		got := request(t, h, "GET", prefix+"/api/v1/configs?scope_type=queue&scope_id=a+%26+b&namespace=app", "PRIVATE_UI", "", 200)
		if !strings.Contains(got, `"reset":null`) || !strings.Contains(got, `"revision":1`) {
			t.Fatal("lost patch values")
		}
		request(t, h, "GET", prefix+"/api/v1/config-schemas", "PRIVATE_UI", "", 200)
	}
	request(t, gateway, "POST", base+"/delete", "PRIVATE_UI", target+"}", 200)
	if calls.Load() != 5 {
		t.Fatal("unexpected forwarding or write replay")
	}
}
