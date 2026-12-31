package cli

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

type startup chan []byte

func (w startup) Write(b []byte) (int, error) { w <- bytes.Clone(b); return len(b), nil }

func liveServer(t *testing.T, vars map[string]string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	started := make(startup, 1)
	done := make(chan struct{})
	var fail bytes.Buffer
	var code int
	go func() {
		defer close(done)
		cmd := append([]string{"ui", "--json", "--addr", "127.0.0.1:0"}, args...)
		code = Run(ctx, cmd, env(vars), started, &fail)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
			if code != 0 || fail.Len() != 0 {
				t.Errorf("unexpected listener exit %d: %s", code, fail.String())
			}
		case <-time.After(8 * time.Second):
			t.Error("listener did not shut down")
		}
	})
	select {
	case <-done:
		t.Fatalf("listener exited at startup: %s", fail.String())
	case <-time.After(5 * time.Second):
		t.Fatal("listener did not start")
	case b := <-started:
		var meta map[string]string
		check(t, json.Unmarshal(b, &meta))
		if meta["inventory"] != "/services" || !strings.HasPrefix(meta["address"], "127.0.0.1:") || len(meta) != 3 {
			t.Fatal("listener metadata invalid")
		}
		return "http://" + meta["address"]
	}
	return ""
}

func TestLoopbackViewer(t *testing.T) {
	token := rand.Text()
	vars := map[string]string{
		"JOBLOOM_DSN":      "sqlite:" + filepath.Join(t.TempDir(), "cli.db"),
		"JOBLOOM_UI_TOKEN": token,
	}
	invoke(t, vars, "db", "upgrade")
	directURL := liveServer(t, vars)
	api := httptest.NewServer(jl.New(jl.WithServiceName("public-catalog")).HTTPHandler())
	defer api.Close()
	proxied := liveServer(t, vars, "--endpoints", "catalog="+api.URL)
	request := func(base, path, method, auth, host, origin string, status int, contains string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, nil)
		check(t, err)
		if auth != "" {
			req.Header.Set("Authorization", "Bearer "+auth)
		}
		if host != "" {
			req.Host = host
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		check(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		check(t, err)
		if status != resp.StatusCode || !json.Valid(raw) || !bytes.Contains(raw, []byte(contains)) ||
			bytes.Contains(raw, []byte(token)) || bytes.Contains(raw, []byte(api.URL)) {
			t.Fatalf("%s %s: expected safe response %d, got %d", method, path, status, resp.StatusCode)
		}
	}
	request(directURL, "/services", "GET", "", "", "", 401, "unauthorized")
	request(directURL, "/services", "GET", token, "", "", 200, "local")
	request(directURL, "/api/v1/jobs", "GET", token, "", "", 200, "jobs")
	request(directURL, "/api/v1/jobs/x/cancel", "POST", token, "", "", 403, "forbidden")
	request(directURL, "/services", "GET", token, "wrong.invalid", "", 403, "forbidden")
	request(directURL, "/services", "GET", token, "", "https://wrong.invalid", 403, "forbidden")
	request(proxied, "/services", "GET", token, "", "", 200, "catalog")
	request(proxied, "/services/catalog/api/v1/health", "GET", token, "", "", 200, "public-catalog")
	request(proxied, "/services/catalog/api/v1/jobs/x/retry", "POST", token, "", "", 403, "forbidden")
	for _, base := range []string{directURL, proxied} {
		request(base, "/jobloom-config.json", "GET", "", "", "", 200, `"source":"gateway"`)
		request(base, "/services?permissions=1", "GET", "", "", "", 401, "unauthorized")
		request(base, "/services?permissions=1", "GET", token, "", "", 200, `"permissions":["ops:read"]`)
		request(base, "/", "GET", "", "wrong.invalid", "", 403, "forbidden")
		request(base, "/", "GET", "", "", "https://example.org", 403, "forbidden")
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(base + "/")
		check(t, err)
		raw, err := io.ReadAll(resp.Body)
		check(t, err)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/html") ||
			!bytes.Contains(raw, []byte("./assets/")) || bytes.Contains(raw, []byte(token)) || bytes.Contains(raw, []byte(api.URL)) {
			t.Fatal("missing or unsafe public entry")
		}
	}
}

func TestCLIStorageNeverEchoesSecrets(t *testing.T) {
	seed := rand.Text()
	for _, source := range []string{"unknown:" + seed, "postgres://%" + seed, "redis://%" + seed} {
		var out, diagnostic bytes.Buffer
		code := Run(t.Context(), []string{"health", "--json"}, env(map[string]string{"JOBLOOM_DSN": source}), &out, &diagnostic)
		if code == 0 || out.Len() > 0 || strings.Contains(diagnostic.String(), seed) {
			t.Fatal("connection data escaped into error output")
		}
	}
}

// Traverse the actual listener twice: CLI -> scoped proxy -> two independently
// authorized mounts. Identical schedule IDs cannot select a different service.
func TestFederatedCLISelectsExactlyOneAuthority(t *testing.T) {
	caller := rand.Text()
	vars := map[string]string{"JOBLOOM_UI_TOKEN": caller, "JOBLOOM_UI_SCOPES": "ops:read,ops:control"}
	var bases []string
	hosts := map[string]*jl.Loom{}
	for _, name := range []string{"east", "west"} {
		issuer := rand.Text()
		prefix := "JOBLOOM_UPSTREAM_" + strings.ToUpper(name) + "_"
		vars[prefix+"TOKEN"] = issuer
		if name == "east" {
			vars[prefix+"SCOPES"] = "ops:read,ops:control"
		}
		app := jl.New(jl.WithServiceName(name))
		hosts[name] = app
		_, err := app.RegisterSchedule(t.Context(), jl.Every("collect", time.Minute), func(context.Context) (string, error) { return "", nil })
		check(t, err)
		upstream := httptest.NewServer(http.StripPrefix("/mounted", app.HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(func(r *http.Request, p jl.Permission) error {
			if r.Header.Get("Authorization") != "Bearer "+issuer {
				return jl.ErrUnauthorized
			}
			return nil
		}))))
		defer upstream.Close()
		bases = append(bases, name+"="+upstream.URL+"/mounted")
	}
	gateway := liveServer(t, vars, "--allow-writes", "--endpoints", strings.Join(bases, ","))
	local := map[string]string{"JOBLOOM_TOKEN": caller}
	invoke(t, local, "schedule", "pause", "collect", "--json", "--endpoint", gateway+"/services/east")
	reject(t, local, "forbidden", "schedule", "pause", "collect", "--endpoint", gateway+"/services/west")
	for name, app := range hosts {
		state, err := app.Backend().GetSchedule(t.Context(), "collect")
		check(t, err)
		if state.Paused != (name == "east") {
			t.Fatal("wrong target or scope")
		}
		raw := invoke(t, local, "health", "--endpoint", gateway+"/services/"+name, "--json")
		if !strings.Contains(raw, `"service_name":"`+name+`"`) {
			t.Fatal("read selected wrong upstream")
		}
	}
}
