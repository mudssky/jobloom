package webui

import (
	"bytes"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	jl "github.com/mudssky/jobloom/go"
)

func TestStaticAssetsAreLocalAndHaveIdenticalBytes(t *testing.T) {
	h := Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("static path reached the protected API")
	}))
	err := fs.WalkDir(bundle, "assets", func(filename string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		want, err := bundle.ReadFile(filename)
		if err != nil {
			return err
		}
		uri := strings.TrimPrefix(filename, "assets")
		for _, method := range []string{"HEAD", "GET"} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(method, uri, nil))
			headers := w.Header()
			if w.Code != 200 || headers.Get("Content-Length") != strconv.Itoa(len(want)) ||
				headers.Get("Content-Type") != media(uri[1:]) || headers.Get("X-Content-Type-Options") != "nosniff" ||
				headers.Get("Referrer-Policy") != "no-referrer" || headers.Get("Content-Security-Policy") != policy {
				t.Fatal("invalid static response", uri, method)
			}
			if (method == "GET" && !bytes.Equal(w.Body.Bytes(), want)) || (method == "HEAD" && w.Body.Len() != 0) {
				t.Fatal("asset byte mismatch", uri, method)
			}
			if strings.Contains(headers.Get("Cache-Control"), "immutable") != strings.HasPrefix(uri, "/assets/") {
				t.Fatal("unsafe cache lifetime", uri)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestStaticPathsAreNotRedirectsOrSPAFallbacks(t *testing.T) {
	h := Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("unexpected fallthrough") }))
	for _, path := range []string{"/assets", "/assets/", "/assets/index.js", "/prototype/", "/src/main.tsx", "/api/../index.html",
		"/%69ndex.html", "/assets/%2e%2e/index.html", "//index.html", "/foo/../index.html", "/%5Cindex.html", "/services",
		"/missing", "/%2Fapi/v1/health", "https://example.org/"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 404 || w.Header().Get("Location") != "" || strings.Contains(w.Body.String(), "<html") {
			t.Fatal("unexpected routing", path, w.Code)
		}
	}
	for _, test := range []struct {
		method string
		code   int
	}{{"POST", 405}, {"GET", 400}} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(test.method, "/index.html", strings.NewReader("unexpected")))
		if w.Code != test.code {
			t.Fatal("invalid method/body", w.Code)
		}
	}
}

func TestNestedOpsAndHintsNeverGrantAccess(t *testing.T) {
	loom := jl.New(jl.WithServiceName("nested"))
	for _, hints := range [][]jl.Permission{nil, {jl.OpsControl, jl.OpsControl, "unknown"}, {jl.OpsReplay}, {jl.OpsMaintenance}, {jl.OpsDispatch}} {
		mux := http.NewServeMux()
		mux.Handle("/nested/ops/", http.StripPrefix("/nested/ops", Handler(loom.HTTPHandler(), hints...)))
		server := httptest.NewServer(mux)
		t.Cleanup(server.Close)
		call := func(method, path string, status int) string {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), method, server.URL+"/nested/ops/"+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := server.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			raw, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != status {
				t.Fatal(method, path, resp.StatusCode, err)
			}
			return string(raw)
		}
		if !strings.Contains(call("GET", "?layout=embed&lang=en", 200), "./assets/") {
			t.Fatal("missing nested application")
		}
		configuration := call("GET", "jobloom-config.json", 200)
		expected := "ops:read"
		if len(hints) > 0 {
			expected += `","` + string(hints[0])
		}
		if strings.TrimSpace(configuration) != `{"source":"single","layout":"embed","permissions":["`+expected+`"]}` {
			t.Fatal("unexpected hints", configuration)
		}
		if !strings.Contains(call("GET", "api/v1/health", 200), `"service_name":"nested"`) {
			t.Fatal("incorrect API mount")
		}
		for _, action := range []string{"retry", "cancel"} {
			if !json.Valid([]byte(call("POST", "api/v1/jobs/job/"+action, 403))) {
				t.Fatal("missing typed denial")
			}
		}
		call("POST", "api/v1/schedules/dispatch", 403)
		call("GET", "api/v1/not-an-operation", 404)
	}
}

func ExampleHandler() {
	loom := jl.New()
	mux := http.NewServeMux()
	mux.Handle("/_jobloom/", http.StripPrefix("/_jobloom", Handler(loom.HTTPHandler())))
}
