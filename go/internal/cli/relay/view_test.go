package relay

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	jl "github.com/mudssky/jobloom/go"
)

func jobJSON(id, status string) string {
	return fmt.Sprintf(`{"id":%q,"queue":"main","job_type":"fetch","status":%q,"priority":0,"attempts":1,"max_attempts":3,"fencing_token":"9223372036854775807","created_at":"2026-01-01T00:00:00.000Z","run_at":"2026-01-01T00:00:00.000Z"}`, id, status)
}

func TestProjectionDropsPrivateFieldsAndPreservesOrdinals(t *testing.T) {
	c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mount/api/v1/jobs":
			row := strings.TrimSuffix(jobJSON("job", "running"), "}")
			_, _ = io.WriteString(w, `{"payload":"PRIVATE","jobs":[`+row+`,"phase":"PRIVATE","last_error_code":"PRIVATE","payload_json":{"value":"PRIVATE"},"result_json":"PRIVATE","trace_parent":"PRIVATE"}]}`)
		case "/mount/api/v1/jobs/job/attempts":
			_, _ = io.WriteString(w, `{"attempts":[{"id":"a","job_id":"job","attempt_no":"9007199254740993","fencing_token":"9007199254740993","started_at":"2026-01-01T00:00:00Z","status":"lost","error_message":"PRIVATE","phase":"PRIVATE","error_code":"PRIVATE"}]}`)
		case "/mount/api/v1/health":
			_, _ = io.WriteString(w, `{"service_name":"s","instance_id":"i","backend_mode":"redis_memory_fallback","degraded":false,"degraded_reason":"PRIVATE","leadership":"unavailable","spec_version":"v1","timestamp":"2026-01-01T00:00:00Z"}`)
		case "/mount/api/v1/queues/stats":
			_, _ = io.WriteString(w, `{"queues":[{"queue":"q","pending":9007199254740993,"running":1,"retry_wait":1,"completed":1,"dead":1,"cancelled":1,"details":{"key":"PRIVATE"}}]}`)
		}
	})
	for path, contains := range map[string][]string{
		"jobs":              {`"fencing_token":"9223372036854775807"`},
		"jobs/job/attempts": {`"attempt_no":"9007199254740993"`, `"fencing_token":"9007199254740993"`},
		"health":            {`"degraded":true`, `"degraded_reason":"local memory fallback"`, `"timestamp":"2026-01-01T00:00:00.000Z"`},
		"queues/stats":      {`"pending":9007199254740993`},
	} {
		status, body, err := c.Do(t.Context(), "GET", apiPrefix+path, nil, nil)
		must(t, err)
		if status != 200 || bytes.Contains(body, []byte("PRIVATE")) {
			t.Fatal("untrusted fields escaped projection")
		}
		for _, v := range contains {
			if !strings.Contains(string(body), v) {
				t.Fatalf("%s lost exact field %s", path, v)
			}
		}
	}
}

func TestMalformedReadResponses(t *testing.T) {
	valid := jobJSON("job", "running")
	for _, raw := range []string{
		"null", "[]", "{}", "not-json", `{"jobs":null}`, `{"jobs":[null]}`, `{"jobs":[],"jobs":[]}`,
		`{"jobs":[],"next_cursor":"not-valid"}`, `{"jobs":[]} {}`,
		`{"jobs":[` + strings.Replace(valid, `"main"`, `{"secret":"PRIVATE"}`, 1) + `]}`,
		`{"jobs":[` + strings.Replace(valid, `"main"`, `"upstream-test"`, 1) + `]}`,
		`{"jobs":[` + strings.Replace(valid, `"9223372036854775807"`, `9007199254740993`, 1) + `]}`,
		`{"jobs":[` + strings.Replace(valid, `"9223372036854775807"`, `"9223372036854775808"`, 1) + `]}`,
		`{"jobs":[` + strings.Replace(valid, `"9223372036854775807"`, `"01"`, 1) + `]}`,
		`{"jobs":[` + strings.Replace(valid, `"running"`, `"unknown"`, 1) + `]}`,
		`{"jobs":[` + strings.Replace(valid, `"main"`, `"PRIVATE\nlabel"`, 1) + `]}`,
		`{"jobs":[` + strings.Replace(valid, `"priority":0`, `"priority":1.25`, 1) + `]}`,
		`{"jobs":[` + strings.Replace(valid, `"priority":0`, `"priority":4294967295`, 1) + `]}`,
		`{"jobs":[` + strings.Replace(valid, `"created_at"`, `"created_AT"`, 1) + `]}`,
		`{"jobs":[],"hidden":` + strings.Repeat("[", 10) + strings.Repeat("]", 10) + "}",
	} {
		op, _ := lookup("GET", apiPrefix+"jobs")
		op.query(nil)
		status, out, err := op.reply(200, []byte(raw), "upstream-test")
		if status != 503 || err != jl.ErrBackendUnavailable || out != nil {
			t.Fatal("malformed or unsafe upstream read was accepted")
		}
	}
}

func TestUnsafeWriteRepliesAreNeverAcknowledged(t *testing.T) {
	valid := jobJSON("j", "cancelled")
	for _, tc := range []struct {
		status  int
		payload string
	}{
		{200, `{}`}, {201, valid}, {200, `{"id":"j","status":"cancelled"}`},
		{200, jobJSON("other", "cancelled")}, {200, jobJSON("j", "running")},
		{200, strings.TrimSuffix(valid, "}") + `,"payload":{"text":"PRIVATE"}}`},
		{409, `{"code":"not_found","message":"PRIVATE"}`},
		{409, `{"code":"private_error","message":"PRIVATE"}`},
		{503, `{"message":"PRIVATE"}`}, {500, "PRIVATE"},
	} {
		op, _ := lookup("POST", apiPrefix+"jobs/j/cancel")
		status, out, err := op.reply(tc.status, []byte(tc.payload), "")
		if status != 503 || out != nil || err != jl.ErrOutcomeUnknown {
			t.Fatal("unconfirmed write reported a known outcome")
		}
	}
	op, _ := lookup("POST", apiPrefix+"jobs/retry-batch")
	op.ids = []string{"a"}
	for _, raw := range []string{
		`[]`, `[{"id":"a","ok":true,"error":null}]`, `[{"id":"a","ok":false}]`,
		`[{"id":"b","ok":true}]`, `[{"id":"a","ok":false,"error":{"code":"bad","message":"PRIVATE"}}]`,
	} {
		if _, _, err := op.reply(200, []byte(`{"results":`+raw+"}"), ""); err != jl.ErrOutcomeUnknown {
			t.Fatal("accepted partial or reordered selection result")
		}
	}
}

func TestErrorRepliesUseOnlyKnownMessages(t *testing.T) {
	for code, p := range problems {
		c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(p.status)
			fmt.Fprintf(w, `{"code":%q,"message":"PRIVATE","details":{"value":"PRIVATE"}}`, code)
		})
		status, body, err := c.Do(t.Context(), "POST", apiPrefix+"jobs/j/retry", nil, nil)
		if err != p.err || body != nil || status != p.status || strings.Contains(err.Error(), "PRIVATE") {
			t.Fatal("untrusted error text or incorrect error mapping")
		}
	}
}

func TestRedirectsAndAmbiguousTransport(t *testing.T) {
	var leaked atomic.Int32
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked.Add(1) }))
	defer trap.Close()
	for _, code := range []int{301, 302, 303, 307, 308, 0, 200, 204} {
		var calls atomic.Int32
		c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			switch code {
			case 0:
				c, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error("hijack unavailable")
					return
				}
				_ = c.Close()
			case 200:
				w.WriteHeader(200)
				w.(http.Flusher).Flush()
				_, _ = io.WriteString(w, strings.Repeat(" ", maxReply+1)+`{"jobs":[]}`)
			case 204:
				w.Header().Set("Content-Type", "text/html")
				_, _ = io.WriteString(w, `{"jobs":[]}`)
			default:
				w.Header().Set("Location", trap.URL)
				w.WriteHeader(code)
			}
		})
		if _, _, err := c.Do(t.Context(), "GET", apiPrefix+"jobs", nil, nil); err != jl.ErrBackendUnavailable {
			t.Fatal("unsafe response accepted on read")
		}
		if _, _, err := c.Do(t.Context(), "POST", apiPrefix+"jobs/j/cancel", nil, nil); err != jl.ErrOutcomeUnknown {
			t.Fatal("unsafe response accepted on write")
		}
		if calls.Load() != 2 || leaked.Load() != 0 {
			t.Fatal("redirect followed or unsafe request replayed")
		}
	}
}

func TestCursorMustIdentifyLastReturnedRow(t *testing.T) {
	op, _ := lookup("GET", apiPrefix+"jobs")
	op.limit = 1
	for _, id := range []string{"job_b", "job_a"} {
		raw := []byte(`{"jobs":[` + jobJSON(id, "pending") + `],"next_cursor":"MTc2NzIyNTYwMDAwMDpqb2JfYg"}`)
		_, _, err := op.reply(200, raw, "")
		if (err == nil) != (id == "job_b") {
			t.Fatal("cursor escaped returned boundary")
		}
	}
}

func TestConfigProjectionRejectsWrongReceiptsAndNestedCredentials(t *testing.T) {
	const row = `{"namespace":"app","scope_type":"global","scope_id":"default","revision":1,"updated_at":"2026-01-01T00:00:00.000Z","config":`
	op, _ := lookup("GET", apiPrefix+"configs")
	for _, value := range []string{`{"x":[{"note":"upstream-test"}]}`, `{"nested":{"apiKey":"bad"}}`, `{"upstream-test":true}`} {
		_, _, err := op.reply(200, []byte(`{"configs":[`+row+value+`}]}`), "upstream-test")
		if err != jl.ErrBackendUnavailable {
			t.Fatal("credential-like config escaped projection")
		}
	}
	write, _ := lookup("POST", apiPrefix+"configs")
	if _, ok := write.body([]byte(`{"scope_type":"global","scope_id":"default","namespace":"other","config":{}}`)); !ok {
		t.Fatal("valid request rejected")
	}
	if _, _, err := write.reply(200, []byte(row+"{}}"), ""); err != jl.ErrOutcomeUnknown {
		t.Fatal("confirmed a different config target")
	}
}
