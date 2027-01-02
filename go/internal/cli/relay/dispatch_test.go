package relay

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	jl "github.com/mudssky/jobloom/go"
)

const declare = `{"id":"s","expected_revision":0,"queue":"q","job_type":"fetch","interval_seconds":10,"input":{ "n":9007199254740993, "value":"PRIVATE_INPUT" }}`
const manual = `{"id":"s","expected_revision":1,"request_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`

func TestDispatchFederationSeparatesAuthority(t *testing.T) {
	var calls atomic.Int32
	upstream := func(id string) (*jl.Loom, string) {
		app := jl.New(jl.WithDispatchPolicy(id, func(_ context.Context, a jl.DispatchAuthorization) error {
			if a.Namespace == id && string(a.Target.Payload) == `{ "n":9007199254740993, "value":"PRIVATE_INPUT" }` {
				return nil
			}
			return jl.ErrForbidden
		}))
		h := app.HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(func(r *http.Request, p jl.Permission) error {
			calls.Add(1)
			if r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "Bearer PRIVATE_"+id || strings.Contains(r.URL.String(), "PRIVATE") {
				return jl.ErrUnauthorized
			}
			return nil
		}))
		up := httptest.NewServer(h)
		t.Cleanup(up.Close)
		return app, up.URL
	}
	a, alpha := upstream("alpha")
	b, beta := upstream("beta")
	const writable = "ops:read,ops:dispatch"
	const old = "ops:read,ops:control,ops:replay,ops:maintenance"
	gateway := func(client, target string, writes bool) http.Handler {
		e := env{"JOBLOOM_UI_TOKEN": "PRIVATE_UI", "JOBLOOM_UI_SCOPES": client, "JOBLOOM_UPSTREAM_A_TOKEN": "PRIVATE_alpha", "JOBLOOM_UPSTREAM_B_TOKEN": "PRIVATE_beta",
			"JOBLOOM_UPSTREAM_A_SCOPES": target, "JOBLOOM_UPSTREAM_B_SCOPES": writable}
		h, err := NewFederation("a="+alpha+",b="+beta, writes, e.get)
		must(t, err)
		return h
	}
	const left = "/services/a/api/v1/schedules/"
	const right = "/services/b/api/v1/schedules/"
	for _, h := range []http.Handler{gateway(old, writable, true), gateway(writable, old, true), gateway(writable, writable, false)} {
		for _, path := range []string{"declare", "dispatch", "set-paused", "unregister"} {
			request(t, h, "POST", left+path, "PRIVATE_UI", "not-json", 403)
		}
	}
	g := gateway(writable, writable, true)
	if !strings.Contains(request(t, g, "GET", "/services", "PRIVATE_UI", "", 200), "ops:dispatch") {
		t.Fatal("missing dispatch capability hint")
	}
	request(t, g, "POST", left+"declare?scope=beta", "PRIVATE_UI", declare, 400)
	request(t, g, "POST", left+"declare", "PRIVATE_UI", strings.Replace(declare, `"id":"s"`, `"id":"s","id":"x"`, 1), 400)
	request(t, g, "POST", left+"dispatch", "PRIVATE_UI", strings.Replace(manual, "aa", "AB", 1), 400)
	request(t, g, "POST", left+"dispatch", "PRIVATE_UI", strings.Replace(manual, `"id":"s"`, `"id":"s","service":"b"`, 1), 400)
	if calls.Load() != 0 {
		t.Fatal("missing scope or malformed command reached another authority")
	}
	for _, base := range []string{left, right} {
		request(t, g, "POST", base+"declare", "PRIVATE_UI", declare, 200)
		request(t, g, "GET", base+"definitions?id=s", "PRIVATE_UI", "", 200)
		request(t, g, "POST", base+"dispatch", "PRIVATE_UI", manual, 200)
	}
	rowsA, err := a.ListScheduleDeliveries(t.Context(), "s", jl.Page{})
	must(t, err)
	rowsB, err := b.ListScheduleDeliveries(t.Context(), "s", jl.Page{})
	must(t, err)
	if len(rowsA) != 1 || len(rowsB) != 1 || rowsA[0].ID != rowsB[0].ID || rowsA[0].JobID == rowsB[0].JobID {
		t.Fatal("cross-service intent collision")
	}
	request(t, g, "POST", left+"unregister", "PRIVATE_UI", `{"id":"s","expected_revision":1}`, 200)
	request(t, g, "POST", left+"dispatch", "PRIVATE_UI", manual, 409)
	request(t, g, "POST", right+"dispatch", "PRIVATE_UI", manual, 200)
	for path, job := range map[string]string{left: rowsA[0].JobID, right: rowsB[0].JobID} {
		if !strings.Contains(request(t, g, "GET", path+"s/deliveries?limit=1", "PRIVATE_UI", "", 200), job) {
			t.Fatal("misrouted Job association")
		}
	}
	if calls.Load() != 11 {
		t.Fatal("stale confirmation was rebased or retried")
	}
}

const delivery = `{"id":"srun_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","schedule_id":"s","revision":1,"trigger_source":"manual","scheduled_for":null,"started_at":"2026-01-01T00:00:00.000Z","outcome":"enqueued","job_id":"j","job_status":null}`
const definition = `{"id":"s","revision":1,"kind":"enqueue","deleted":false,"queue":"q","job_type":"fetch","schedule":{"id":"s","name":"s","interval_seconds":10,"timezone":"UTC","mode":"cas","allow_concurrent":false,"enabled":true,"paused":false,"consecutive_failures":0,"next_run_at":"2026-01-01T00:00:10.000Z"}}`
const finish = `{"finishes":[{"run_id":"r","terminal_generation":"1","status":"completed","total_items":1,"completed_items":1,"failed_items":0,"cancelled_items":0,"finished_at":"2026-01-01T00:00:00.000Z","outcome":"enqueued","job_id":"j","job_status":null}],"truncated":false}`

func TestDispatchRelayCanonicalTimezone(t *testing.T) {
	// Private input can itself contain a field named timezone. Only the
	// calendar's token may change, never the authorized JSON text.
	const input = `{ "timezone":"utc", "n":9007199254740993 }`
	const body = `{"id":"s","expected_revision":0,"queue":"q","job_type":"fetch","interval_seconds":10,"input":` + input + `,"timezone": "us/PACIFIC"}`
	var calls atomic.Int32
	client := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		raw, err := io.ReadAll(r.Body)
		if err != nil || string(raw) != strings.Replace(body, "us/PACIFIC", "America/Los_Angeles", 1) {
			t.Error("wire input re-encoded or calendar not normalized")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, strings.Replace(definition, "UTC", "Us/Pacific", 1))
	})
	status, out, err := client.Do(t.Context(), "POST", apiPrefix+"schedules/declare", nil, []byte(body))
	if status != 200 || err != nil || !strings.Contains(string(out), "America/Los_Angeles") {
		t.Fatal("alias not canonical on receipt")
	}
	for _, invalid := range []string{"CST", "Local", " Asia/Shanghai", "Aſia/Shanghai", ""} {
		status, _, err = client.Do(t.Context(), "POST", apiPrefix+"schedules/declare", nil, []byte(strings.Replace(body, "us/PACIFIC", invalid, 1)))
		if status != 400 || !jl.IsCode(err, "invalid_argument") {
			t.Fatal("relay accepted invalid calendar")
		}
	}
	cron := strings.Replace(body, `"interval_seconds":10`, `"cron_expr":"15/20 9 * * 1-5"`, 1)
	status, _, err = client.Do(t.Context(), "POST", apiPrefix+"schedules/declare", nil, []byte(cron))
	if status != 400 || !jl.IsCode(err, "invalid_argument") {
		t.Fatal("relay accepted nonportable cron")
	}
	if calls.Load() != 1 {
		t.Fatal("invalid calendar forwarded")
	}
	legacy := strings.Replace(definition, "UTC", "CST", 1)
	legacy = strings.Replace(legacy, `"interval_seconds":10`, `"cron_expr":"/5 * * * *"`, 1)
	good := strings.Replace(strings.ReplaceAll(definition, `"s"`, `"z"`), "UTC", "asia/Calcutta", 1)
	reader := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"definitions":[`+legacy+","+good+`]}`)
	})
	status, out, err = reader.Do(t.Context(), "GET", apiPrefix+"schedules/definitions", nil, nil)
	if err != nil || status != 200 || !strings.Contains(string(out), "Asia/Kolkata") || !strings.Contains(string(out), "CST") || !strings.Contains(string(out), "/5 * * * *") {
		t.Fatal("legacy calendar poisoned relay inventory")
	}
}

func TestDispatchRelayClosedProjections(t *testing.T) {
	check := func(method, path, body, reply string, accept bool) {
		t.Helper()
		var calls atomic.Int32
		c := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, reply)
		})
		status, raw, err := c.Do(t.Context(), method, apiPrefix+path, nil, []byte(body))
		if calls.Load() != 1 {
			t.Fatal("invalid receipt triggered a retry")
		}
		if accept {
			if status != 200 || err != nil || len(raw) == 0 {
				t.Fatal("valid dispatch projection rejected", path, err)
			}
			return
		}
		code := "backend_unavailable"
		if method == "POST" {
			code = "outcome_unknown"
		}
		if !jl.IsCode(err, code) || status != 503 || len(raw) != 0 {
			t.Fatal("unconfirmed dispatch projection escaped", path)
		}
	}
	check("POST", "schedules/dispatch", manual, delivery, true)
	check("POST", "schedules/declare", declare, definition, true)
	check("POST", "schedules/declare", declare, strings.Replace(definition, "UTC", "Etc/UTC", 1), true)
	check("POST", "schedules/declare", declare, strings.Replace(definition, "UTC", "CST", 1), false)
	check("POST", "schedules/set-paused", `{"id":"s","expected_revision":1,"paused":false}`, strings.Replace(definition, "UTC", "CST", 1), true)
	check("POST", "schedules/declare", declare, strings.Replace(definition, "UTC", "America/Vancouver", 1), false)
	check("GET", "runs/r/finishes", "", finish, true)
	for _, replace := range [][2]string{{`"1"`, `"01"`}, {`"1"`, `"0"`}, {`"1"`, `1`}, {`"1"`, `"9223372036854775808"`}, {`"r"`, `"wrong"`}, {`"completed"`, `"cancelled"`}, {`"total_items":1`, `"total_items":2`}, {`"enqueued"`, `"skipped"`}, {`"truncated":false`, `"truncated":true`}, {`"truncated":false`, `"truncated":false,"metadata_json":"PRIVATE"`}, {`"job_status":null`, `"payload_json":"PRIVATE"`}} {
		check("GET", "runs/r/finishes", "", strings.Replace(finish, replace[0], replace[1], 1), false)
	}
	for _, replace := range [][2]string{{`"s"`, `"wrong"`}, {`"revision":1`, `"revision":2`}, {`"q"`, `"other"`}, {`"interval_seconds":10`, `"interval_seconds":11`}, {`"name":"s"`, `"name":"x"`}, {`"schedule":{"id":"s"`, `"schedule":{"id":"other"`}, {`"allow_concurrent":false`, `"allow_concurrent":true`}, {`"paused":false`, `"paused":false,"dedup_key":"PRIVATE"`}} {
		check("POST", "schedules/declare", declare, strings.Replace(definition, replace[0], replace[1], 1), false)
	}
	for _, replace := range [][2]string{{"aaa", "bbb"}, {`"s"`, `"other"`}, {`"revision":1`, `"revision":2`}, {`"scheduled_for":null`, `"scheduled_for":"2026-01-01T00:00:00.000Z"`}, {`"job_status":null`, `"job_status":null,"input":{}`}} {
		check("POST", "schedules/dispatch", manual, strings.Replace(delivery, replace[0], replace[1], 1), false)
	}
	check("GET", "schedules/wrong/deliveries", "", `{"deliveries":[`+delivery+`]}`, false)
	check("GET", "schedules/s/deliveries", "", `{"deliveries":[`+delivery+","+delivery+`]}`, false)
	check("GET", "schedules/definitions", "", `{"definitions":[`+definition+`],"service":"wrong"}`, false)
	check("POST", "schedules/unregister", `{"id":"s","expected_revision":1}`, `{"id":"s","revision":3,"kind":"enqueue","deleted":true}`, false)
	check("POST", "schedules/set-paused", `{"id":"s","expected_revision":1,"paused":true}`, definition, false)
}
