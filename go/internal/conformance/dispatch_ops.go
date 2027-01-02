package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/opswire"
)

func (s *scenario) dispatchHTTP(h http.Handler, grant jl.Permission, path, body string, status int) map[string]any {
	s.Helper()
	method := "GET"
	if body != "" {
		method = "POST"
	}
	r := httptest.NewRequestWithContext(s.ctx, method, "/api/v1/"+path, strings.NewReader(body))
	r.Header.Set("Test-Grant", string(grant))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status {
		s.Fatalf("dispatch %s %s: got %d want %d", method, strings.Split(path, "?")[0], w.Code, status)
	}
	for _, private := range []string{"PRIVATE_", `"input"`, "payload_json", "dedup_key", "concurrency_key", "result_json", "metadata_json", "last_error_message", "locked_by", "locked_until", "target_json", "on_finish", "request_id"} {
		s.want(!strings.Contains(w.Body.String(), private), "dispatch route disclosed private input")
	}
	obj, ok := opswire.ParseObject(w.Body.Bytes())
	s.want(ok, "malformed dispatch view")
	return obj
}

// The same hostile input objects are exercised by every SDK. Keep the
// policy permissive here: the transport itself must reject them, before
// invoking the host or writing a single definition.
func sharedDispatchInputs(s *scenario) {
	s.Helper()
	_, source, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(source), "../../../spec/v1/conformance/dispatch-inputs.json"))
	s.check(err)
	var inputs struct {
		Valid, Invalid []json.RawMessage
		Limits         struct {
			Depth   int `json:"max_depth"`
			Members int `json:"max_object_members"`
		}
	}
	s.check(json.Unmarshal(raw, &inputs))
	s.want(len(inputs.Valid) > 0 && len(inputs.Invalid) > 0 && inputs.Limits.Depth == 8 && inputs.Limits.Members == 128, "empty dispatch input vectors or limits")
	for n := 0; n <= 1; n++ {
		members := make(map[string]int)
		for i := range inputs.Limits.Members + n {
			members[strconv.Itoa(i)] = i
		}
		object, err := json.Marshal(map[string]any{"nested": members})
		s.check(err)
		more := []json.RawMessage{object}
		for _, leaf := range []string{"null", "1", "false", `"s"`, "{}"} {
			// Declaration at 0, input at 1 and its first value at 2.
			arrays := inputs.Limits.Depth - 2 + n
			more = append(more, json.RawMessage(`{"list":`+strings.Repeat("[", arrays)+leaf+strings.Repeat("]", arrays)+"}"))
		}
		if n == 0 {
			inputs.Valid = append(inputs.Valid, more...)
		} else {
			inputs.Invalid = append(inputs.Invalid, more...)
		}
	}
	var calls int
	app := jl.New(jl.WithBackend(s.Store), jl.WithDispatchPolicy("fixture", func(context.Context, jl.DispatchAuthorization) error { calls++; return nil }))
	h := app.HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(testGrant))
	submit := func(id string, input json.RawMessage, status int) {
		s.Helper()
		body := `{"id":"` + id + `","expected_revision":0,"queue":"bulk","job_type":"fetch","interval_seconds":5,"input":` + string(input) + "}"
		s.dispatchHTTP(h, jl.OpsDispatch, "schedules/declare", body, status)
	}
	for i, input := range inputs.Invalid {
		submit("invalid"+strconv.Itoa(i), input, 400)
	}
	const legacy = `{"id":"valid0","expected_revision":0,"queue":"bulk","job_type":"fetch","cron_expr":"15/20 9 * * 1-5","input":{}}`
	s.dispatchHTTP(h, jl.OpsDispatch, "schedules/declare", legacy, 400)
	s.want(calls == 0 && len(scheduled(s)) == 0, "invalid input reached policy or storage")
	s.totals(0, 0)
	for i, input := range inputs.Valid {
		id := "valid" + strconv.Itoa(i)
		submit(id, input, 200)
		if i == 0 {
			before := calls
			s.dispatchHTTP(h, jl.OpsDispatch, "schedules/declare", strings.Replace(legacy, "revision\":0", "revision\":1", 1), 400)
			s.want(calls == before, "nonportable Cron reached policy")
		}
		v, err := s.Peer.GetSchedule(s.ctx, id)
		s.check(err)
		s.want(v.Revision == 1 && v.Target != nil && bytes.Equal(v.Target.Payload, input), "accepted dispatch input changed")
		_, err = app.UnregisterSchedule(s.ctx, id, 1)
		s.check(err)
	}
	s.Logf("shared dispatch inputs: valid=%d invalid=%d", len(inputs.Valid), len(inputs.Invalid))
}

func dispatchPermissions(s *scenario) {
	sharedDispatchInputs(s)
	const good = `{"id":"s","expected_revision":0,"queue":"bulk","job_type":"fetch","interval_seconds":5,"input":{"page":1}}`
	const paused = `{"id":"s","expected_revision":1,"paused":true}`
	const send = `{"id":"s","expected_revision":2,"request_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`
	const retire = `{"id":"s","expected_revision":2}`
	approved := func(_ context.Context, a jl.DispatchAuthorization) error {
		if a.Namespace == "test" && a.Target.Queue == "bulk" && a.Target.JobType == "fetch" && bytes.Equal(a.Target.Payload, []byte(`{"page":1}`)) {
			return nil
		}
		return jl.ErrForbidden
	}
	probe := s.newProbe(s.Store, approved, false)
	app := probe.app
	h := app.HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(testGrant))
	ro := jl.ReadOnlyHTTPHandler(s.Peer, app.Health, jl.WithOpsWrites(), jl.WithOpsAuthorizer(testGrant))
	noPolicy := jl.New(jl.WithBackend(probe)).HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(testGrant))
	for op, body := range map[string]string{"declare": good, "dispatch": send, "unregister": retire, "set-paused": paused} {
		for _, grant := range []jl.Permission{jl.OpsRead, jl.OpsControl, jl.OpsReplay, jl.OpsMaintenance} {
			s.dispatchHTTP(h, grant, "schedules/"+op, "not JSON", 403)
		}
		for _, denied := range []http.Handler{ro, noPolicy} {
			s.dispatchHTTP(denied, jl.OpsDispatch, "schedules/"+op, body, 403)
		}
	}
	s.dispatchHTTP(h, jl.OpsDispatch, "schedules/definitions", "", 403)
	s.want(probe.gets.Load() == 0 && probe.clocks.Load() == 0 && probe.attempts.Load() == 0, "denied call reached store")
	post := func(op, body string, status int) map[string]any {
		s.Helper()
		return s.dispatchHTTP(h, jl.OpsDispatch, "schedules/"+op, body, status)
	}
	for _, bad := range []string{
		strings.Replace(good, `"expected_revision":0,`, "", 1),
		strings.Replace(good, `"expected_revision":0`, `"expected_revision":0,"expected_revision":0`, 1),
		strings.Replace(good, `"page":1`, `"page":1,"page":1`, 1),
		strings.Replace(good, `"page":1`, `"token":"PRIVATE_INPUT"`, 1),
		strings.Replace(good, `"page":1`, `"url":"https://invalid.example"`, 1),
		strings.Replace(good, `"input"`, `"name":null,"input"`, 1),
		strings.Replace(good, `"input"`, `"dedup_key":"PRIVATE_KEY","input"`, 1),
		strings.Replace(good, `"input"`, `"cron_expr":"* * * * *","input"`, 1),
		strings.Replace(good, `{"page":1}`, `[]`, 1),
		strings.Repeat(" ", 64<<10) + good,
		strings.Replace(good, `{"page":1}`, `{"page":"`+strings.Repeat("中", 5500)+`"}`, 1),
	} {
		post("declare", bad, 400)
	}
	for _, bad := range []string{strings.ToUpper(intentA), intentA + "0", intentA[:31], "", strings.Repeat("x", 32)} {
		post("dispatch", strings.Replace(send, intentA, bad, 1), 400)
	}
	post("declare?x=1", good, 400)
	post("declare", strings.Replace(good, "bulk", "other", 1), 403)
	post("declare", strings.Replace(good, "fetch", "other", 1), 403)
	post("declare", strings.Replace(good, `"page":1`, `"page":2`, 1), 403)
	post("dispatch", send, 404)
	s.want(len(scheduled(s)) == 0, "denied definition persisted")
	v := post("declare", good, 200)
	s.want(v["kind"] == "enqueue" && v["revision"] == json.Number("1"), "wrong declaration receipt")
	for _, op := range []string{"run", "pause", "resume"} {
		r := httptest.NewRequest("POST", "/api/v1/schedules/s/"+op, nil)
		r.Header.Set("Test-Grant", string(jl.OpsControl))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		s.want(w.Code == 409, "legacy control accepted Enqueue")
	}
	v = post("set-paused", paused, 200)
	s.want(v["revision"] == json.Number("2") && v["schedule"].(map[string]any)["paused"] == true, "pause not conditional")
	post("dispatch", strings.Replace(send, ":2", ":1", 1), 409)
	v = post("dispatch", send, 200)
	s.want(v["outcome"] == "enqueued" && v["id"] == "srun_"+intentA && v["scheduled_for"] == nil, "wrong manual identity")
	s.want(post("dispatch", send, 200)["job_id"] == v["job_id"], "duplicate manual Job")
	tomb := post("unregister", retire, 200)
	s.want(len(tomb) == 4 && tomb["deleted"] == true && tomb["revision"] == json.Number("3"), "bad tombstone receipt")
	post("declare", good, 409)
	lookup := func(q string) []any {
		return s.dispatchHTTP(ro, jl.OpsRead, "schedules/definitions"+q, "", 200)["definitions"].([]any)
	}
	s.want(len(lookup("")) == 0 && len(lookup("?id=missing")) == 0 && len(lookup("?id=s")) == 1 && lookup("?id=s")[0].(map[string]any)["deleted"] == true, "definition lookup lost tombstone or leaked retired row")
	for _, query := range []string{"?id=s&id=s", "?id=..", "?limit=1"} {
		s.dispatchHTTP(ro, jl.OpsRead, "schedules/definitions"+query, "", 400)
	}
	s.totals(1, 0)
	// Even an allowed new target cannot be used to replace a disallowed
	// current target. Ops must not silently drop SDK-only options either.
	admin := dispatcher(s.Store)
	for _, id := range []string{"locked", "keyed"} {
		req := declaration(id)
		if id == "locked" {
			req.Target.Queue = "other"
		} else {
			req.Target.ConcurrencyKey = "PRIVATE_KEY"
		}
		_, err := admin.DeclareSchedule(s.ctx, req)
		s.check(err)
		body := strings.Replace(strings.Replace(good, `"s"`, `"`+id+`"`, 1), `"expected_revision":0`, `"expected_revision":1`, 1)
		code := 403
		if id == "keyed" {
			code = 409
		}
		post("declare", body, code)
		s.want(s.scheduleState(id).Revision == 1, "rejected replacement advanced revision")
	}
	_, err := app.RegisterSchedule(s.ctx, jl.Every("local", time.Minute), func(context.Context) (string, error) { return "PRIVATE_SUMMARY", nil })
	s.check(err)
	r := httptest.NewRequest("POST", "/api/v1/schedules/local/run", nil)
	r.Header.Set("Test-Grant", string(jl.OpsControl))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	s.want(w.Code == 202 && !strings.Contains(w.Body.String(), "PRIVATE_"), "callback Run Now changed")
	deadline := time.Now().Add(3 * time.Second)
	for s.scheduleState("local").RunningRunID != "" {
		if time.Now().After(deadline) {
			s.Fatal("callback lease not settled")
		}
		time.Sleep(time.Millisecond)
	}
	post("unregister", `{"id":"local","expected_revision":1}`, 409)
}

func scheduled(s *scenario) []jl.ScheduleState {
	rows, err := s.Peer.ListSchedules(s.ctx)
	s.check(err)
	return rows
}

func deliveryViews(s *scenario) {
	r := s.largeRun()
	req := declaration("s")
	req.Target.ConcurrencyKey = "PRIVATE_KEY"
	s.install(req, s.now(), false)
	p := s.newProbe(s.Store, allowDispatch, false)
	p.start(s)
	p.page(s, 1)
	p.release()
	p.page(s, 0)
	p.stop(s)
	c := s.oneClaim("bulk")
	_, err := s.Store.FailOrRetry(s.ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, "error", "PRIVATE_DETAIL", nil)
	s.check(err)
	member := s.oneClaim("default")
	_, err = s.Store.Complete(s.ctx, member.Job.ID, member.Attempt.ID, member.Job.FencingToken, json.RawMessage(`{"body":"PRIVATE_RESULT"}`))
	s.check(err)
	f := s.assertFinish(r.ID, large+1, jl.RunStatusCompleted, jl.DispatchEnqueued)
	app := dispatcher(s.Peer)
	h := jl.ReadOnlyHTTPHandler(s.Peer, app.Health, jl.WithOpsAuthorizer(testGrant))
	const deliveries = "schedules/s/deliveries"
	finishes := "runs/" + r.ID + "/finishes"
	for _, path := range []string{deliveries, finishes} {
		s.dispatchHTTP(h, jl.OpsControl, path, "", 403)
	}
	get := func(path string) map[string]any { s.Helper(); return s.dispatchHTTP(h, jl.OpsRead, path, "", 200) }
	page := get(deliveries + "?limit=1")
	v := page["deliveries"].([]any)[0].(map[string]any)
	s.want(len(v) == 9 && v["job_id"] == c.Job.ID && v["outcome"] == "enqueued" && v["job_status"] == "dead" && v["scheduled_for"] != nil, "wrong delivery projection")
	history := get(finishes)
	rows := history["finishes"].([]any)
	latest := rows[0].(map[string]any)
	s.want(len(rows) == 16 && history["truncated"] == true && latest["job_id"] == f.JobID && latest["terminal_generation"] == "9007199254740993" &&
		latest["job_status"] == "pending" && rows[1].(map[string]any)["job_status"] == nil, "rounded or missing Run association")
	s.at(s.now().Add(2 * time.Millisecond))
	report, err := s.Store.(jl.RetentionStore).Cleanup(s.ctx, jl.RetentionPolicy{Dead: time.Millisecond})
	s.check(err)
	s.want(report.Jobs == 1, "dead cleanup failed")
	v = get(deliveries)["deliveries"].([]any)[0].(map[string]any)
	status, present := v["job_status"]
	s.want(present && status == nil && v["job_id"] == c.Job.ID && s.scheduleState("s").ConsecutiveFailures == 0, "missing Job reported as failed")
	s.dispatchHTTP(h, jl.OpsRead, finishes+"?limit=1", "", 400)
	s.dispatchHTTP(h, jl.OpsRead, "runs/none/finishes", "", 404)
	s.dispatchHTTP(h, jl.OpsRead, "schedules/none/deliveries", "", 404)
	for _, intent := range []string{intentA, intentB} {
		_, err = app.DispatchScheduleNow(s.ctx, "s", 1, intent)
		s.check(err)
	}
	_, err = app.UnregisterSchedule(s.ctx, "s", 1)
	s.check(err)
	expected := s.deliveries("s")
	path := deliveries + "?limit=1"
	for i, v := range expected {
		page = get(path)
		row := page["deliveries"].([]any)
		s.want(len(row) == 1 && row[0].(map[string]any)["id"] == v.ID, "equal-time delivery pagination duplicated or skipped a row")
		cursor, _ := page["next_cursor"].(string)
		s.want((cursor != "") == (i < len(expected)-1), "wrong final cursor")
		path = deliveries + "?limit=1&cursor=" + cursor
	}
	s.want(len(expected) == 3, "retirement erased deliveries")
}
