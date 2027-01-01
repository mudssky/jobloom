package conformance

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func (s *scenario) dead(queue, typ, code, dedup string, wide bool) jl.Job {
	s.Helper()
	j := s.enqueue(jl.EnqueueRequest{Queue: queue, JobType: typ, DedupKey: dedup, Payload: json.RawMessage(`"PRIVATE_INPUT"`)}).Job
	if wide {
		s.SeedToken(j.ID, 9007199254740992)
	}
	rows := s.reserve(j.Queue, 1, time.Minute)
	s.want(len(rows) == 1 && rows[0].Job.ID == j.ID, "wrong dead fixture claimed")
	c := rows[0]
	death, err := s.Store.FailOrRetry(s.ctx, j.ID, c.Attempt.ID, c.Job.FencingToken, code, "PRIVATE_TEXT", nil)
	s.check(err)
	return death
}

func (s *scenario) httpCall(h http.Handler, grant jl.Permission, path, body string, status int) []byte {
	s.Helper()
	method := "GET"
	if body != "" {
		method = "POST"
	}
	r := httptest.NewRequestWithContext(s.ctx, method, "/api/v1/"+path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Test-Grant", string(grant))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status {
		s.Fatalf("unexpected %s %s response: %d want %d", method, strings.Split(path, "?")[0], w.Code, status)
	}
	for _, private := range []string{"PRIVATE_", "private_code", "payload_json", "result_json", "last_error_message", "metadata_json", "dedup_key", "run_id", "execution_deadline", "locked_until"} {
		s.want(!strings.Contains(w.Body.String(), private), "Ops returned a private field")
	}
	return w.Body.Bytes()
}

func testGrant(r *http.Request, p jl.Permission) error {
	if r.Header.Get("Test-Grant") != string(p) {
		return jl.ErrForbidden
	}
	return nil
}

type deathList struct {
	Jobs []struct {
		ID    string `json:"id"`
		Token string `json:"fencing_token"`
		Code  string `json:"last_error_code"`
	} `json:"jobs"`
	Cursor string `json:"next_cursor"`
}

func deadPreview(s *scenario) {
	a := s.dead("default", "fetch", "remote_busy", "PRIVATE_DEDUP", false)
	b := s.dead("default", "fetch", "remote_busy", "", true)
	s.dead("default", "fetch", "private_code", "", false)
	s.dead("other", "fetch", "remote_busy", "", false)
	s.dead("default", "index", "remote_busy", "", false)
	r := s.run(jl.SubmitRunRequest{Items: []jl.SubmitRunItem{{ItemKey: "m"}}})
	c := s.reserve("default", 1, time.Minute)[0]
	_, err := s.Store.FailOrRetry(s.ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, "remote_busy", "PRIVATE_TEXT", nil)
	s.check(err)
	s.want(s.state(r.ID).FailedItems == 1, "dead Run fixture not terminal")
	s.at(s.now().Add(10 * time.Millisecond))
	upper := s.dead("default", "fetch", "remote_busy", "", false)
	app := jl.New(jl.WithBackend(s.Peer))
	h := jl.ReadOnlyHTTPHandler(s.Peer, app.Health, jl.WithPublicLabels("remote_busy"), jl.WithOpsAuthorizer(testGrant))
	page := func(query string, status int) deathList {
		var v deathList
		s.check(json.Unmarshal(s.httpCall(h, jl.OpsRead, "jobs/dead?"+query, "", status), &v))
		return v
	}
	const wire = "2006-01-02T15:04:05.000Z"
	filter := url.Values{"queue": {"default"}, "job_type": {"fetch"}, "error_code": {"remote_busy"}, "limit": {"1"},
		"finished_from": {a.FinishedAt.Format(wire)}, "finished_before": {upper.FinishedAt.Format(wire)}}
	expected := []jl.Job{a, b}
	slices.SortFunc(expected, func(a, b jl.Job) int {
		if n := b.FinishedAt.Compare(*a.FinishedAt); n != 0 {
			return n
		}
		return strings.Compare(b.ID, a.ID)
	})
	for i, j := range expected {
		got := page(filter.Encode(), 200)
		s.want(len(got.Jobs) == 1 && got.Jobs[0].ID == j.ID && got.Jobs[0].Token == strconv.FormatInt(j.FencingToken, 10) &&
			got.Jobs[0].Code == "remote_busy" && (got.Cursor != "") == (i == 0), "dead preview lost ordering, token precision, filter or cursor")
		filter.Set("cursor", got.Cursor)
	}
	s.want(len(page("", 200).Jobs) == 6, "preview exposed Run member or lost a standalone death")
	for _, q := range []string{"error_code=private_code", "limit=101", "queue=x&queue=y", "error_code=remote_busy&status=dead",
		"finished_from=2026-01-01", "finished_before=2026-01-01T00:00:00.000Z&finished_from=2026-01-01T00:00:00.000Z"} {
		page(q, 400)
	}
	s.want(s.job(a.ID).Status == jl.JobStatusDead && s.job(b.ID).Status == jl.JobStatusDead, "preview mutated history")
}

func confirmedReplay(s *scenario) {
	gone := s.dead("default", "fetch", "busy", "", false)
	s.at(gone.FinishedAt.Add(300 * time.Millisecond))
	changed := s.dead("default", "fetch", "busy", "", false)
	good := s.dead("default", "fetch", "busy", "", true)
	taken := s.dead("default", "fetch", "busy", "shared", false)
	app := jl.New(jl.WithBackend(s.Store))
	h := app.HTTPHandler(jl.WithOpsWrites(), jl.WithOpsAuthorizer(testGrant))
	var preview deathList
	s.check(json.Unmarshal(s.httpCall(h, jl.OpsRead, "jobs/dead", "", 200), &preview))
	s.want(len(preview.Jobs) == 4, "incomplete replay candidates")
	confirmed := map[string]jl.ReplayTarget{}
	for _, item := range preview.Jobs {
		n, err := strconv.ParseInt(item.Token, 10, 64)
		s.check(err)
		confirmed[item.ID] = jl.ReplayTarget{ID: item.ID, FencingToken: n}
	}
	_, err := s.Peer.RetryDeadJob(s.ctx, changed.ID)
	s.check(err)
	s.fail(s.claim("b", 1, changed.ID)[0], nil)
	fresh := s.enqueue(jl.EnqueueRequest{DedupKey: "shared"}).Job
	s.clean(jl.RetentionPolicy{Dead: s.now().Sub(*gone.FinishedAt)}, jl.CleanupReport{Jobs: 1})
	selection := jl.ReplayRequest{MaxPerSecond: 10, Targets: []jl.ReplayTarget{
		confirmed[changed.ID], confirmed[good.ID], confirmed[taken.ID], confirmed[gone.ID],
	}}
	raw, err := json.Marshal(selection)
	s.check(err)
	start := time.Now()
	response := s.httpCall(h, jl.OpsReplay, "jobs/replay", string(raw), 200)
	s.want(time.Since(start) >= 300*time.Millisecond, "replay starts were not paced")
	var receipt struct {
		Results []struct {
			ID    string
			OK    bool
			Error *jl.CodedError
		}
	}
	s.check(json.Unmarshal(response, &receipt))
	s.want(len(receipt.Results) == 4, "partial replay lost outcomes")
	for i, code := range []string{"invalid_state_transition", "", "already_exists", "not_found"} {
		result := receipt.Results[i]
		s.want(result.ID == selection.Targets[i].ID && result.OK == (code == "") &&
			(result.OK && result.Error == nil || !result.OK && result.Error != nil && result.Error.Code == code), "incorrect replay result")
	}
	after := s.job(good.ID)
	s.want(after.Status == jl.JobStatusPending && after.FencingToken == 9007199254740993 && after.Attempts == 0 &&
		s.job(changed.ID).FencingToken == 2 && s.job(changed.ID).Status == jl.JobStatusDead && s.job(taken.ID).Status == jl.JobStatusDead &&
		s.job(fresh.ID).Status == jl.JobStatusPending, "replay lost guard or rolled back a success")
	ctx, cancel := context.WithCancel(s.ctx)
	cancel()
	_, err = s.governance().ReplayDeadJobs(ctx, jl.ReplayRequest{Targets: []jl.ReplayTarget{{ID: changed.ID, FencingToken: 2}}})
	s.want(err != nil && s.job(changed.ID).Status == jl.JobStatusDead, "cancelled caller scheduled another write")
}

// Observe actual calls after authorization. Successful requests still use
// the same authority and conditional writes as every other native case.
type countedOps struct {
	jl.Backend
	jl.GovernanceStore
	calls int
}

func (c *countedOps) PauseQueue(ctx context.Context, q string) (jl.QueuePauseState, error) {
	c.calls++
	return c.GovernanceStore.PauseQueue(ctx, q)
}
func (c *countedOps) ResumeQueue(ctx context.Context, q string) (jl.QueuePauseState, error) {
	c.calls++
	return c.GovernanceStore.ResumeQueue(ctx, q)
}
func (c *countedOps) ReplayDeadJobs(ctx context.Context, r jl.ReplayRequest) ([]jl.ReplayResult, error) {
	c.calls++
	return c.GovernanceStore.ReplayDeadJobs(ctx, r)
}
func (c *countedOps) ExpireJobs(ctx context.Context, n int) (int, error) {
	c.calls++
	return c.GovernanceStore.ExpireJobs(ctx, n)
}
func (c *countedOps) PreviewDeadJobs(ctx context.Context, f jl.DeadJobFilter) ([]jl.DeadJob, error) {
	c.calls++
	return c.GovernanceStore.PreviewDeadJobs(ctx, f)
}

func governancePermissions(s *scenario) {
	dead := s.dead("default", "fetch", "private_code", "", false)
	store := &countedOps{Backend: s.Store, GovernanceStore: s.governance()}
	l := jl.New(jl.WithBackend(store))
	options := []jl.HTTPOption{jl.WithOpsWrites(), jl.WithOpsAuthorizer(testGrant)}
	h := l.HTTPHandler(options...)
	view := jl.ReadOnlyHTTPHandler(store, l.Health, options...)
	type operation struct {
		path, body string
		grant      jl.Permission
	}
	selection := `{"targets":[{"id":"` + dead.ID + `","fencing_token":"1"}]}`
	for _, o := range []operation{
		{"queues/pause", `{"queue":"bulk"}`, jl.OpsControl}, {"queues/resume", `{"queue":"bulk"}`, jl.OpsControl},
		{"jobs/replay", selection, jl.OpsReplay}, {"maintenance/expire", "{}", jl.OpsMaintenance},
	} {
		for _, grant := range []jl.Permission{jl.OpsRead, jl.OpsControl, jl.OpsReplay, jl.OpsMaintenance} {
			if grant == o.grant {
				continue
			}
			for _, body := range []string{"{", o.body} {
				s.httpCall(h, grant, o.path, body, 403)
			}
		}
		s.httpCall(view, o.grant, o.path, o.body, 403)
		s.httpCall(h, o.grant, o.path+"?&", o.body, 400)
		s.httpCall(h, o.grant, o.path, "null", 400)
		s.httpCall(h, o.grant, o.path, strings.Repeat(" ", 64<<10)+o.body, 400)
	}
	s.httpCall(h, jl.OpsControl, "jobs/dead", "", 403)
	s.httpCall(h, jl.OpsRead, "jobs/dead?error_code=private_code", "", 400)
	for _, body := range []string{`{"queue":"bulk"}`, `{"targets":[]}`, `{"targets":null}`,
		`{"targets":[{"id":"j","fencing_token":"1"},{"id":"j","fencing_token":"2"}]}`,
		`{"targets":[{"id":"j","id":"x","fencing_token":"1"}]}`,
		`{"targets":[{"id":"j","fencing_token":1}]}`, `{"targets":[{"id":"j","fencing_token":"01"}]}`,
		`{"targets":[{"id":"j","fencing_token":"9223372036854775808"}]}`,
		`{"targets":[{"id":"j","fencing_token":"1"}],"max_per_second":0}`,
		`{"targets":[{"id":"j","fencing_token":"1"}],"max_per_second":null}`} {
		s.httpCall(h, jl.OpsReplay, "jobs/replay", body, 400)
	}
	for _, body := range []string{`{}`, `{"queue":""}`, `{"queue":"x","job_type":null}`, `{"queue":"x","job_type":""}`, `{"queue":"x","queue":"y"}`, `{"queue":"x","dedup_key":"x"}`} {
		s.httpCall(h, jl.OpsControl, "queues/pause", body, 400)
	}
	for _, body := range []string{`{"limit":65}`, `{"limit":0}`, `{"limit":null}`, `{"limit":1,"limit":2}`, `{"workers_ms":10}`} {
		s.httpCall(h, jl.OpsMaintenance, "maintenance/expire", body, 400)
	}
	s.want(store.calls == 0 && s.job(dead.ID).Status == jl.JobStatusDead, "authorization/validation contacted storage")
	target := `{"queue":"bulk","job_type":"fetch"}`
	s.httpCall(h, jl.OpsControl, "queues/pause", target, 200)
	raw := s.httpCall(view, jl.OpsRead, "queues/pauses?queue=bulk", "", 200)
	s.want(strings.Contains(string(raw), `"job_type":"fetch"`), "pause missing on read-only mount")
	s.httpCall(h, jl.OpsControl, "queues/resume", target, 200)
	rows, err := s.controls().ListQueuePauses(s.ctx, jl.QueuePauseFilter{})
	s.check(err)
	s.want(len(rows) == 0, "pause survived resume")
	expired := s.httpCall(h, jl.OpsMaintenance, "maintenance/expire", "{}", 200)
	s.want(strings.TrimSpace(string(expired)) == `{"expired":0}` && store.calls == 1, "missing maintenance count or guard")
}
