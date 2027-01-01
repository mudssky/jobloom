// Go driver for C30 and M8–M10, built only by scripts/check-interop.py.
// The test-only ordinal injection is not a JobLoom CLI or SDK capability.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/postgres"
	"github.com/mudssky/jobloom/go/backend/redis"
	"github.com/mudssky/jobloom/go/backend/sqlite"
	rdb "github.com/redis/go-redis/v9"
)

const (
	token   int64 = 9007199254740993
	trace         = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	payload       = `{"label":"音楽","key":"9007199254740993","tags":[null,true,2]}`
	result        = `{"accepted":true}`
)

type store interface {
	jl.Backend
	jl.GovernanceStore
	jl.ResourceLimitStore
	jl.MaintenanceStore
	jl.WorkerStore
	Close() error
}

func check(ok bool) {
	if !ok {
		panic("C30 assertion")
	}
}
func must(err error) { check(err == nil) }

func open(ctx context.Context, mode jl.BackendMode, ns string, migrate bool) store {
	naming := jl.DatabaseNamingConfig{Schema: ns, TablePrefix: "wire_"}
	var db store
	var err error
	switch mode {
	case jl.BackendModeSQLite:
		db, err = sqlite.Open(ctx, sqlite.Config{DSN: os.Getenv("JOBLOOM_C30_FILE"), Naming: naming, AutoMigrate: migrate})
	case jl.BackendModePostgres:
		db, err = postgres.Open(ctx, postgres.Config{DSN: os.Getenv("JOBLOOM_TEST_PG_DSN"), Naming: naming, AutoMigrate: migrate})
	case jl.BackendModeRedis:
		db, err = redis.Open(ctx, redis.Config{URL: os.Getenv("JOBLOOM_TEST_REDIS_URL"), KeyPrefix: ns})
	default:
		panic("unknown fixture backend")
	}
	must(err)
	return db
}

// Only touch the single new fixture record before the consumer process is
// started. No API can request a token or select a production namespace.
func seed(ctx context.Context, b store, ns, id string) {
	j, err := b.GetJob(ctx, id)
	must(err)
	check(j.ID == id && j.SubmissionID == "wire-1" && j.FencingToken == 0 && j.Status == jl.JobStatusPending && j.Attempts == 0)
	if b.Mode() == jl.BackendModeRedis {
		opts, err := rdb.ParseURL(os.Getenv("JOBLOOM_TEST_REDIS_URL"))
		must(err)
		opts.MaxRetries = -1
		c := rdb.NewClient(opts)
		defer c.Close()
		key := ns + ":v1/jobs"
		raw, err := c.HGet(ctx, key, id).Bytes()
		must(err)
		var doc map[string]json.RawMessage
		must(json.Unmarshal(raw, &doc))
		check(string(doc["fencing_token"]) == `"0"` && string(doc["status"]) == `"pending"`)
		doc["fencing_token"] = json.RawMessage(`"9007199254740992"`)
		raw, err = json.Marshal(doc)
		must(err)
		count, err := c.HSet(ctx, key, id, raw).Result()
		must(err)
		check(count == 0)
	} else {
		name, err := (jl.DatabaseNamingConfig{Schema: ns, TablePrefix: "wire_"}).Table(b.Mode(), "jobs")
		must(err)
		stmt := "UPDATE " + name + " SET fencing_token=$1 WHERE id=$2 AND fencing_token=0 AND status='pending' AND submission_id='wire-1'"
		switch db := b.(type) {
		case *sqlite.Backend:
			r, err := db.DB().ExecContext(ctx, stmt, token-1, id)
			must(err)
			n, err := r.RowsAffected()
			must(err)
			check(n == 1)
		case *postgres.Backend:
			tag, err := db.Pool().Exec(ctx, stmt, token-1, id)
			must(err)
			check(tag.RowsAffected() == 1)
		default:
			panic("unsupported fixture backend")
		}
	}
	j, err = b.GetJob(ctx, id)
	must(err)
	check(j.FencingToken == token-1 && j.Attempts == 0)
}

func input(at time.Time) jl.EnqueueRequest {
	return jl.EnqueueRequest{JobType: "collect", RunAt: at, Payload: json.RawMessage(payload), SubmissionID: "wire-1", TraceParent: trace}
}
func equals(raw json.RawMessage, want string) bool {
	var a, b any
	must(json.Unmarshal(raw, &a))
	must(json.Unmarshal([]byte(want), &b))
	return reflect.DeepEqual(a, b)
}
func verify(j jl.Job, id string, at time.Time, status jl.JobStatus) {
	check(j.ID == id && j.Status == status && j.Queue == "default" && j.JobType == "collect" && j.FencingToken == token && j.Attempts == 1)
	check(j.DedupKey == "" && j.RunID == "" && j.SubmissionID == "wire-1" && j.TraceParent == trace && j.RunAt.Equal(at))
	check(equals(j.Payload, payload))
}

func consume(ctx context.Context, db store, id string, at time.Time) {
	req := jl.ClaimRequest{WorkerID: "interop-worker", AcceptedJobTypes: []string{"collect"}}
	now := func() time.Time { v, err := db.Now(ctx); must(err); return v }
	check(now().Before(at))
	rows, err := db.Claim(ctx, req)
	must(err)
	check(len(rows) == 0)
	for now().Before(at) {
		time.Sleep(25 * time.Millisecond)
	}
	rows, err = db.Claim(ctx, req)
	must(err)
	check(len(rows) == 1)
	claim := rows[0]
	verify(claim.Job, id, at, jl.JobStatusRunning)
	check(claim.Attempt.AttemptNo == token && claim.Attempt.FencingToken == token)
	must(db.Heartbeat(ctx, id, claim.Attempt.ID, token, 30*time.Second, os.Getenv("JOBLOOM_C30_LABEL")))
	job, err := db.Complete(ctx, id, claim.Attempt.ID, token, json.RawMessage(result))
	must(err)
	verify(job, id, at, jl.JobStatusCompleted)
}

func inspect(ctx context.Context, db store, id string, at time.Time) {
	j, err := db.GetJob(ctx, id)
	must(err)
	verify(j, id, at, jl.JobStatusCompleted)
	check(equals(j.Result, result))
	repeated, err := db.Enqueue(ctx, input(at))
	must(err)
	check(repeated.Deduplicated && repeated.Job.ID == id)
	list, err := db.ListAttempts(ctx, id, jl.Page{})
	must(err)
	check(len(list) == 1 && list[0].AttemptNo == token && list[0].Status == jl.AttemptStatusCompleted && equals(list[0].Result, result))
	check(list[0].Phase == os.Getenv("JOBLOOM_C30_LABEL") && j.Phase == list[0].Phase)
	response := httptest.NewRecorder()
	jl.New(jl.WithBackend(db)).HTTPHandler().ServeHTTP(response, httptest.NewRequestWithContext(ctx, "GET", "/api/v1/jobs", nil))
	check(response.Code == 200)
	var page struct {
		Jobs []map[string]any `json:"jobs"`
	}
	must(json.Unmarshal(response.Body.Bytes(), &page))
	check(len(page.Jobs) == 1 && page.Jobs[0]["id"] == id && page.Jobs[0]["fencing_token"] == strconv.FormatInt(token, 10))
	check(page.Jobs[0]["phase"] == nil)
	for _, k := range []string{"trace_parent", "submission_id", "payload_json", "result_json"} {
		_, present := page.Jobs[0][k]
		check(!present)
	}
}

func value[T any](v T, err error) T {
	must(err)
	return v
}

// Control and claim phases deliberately use separate processes. No client
// clock, local semaphore or cached selection can satisfy a peer's assertions.
func governance(ctx context.Context, db store, phase string) any {
	q := os.Getenv("JOBLOOM_M8_LANE")
	check(q == "east" || q == "west")
	key := q + "-A"
	gates := []string{q + "-omit", q + "-zero", q + "-drop"}
	claim := func(queue string) []jl.ClaimedJob {
		return value(db.Claim(ctx, jl.ClaimRequest{Queue: queue, WorkerID: "go", Limit: 1, AcceptedJobTypes: []string{"fetch"}}))
	}
	capacity := func(key string, n int) {
		value(db.SetResourceLimit(ctx, jl.ResourceLimit{ResourceKey: key, MaxConcurrency: &n}))
	}
	pace := func(key string, interval time.Duration) {
		value(db.SetResourceLimit(ctx, jl.ResourceLimit{ResourceKey: key, MinInterval: &interval}))
	}
	switch phase {
	case "m8-race":
		rows := value(db.Claim(ctx, jl.ClaimRequest{Queue: q + "-race", WorkerID: "go", Limit: 2, LeaseDuration: time.Minute}))
		keys := make([]string, len(rows))
		for i, row := range rows {
			keys[i] = row.Job.ConcurrencyKey
		}
		return map[string]any{"keys": keys}
	case "m8-register":
		value(db.UpsertWorker(ctx, jl.WorkerRegistration{WorkerID: q, Queues: []string{q}, Concurrency: 2, TTL: time.Minute}))
		return map[string]bool{"ok": true}
	case "m8-clean":
		guard := value(db.TryAcquire(ctx, jl.MaintenanceLock, "go", 30*time.Second))
		check(guard != nil)
		removed := value(db.CleanupGuarded(ctx, jl.RetentionPolicy{Workers: time.Millisecond}, *guard))
		check(value(db.Release(ctx, *guard)))
		return map[string]any{"generation": strconv.FormatInt(guard.Generation, 10), "removed": removed.Workers}
	case "m8-set":
		value(db.PauseQueue(ctx, q))
		value(db.PauseJobType(ctx, q, "fetch"))
		value(db.PauseQueue(ctx, q+"-idle"))
		for _, gate := range gates {
			pace(gate, time.Minute)
		}
		capacity(key, 1)
		j := claim(q + "-429")[0]
		until := value(db.CooldownResource(ctx, key, time.Minute))
		retry := until.Add(time.Minute)
		value(db.FailOrRetry(ctx, j.Job.ID, j.Attempt.ID, j.Job.FencingToken, "upstream_429", "429", &retry))
		return map[string]int64{"until": until.UnixMilli()}
	case "m8-reset":
		check(len(value(db.RescueExpiredLeases(ctx))) == 1 && value(db.ExpireJobs(ctx, 2)) == 2)
		capacity(key, 2)
		capacity(gates[0], 2)
		pace(gates[1], 0)
		check(value(db.DeleteResourceLimit(ctx, gates[2])))
		capacity(gates[2], 2)
		req := jl.ReplayRequest{MaxPerSecond: 100}
		must(json.Unmarshal([]byte(os.Getenv("JOBLOOM_M8_TARGETS")), &req.Targets))
		results := value(db.ReplayDeadJobs(ctx, req))
		check(len(results) == 3 && jl.IsCode(results[0].Err, "invalid_state_transition") &&
			results[1].Err == nil && jl.IsCode(results[2].Err, "already_exists"))
		for i, result := range results {
			check(result.ID == req.Targets[i].ID)
		}
		return map[string]bool{"ok": true}
	}

	finish := phase == "m8-finish"
	check(finish || phase == "m8-claim")
	until := value(strconv.ParseInt(os.Getenv("JOBLOOM_M8_UNTIL"), 10, 64))
	check(value(db.CooldownResource(ctx, key, time.Millisecond)).UnixMilli() == until)
	for _, gate := range gates {
		j := claim(gate)[0]
		value(db.Complete(ctx, j.Job.ID, j.Attempt.ID, j.Job.FencingToken, nil))
		check(len(claim(gate)) == 0)
	}
	queues := []string{q}
	if !finish {
		check(len(claim(q)) == 0)
		value(db.ResumeQueue(ctx, q))
		check(len(claim(q)) == 0)
		value(db.ResumeJobType(ctx, q, "fetch"))
		queues = append(queues, q+"-run")
	}
	var calls []int
	bound := value(strconv.Atoi(os.Getenv("JOBLOOM_M8_BOUND")))
	for _, queue := range queues {
		var rows []jl.ClaimedJob
		for i := 1; i <= bound; i++ {
			rows = claim(queue)
			if len(rows) > 0 {
				calls = append(calls, i)
				break
			}
		}
		check(len(rows) == 1)
		j := rows[0]
		check(j.Job.ConcurrencyKey == "B" && j.Job.Attempts == 1)
		if finish || queue != q {
			value(db.Complete(ctx, j.Job.ID, j.Attempt.ID, j.Job.FencingToken, nil))
		} else {
			value(db.FailOrRetry(ctx, j.Job.ID, j.Attempt.ID, j.Job.FencingToken, "busy", "busy", nil))
		}
	}
	out := map[string]any{"calls": calls}
	if !finish {
		check(len(claim(q+"-timeout")) == 1)
		dead := map[string]jl.ReplayTarget{}
		for _, j := range value(db.PreviewDeadJobs(ctx, jl.DeadJobFilter{Queue: q})) {
			dead[j.JobType] = jl.ReplayTarget{ID: j.ID, FencingToken: j.FencingToken}
		}
		out["dead"] = dead
	}
	return out
}

// Give two foreign schedulers a tied, entirely ineligible first page.
// Go uses the explicit store API to fix identical instants across all rows.
func seedDispatch(ctx context.Context, db store) any {
	future := value(db.Now(ctx)).Add(time.Hour)
	for i := 0; i < 4096; i++ {
		value(db.UpsertSchedule(ctx, jl.Every(fmt.Sprintf("future%04d", i), time.Hour), &future))
	}
	due := value(db.Now(ctx)).Add(1200 * time.Millisecond)
	for _, id := range []string{"s0064", "s0065"} {
		value(db.(jl.DispatchStore).DeclareSchedule(ctx, jl.ScheduleDeclaration{
			Definition: jl.Every(id, time.Hour),
			Target:     jl.DispatchTarget{Queue: "bulk", JobType: "fetch", Payload: json.RawMessage(`{"page":1}`)},
		}, due))
	}
	for i := 0; i < 64; i++ {
		value(db.UpsertSchedule(ctx, jl.Every(fmt.Sprintf("s%04d", i), time.Hour), &due))
	}
	return map[string]int64{"due": due.UnixMilli()}
}

// No business handler. The observation only stops this isolated scheduler;
// the peer must discover and validate the actual receipt independently.
func produceDispatch(ctx context.Context, db store) any {
	policy := func(_ context.Context, a jl.DispatchAuthorization) error {
		switch a.Action {
		case jl.DispatchRunFinish:
			if a.Target.JobType == "summarize" && a.Target.Queue == "reports" {
				return nil
			}
		case jl.DispatchDeclare, jl.DispatchAutomatic:
			if a.ScheduleID == "digest" && a.Target.JobType == "fetch" && a.Target.Queue == "bulk" {
				return nil
			}
		}
		return jl.ErrForbidden
	}
	app := jl.New(jl.WithBackend(db), jl.WithDispatchPolicy("interop", policy),
		jl.WithRuntime(jl.RuntimeOptions{SchedulerOnly: true, SchedulerInterval: 50 * time.Millisecond}))
	def := value(app.DeclareSchedule(ctx, jl.ScheduleDeclaration{
		Definition: jl.Every("digest", time.Second),
		Target:     jl.DispatchTarget{Queue: "bulk", JobType: "fetch", Payload: json.RawMessage(`{"page":1}`)},
	}))
	run := value(app.SubmitRun(ctx, jl.SubmitRunRequest{
		TaskType: "fetch", Items: []jl.SubmitRunItem{{ItemKey: "x"}},
		OnFinish: &jl.RunFinishPolicy{Target: jl.DispatchTarget{
			Queue: "reports", JobType: "summarize", Payload: json.RawMessage(`{"format":"brief"}`),
		}},
	}))
	active, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- app.Start(active) }()
	for {
		select {
		case <-done:
			panic("scheduler stopped before admission")
		case event := <-app.Observe():
			if event.Kind == jl.ObservedSchedule {
				stop()
				must(<-done)
				check(event.ScheduleStatus == jl.ScheduleRunCompleted)
				return map[string]any{"run": run.ID, "due": def.Schedule.NextRunAt.UnixMilli()}
			}
		}
	}
}

func dispatch(ctx context.Context, db store, phase string) any {
	if phase == "m9-produce" {
		return produceDispatch(ctx, db)
	}
	app := jl.New(jl.WithBackend(db))
	runID := os.Getenv("JOBLOOM_M9_RUN")
	receipts := value(app.ListScheduleDeliveries(ctx, "digest", jl.Page{}))
	check(len(receipts) == 1)
	receipt := receipts[0]
	member := func() jl.ClaimedJob {
		rows := value(db.Claim(ctx, jl.ClaimRequest{WorkerID: "go", Queue: "default", Limit: 1, AcceptedJobTypes: []string{"fetch"}}))
		check(len(rows) == 1 && rows[0].Job.RunID == runID)
		return rows[0]
	}
	if phase == "m9-consume" {
		check(receipt.JobStatus == jl.JobStatusPending)
		job := value(db.GetJob(ctx, receipt.JobID))
		var input map[string]int
		must(json.Unmarshal(job.Payload, &input))
		check(input["page"] == 1 && job.MaxAttempts == 3 && job.RunID == "")
		must(app.RegisterJob("fetch", func(context.Context, *jl.Job) error { return jl.RetryAfter(time.Millisecond, fmt.Errorf("busy")) }))
		for _, status := range []jl.JobStatus{jl.JobStatusRetryWait, jl.JobStatusRetryWait, jl.JobStatusDead} {
			for value(db.Now(ctx)).Before(job.RunAt) {
				time.Sleep(time.Millisecond)
			}
			check(value(app.RunOnce(ctx, "bulk", 1)) == 1)
			job = value(db.GetJob(ctx, job.ID))
			check(job.Status == status)
		}
		j := member()
		value(db.FailOrRetry(ctx, j.Job.ID, j.Attempt.ID, j.Job.FencingToken, "busy", "busy", nil))
		check(value(db.GetRun(ctx, runID)).Status == jl.RunStatusFailed)
		return map[string]string{"member": j.Job.ID}
	}
	if phase == "m9-reopen" {
		id := os.Getenv("JOBLOOM_M9_MEMBER")
		value(db.RetryDeadJob(ctx, id))
		check(value(db.GetRun(ctx, runID)).Status == jl.RunStatusRunning)
		j := member()
		check(j.Job.ID == id && j.Job.FencingToken == 2)
		value(db.Complete(ctx, j.Job.ID, j.Attempt.ID, j.Job.FencingToken, nil))
	} else {
		check(phase == "m9-observe")
	}
	rows := value(app.ListRunFinishes(ctx, runID)).Finishes
	check(len(rows) == 2 && receipt.JobStatus == jl.JobStatusDead)
	ids := []string{}
	for i, row := range rows {
		j := value(db.GetJob(ctx, row.JobID))
		var body struct {
			Input struct{ Format string }
			Run   struct {
				Generation string `json:"terminal_generation"`
			}
		}
		must(json.Unmarshal(j.Payload, &body))
		check(j.RunID == "" && body.Input.Format == "brief" && row.TerminalGeneration == int64(2-i) &&
			body.Run.Generation == strconv.Itoa(2-i))
		ids = append(ids, j.ID)
	}
	return map[string]any{"delivery": receipt.ID, "job": receipt.JobID, "finishes": ids}
}

func checkpoints(ctx context.Context, db store, phase string) any {
	var fixture struct {
		First  string         `json:"first_key"`
		Second string         `json:"second_key"`
		Value  map[string]any `json:"value"`
	}
	must(json.Unmarshal([]byte(os.Getenv("JOBLOOM_M10")), &fixture))
	loom := jl.New(jl.WithBackend(db), jl.WithLeaseDuration(time.Second))
	var calls []int
	must(loom.RegisterJob("checkpoint", func(handler context.Context, job *jl.Job) error {
		saved, err := jl.Step(handler, fixture.First, func(context.Context) (map[string]any, error) {
			calls = append(calls, 1)
			return fixture.Value, nil
		}, "parse")
		must(err)
		check(reflect.DeepEqual(saved, fixture.Value))
		if phase == "m10-save" {
			// Only the step is durable. Do not settle the Job or drain the runtime.
			must(json.NewEncoder(os.Stdout).Encode(map[string]any{"id": job.ID, "calls": calls}))
			os.Exit(0)
		}
		ok, err := jl.Step(handler, fixture.Second, func(context.Context) (bool, error) {
			calls = append(calls, 2)
			return true, nil
		}, "save")
		must(err)
		check(ok)
		return nil
	}))
	id := os.Getenv("JOBLOOM_M10_ID")
	if phase == "m10-save" {
		value(loom.Enqueue(ctx, "checkpoint", nil))
	} else {
		check(phase == "m10-resume")
		old := value(db.GetJob(ctx, id))
		check(old.Status == jl.JobStatusRunning)
		for value(db.Now(ctx)).Before(*old.LockedUntil) {
			time.Sleep(25 * time.Millisecond)
		}
		check(reflect.DeepEqual(value(db.RescueExpiredLeases(ctx)), []string{id}))
	}
	check(value(loom.RunOnce(ctx, "default", 1)) == 1 && phase == "m10-resume")
	check(value(db.GetJob(ctx, id)).Status == jl.JobStatusCompleted)
	return map[string]any{"id": id, "calls": calls}
}

func main() {
	check(os.Getenv("JOBLOOM_TEST_EPHEMERAL") == "1" && len(os.Args) == 2)
	ns := os.Getenv("JOBLOOM_C30_NS")
	check(regexp.MustCompile(`^c30_[a-f0-9]{16}$`).MatchString(ns))
	phase := os.Args[1]
	budget := 12 * time.Second
	if phase == "m9-seed" {
		budget = 75 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	db := open(ctx, jl.BackendMode(os.Getenv("JOBLOOM_C30_BACKEND")), ns, phase == "produce" || phase == "m9-produce" || phase == "m9-seed" || phase == "m10-save")
	defer db.Close()
	if strings.HasPrefix(phase, "m10-") {
		must(json.NewEncoder(os.Stdout).Encode(checkpoints(ctx, db, phase)))
		return
	}
	if phase == "m9-seed" {
		must(json.NewEncoder(os.Stdout).Encode(seedDispatch(ctx, db)))
		return
	}
	if strings.HasPrefix(phase, "m9-") {
		must(json.NewEncoder(os.Stdout).Encode(dispatch(ctx, db, phase)))
		return
	}
	if strings.HasPrefix(phase, "m8-") {
		must(json.NewEncoder(os.Stdout).Encode(governance(ctx, db, phase)))
		return
	}
	if phase == "produce" {
		now, err := db.Now(ctx)
		must(err)
		out, err := db.Enqueue(ctx, input(now.Add(2*time.Second)))
		must(err)
		check(!out.Deduplicated && out.Job.RunAt.Equal(now.Add(2*time.Second)))
		must(json.NewEncoder(os.Stdout).Encode(map[string]any{"id": out.Job.ID, "at": out.Job.RunAt.UnixMilli()}))
		return
	}
	id := os.Getenv("JOBLOOM_C30_ID")
	ms, err := strconv.ParseInt(os.Getenv("JOBLOOM_C30_AT"), 10, 64)
	must(err)
	at := time.UnixMilli(ms).UTC()
	switch phase {
	case "seed":
		seed(ctx, db, ns, id)
	case "consume":
		consume(ctx, db, id, at)
	case "inspect":
		inspect(ctx, db, id, at)
	default:
		panic("unknown phase")
	}
	fmt.Println(`{"ok":true}`)
}
