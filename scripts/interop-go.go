// Go half of the C30 fixture, built only by scripts/check-interop.py.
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

func main() {
	check(os.Getenv("JOBLOOM_TEST_EPHEMERAL") == "1" && len(os.Args) == 2)
	ns := os.Getenv("JOBLOOM_C30_NS")
	check(regexp.MustCompile(`^c30_[a-f0-9]{16}$`).MatchString(ns))
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	phase := os.Args[1]
	db := open(ctx, jl.BackendMode(os.Getenv("JOBLOOM_C30_BACKEND")), ns, phase == "produce")
	defer db.Close()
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
