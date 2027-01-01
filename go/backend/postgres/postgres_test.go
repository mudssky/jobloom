package postgres

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/claimstats"
	"github.com/mudssky/jobloom/go/internal/conformance"
)

func TestConfiguration(t *testing.T) {
	ctx := t.Context()
	cfg := Config{DSN: "invalid-test-dsn"}
	body, err := json.Marshal(cfg)
	if err != nil || strings.Contains(fmt.Sprintf("%v %+v %#v %s", cfg, cfg, cfg, body), cfg.DSN) {
		t.Fatal("diagnostics must not contain the DSN")
	}
	for _, bad := range []Config{
		{}, cfg,
		{DSN: "unused", ReadOnly: true, AutoMigrate: true},
		{DSN: "unused", ReadOnly: true, EnableListenNotify: true},
		{DSN: "unused", Naming: jl.DatabaseNamingConfig{Schema: "unquoted.name"}},
	} {
		if _, err := Open(ctx, bad); err != jl.ErrInvalidArgument {
			t.Fatal("invalid configuration did not fail safely")
		}
	}
	if _, err := UpgradeSQL(jl.DatabaseNamingConfig{TablePrefix: "bad;"}); err != jl.ErrInvalidArgument {
		t.Fatal("invalid table prefix accepted")
	}
}

// Every test creates an exclusively owned random schema, even when running
// multiple test processes against the same disposable PostgreSQL instance.
func namespace(t *testing.T) (Config, *pgx.Conn) {
	t.Helper()
	dsn := os.Getenv("JOBLOOM_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set JOBLOOM_TEST_PG_DSN to enable PostgreSQL integration tests")
	}
	c, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal("cannot connect to test database")
	}
	name := "jt_" + strings.ToLower(rand.Text())
	schema := pgx.Identifier{name}.Sanitize()
	if _, err := c.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		closeSession(c)
		t.Fatal("cannot create isolated schema")
	}
	t.Cleanup(func() {
		defer closeSession(c)
		ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := c.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error("cannot remove test schema")
		}
	})
	return Config{DSN: dsn, Naming: jl.DatabaseNamingConfig{Schema: name, TablePrefix: "q_"}, AutoMigrate: true}, c
}

func openTest(t *testing.T, cfg Config) *Backend {
	t.Helper()
	b, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func fixture(t *testing.T) conformance.Fixture {
	t.Helper()
	cfg, c := namespace(t)
	a := openTest(t, cfg)
	cfg.AutoMigrate = false
	seed := conformance.SQLDispatchSeed(cfg.Naming, jl.BackendModePostgres, func(stmt string, args ...any) {
		if _, err := c.Exec(t.Context(), stmt, args...); err != nil {
			t.Fatal("cannot seed dispatch case", err)
		}
	}, func(d claimstats.Due) {
		name, _ := cfg.Naming.Table(jl.BackendModePostgres, "schedules")
		explain := func(args []any) string {
			t.Helper()
			if _, err := c.Exec(t.Context(), "ANALYZE "+name); err != nil {
				t.Fatal("cannot analyze test inventory")
			}
			rows, err := c.Query(t.Context(), "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) "+d.Statement, args...)
			if err != nil {
				t.Fatal("cannot explain due query", err)
			}
			defer rows.Close()
			var plan string
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					t.Fatal(err)
				}
				plan += line
			}
			if rows.Err() != nil || !strings.Contains(plan, "Index Scan") || !strings.Contains(plan, "schedules_seek") || !strings.Contains(plan, "ROW(") {
				t.Fatal("sequential due scan", plan)
			}
			return plan
		}
		sparse := explain(d.Args)
		if !strings.Contains(sparse, "actual rows=2 loops=1") {
			t.Fatal("wrong sparse page", sparse)
		}
		t.Log("sparse due plan:", sparse)
		// On a sparse page the planner may prefer a smaller time-only
		// index. Also verify a deep seek over one large tied backlog.
		if _, err := c.Exec(t.Context(), "BEGIN"); err != nil {
			t.Fatal(err)
		}
		defer c.Exec(t.Context(), "ROLLBACK")
		if _, err := c.Exec(t.Context(), "UPDATE "+name+" SET next_run_at=$1", d.Args[1]); err != nil {
			t.Fatal(err)
		}
		deep := append([]any(nil), d.Args...)
		deep[2] = "s0062"
		plan := explain(deep)
		if !strings.Contains(plan, "actual rows=3 loops=1") || strings.Contains(plan, "Sort ") {
			t.Fatal("missing PostgreSQL ordered due seek", plan)
		}
		t.Log("tied backlog deep plan:", plan)
	})
	return conformance.Fixture{Store: a, Peer: openTest(t, cfg), DispatchSeed: seed, StepCount: func(id string) int {
		name, _ := cfg.Naming.Table(jl.BackendModePostgres, "job_steps")
		var n int
		if err := c.QueryRow(t.Context(), "SELECT count(*) FROM "+name+" WHERE job_id=$1", id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}, SeedToken: func(id string, token int64) {
		jobs, _ := cfg.Naming.Table(jl.BackendModePostgres, "jobs")
		tag, err := c.Exec(t.Context(), "UPDATE "+jobs+" SET fencing_token=$1 WHERE status='pending' AND id=$2", token, id)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatal("could not seed pending token")
		}
	}}
}

func TestPostgres(t *testing.T) {
	conformance.RunBackendConformance(t, fixture)
	conformance.RunRuntimeConformance(t, fixture)
	conformance.RunStorageChecks(t, fixture)
	conformance.RunHTTPConformance(t, fixture)
}

func TestLeaderDisconnectC24(t *testing.T) {
	f := fixture(t)
	a, peer := f.Store.(*Backend), f.Peer.(*Backend)
	conformance.RunLeaderDisconnect(t, f, func(g jl.LeaderGuard) {
		s := a.lockTerm(g)
		if s == nil {
			t.Fatal("missing dedicated leader session")
		}
		defer s.mu.Unlock()
		// Only target the session we just opened for this acquisition.
		pid := s.conn.PgConn().PID()
		var killed bool
		err := peer.Pool().QueryRow(t.Context(), "SELECT pg_terminate_backend($1)", pid).Scan(&killed)
		if err != nil || !killed {
			t.Fatal("could not disconnect the lock session")
		}
	}, func() {
		// The old session may not reconnect; ordinary pool traffic must work.
		if _, err := a.Now(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func oneConnection(t *testing.T, dsn string) string {
	t.Helper()
	if !strings.HasPrefix(dsn, "postgresql://") && !strings.HasPrefix(dsn, "postgres://") {
		return dsn + " pool_max_conns=1"
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal("expected PostgreSQL connection URL")
	}
	v := u.Query()
	v.Set("pool_max_conns", "1")
	u.RawQuery = v.Encode()
	return u.String()
}

func TestPollingConfigWriterNotifiesListeners(t *testing.T) {
	cfg, _ := namespace(t)
	writer := openTest(t, cfg)
	cfg.EnableListenNotify = true
	listener := openTest(t, cfg)
	wait := func() {
		t.Helper()
		select {
		case <-listener.Wakeups():
		case <-time.After(2 * time.Second):
			t.Fatal("configuration commit did not notify a listening peer")
		}
	}
	req := jl.UpsertConfigRequest{ScopeType: jl.ConfigScopeGlobal, Config: json.RawMessage(`{"draining":true}`)}
	if _, err := writer.UpsertConfig(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	wait()
	if ok, err := writer.DeleteConfig(t.Context(), jl.ConfigScopeGlobal, "default", "runtime"); !ok || err != nil {
		t.Fatalf("delete: %v, %v", ok, err)
	}
	wait()
}

func TestEnqueueInTxAndWakeups(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	cfg, _ := namespace(t)
	cfg.DSN = oneConnection(t, cfg.DSN)
	cfg.EnableListenNotify = true
	b := openTest(t, cfg)
	cfg.EnableListenNotify = false
	peer := openTest(t, cfg)
	if peer.Wakeups() != nil || b.Pool().Config().MaxConns != 1 {
		t.Fatal("unexpected notification or pool configuration")
	}
	g, err := b.TryAcquire(ctx, "scheduler", "one", time.Minute)
	if err != nil || g == nil {
		t.Fatal("LISTEN and leadership must not consume the query pool")
	}
	if _, err := b.EnqueueInTx(ctx, nil, jl.EnqueueRequest{}); err != jl.ErrInvalidArgument {
		t.Fatal("accepted nil transaction")
	}
	for _, commit := range []bool{false, true} {
		tx, err := b.Pool().Begin(ctx)
		if err != nil {
			t.Fatal("begin failed")
		}
		defer tx.Rollback(context.Background())
		job, err := b.EnqueueInTx(ctx, tx, jl.EnqueueRequest{JobType: "fetch", SubmissionID: "host"})
		if err != nil || job.Deduplicated {
			t.Fatal("host submission failed or rollback did not remove its receipt")
		}
		if _, err := peer.GetJob(ctx, job.Job.ID); !errors.Is(err, jl.ErrNotFound) {
			t.Fatal("uncommitted job visible")
		}
		if !commit {
			if err = tx.Rollback(ctx); err != nil {
				t.Fatal("host rollback failed")
			}
			if _, err := peer.GetJob(ctx, job.Job.ID); !errors.Is(err, jl.ErrNotFound) {
				t.Fatal("rolled back job visible")
			}
			continue
		}
		select {
		case <-b.Wakeups():
			t.Fatal("notification escaped before commit")
		case <-time.After(150 * time.Millisecond):
		}
		if err = tx.Commit(ctx); err != nil {
			t.Fatal("host commit failed")
		}
		select {
		case <-b.Wakeups():
		case <-ctx.Done():
			t.Fatal("committed enqueue did not wake the listener")
		}
		if _, err = peer.GetJob(ctx, job.Job.ID); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := b.Release(ctx, *g); err != nil || !ok {
		t.Fatal("host transaction starved leader session")
	}
}

func TestSkipLockedAcrossClaimWindows(t *testing.T) {
	cfg, c := namespace(t)
	b := openTest(t, cfg)
	reqs := make([]jl.EnqueueRequest, 66)
	for i := range reqs {
		reqs[i] = jl.EnqueueRequest{JobType: "fetch", Priority: jl.PriorityUrgent}
	}
	reqs[65].Priority = jl.PriorityNormal
	rows, err := b.EnqueueBatch(t.Context(), reqs)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := c.Begin(t.Context())
	if err != nil {
		t.Fatal("begin failed")
	}
	defer tx.Rollback(context.Background())
	jobs, _ := cfg.Naming.Table(jl.BackendModePostgres, "jobs")
	tag, err := tx.Exec(t.Context(), "SELECT id FROM "+jobs+" WHERE priority > 0 FOR UPDATE")
	if err != nil || tag.RowsAffected() != 65 {
		t.Fatal("failed to lock the leading priority range")
	}
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	claims, err := b.Claim(ctx, jl.ClaimRequest{WorkerID: "other"})
	if err != nil || len(claims) != 1 || claims[0].Job.ID != rows[65].ID {
		t.Fatalf("locked page blocked later work: %v", err)
	}
}

func TestReadOnly(t *testing.T) {
	cfg, c := namespace(t)
	ctx := t.Context()
	view := cfg
	view.ReadOnly, view.AutoMigrate = true, false
	if _, err := Open(ctx, view); !errors.Is(err, jl.ErrInvalidTransition) {
		t.Fatal("viewer initialized an empty namespace")
	}
	app := openTest(t, cfg)
	out, err := app.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch"})
	if err != nil {
		t.Fatal(err)
	}
	b := openTest(t, view)
	if _, err := b.Cleanup(ctx, jl.RetentionPolicy{Jobs: time.Millisecond}); !errors.Is(err, jl.ErrForbidden) {
		t.Fatal("read-only cleanup allowed")
	}
	if _, err = b.GetJob(ctx, out.Job.ID); err != nil {
		t.Fatal(err)
	}
	jobs, _ := cfg.Naming.Table(jl.BackendModePostgres, "jobs")
	_, err = b.Pool().Exec(ctx, "DELETE FROM "+jobs+" WHERE false")
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "25006" {
		t.Fatal("viewer did not enforce a read-only connection")
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal("begin failed")
	}
	defer tx.Rollback(context.Background())
	req := jl.EnqueueRequest{JobType: "forbidden"}
	if _, err = b.EnqueueInTx(ctx, tx, req); err != jl.ErrForbidden {
		t.Fatal("borrowed transaction bypassed read-only mode")
	}
	if _, err = b.Enqueue(ctx, req); err != jl.ErrForbidden {
		t.Fatal("viewer accepted an enqueue")
	}
	if _, err = b.TryAcquire(ctx, "scheduler", "reader", time.Minute); err != jl.ErrForbidden {
		t.Fatal("viewer acquired an advisory lock")
	}
}

func TestCancellationAtTokenCeiling(t *testing.T) {
	cfg, c := namespace(t)
	b := openTest(t, cfg)
	jobs, _ := cfg.Naming.Table(jl.BackendModePostgres, "jobs")
	conformance.RunTokenBoundary(t, b, func(id string, token int64) {
		tag, err := c.Exec(t.Context(), "UPDATE "+jobs+" SET fencing_token=$1 WHERE id=$2", token, id)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatal("failed to seed test token")
		}
	})
}

func TestCleanupSkipsLockedRowsAndWholeGroups(t *testing.T) {
	cfg, c := namespace(t)
	b := openTest(t, cfg)
	ctx := t.Context()
	var groups, standalone []string
	for range 2 {
		r, err := b.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "work", Items: []jl.SubmitRunItem{{}, {}}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = b.CancelRun(ctx, r.ID); err != nil {
			t.Fatal(err)
		}
		out, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "work"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = b.CancelJob(ctx, out.Job.ID); err != nil {
			t.Fatal(err)
		}
		groups = append(groups, r.ID)
		standalone = append(standalone, out.Job.ID)
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal("lock fixture")
	}
	defer tx.Rollback(context.Background())
	jobs, _ := cfg.Naming.Table(jl.BackendModePostgres, "jobs")
	runs, _ := cfg.Naming.Table(jl.BackendModePostgres, "runs")
	for sql, id := range map[string]string{
		"SELECT id FROM " + runs + " WHERE id=$1 FOR UPDATE":             groups[0],
		"SELECT id FROM " + jobs + " WHERE run_id=$1 LIMIT 1 FOR UPDATE": groups[1],
		"SELECT id FROM " + jobs + " WHERE id=$1 FOR UPDATE":             standalone[0],
	} {
		tag, err := tx.Exec(ctx, sql, id)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatal("fixture did not lock one row")
		}
	}
	time.Sleep(3 * time.Millisecond)
	bounded, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	p := jl.RetentionPolicy{Jobs: time.Millisecond}
	report, err := b.Cleanup(bounded, p)
	if err != nil || report != (jl.CleanupReport{Jobs: 1}) {
		t.Fatal("cleanup blocked or split group", report, err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal("unlock fixture")
	}
	report, err = b.Cleanup(ctx, p)
	if err != nil || report != (jl.CleanupReport{Jobs: 5, Runs: 2}) {
		t.Fatal("lost protected groups", report, err)
	}
}

func TestListenerReconnect(t *testing.T) {
	cfg, c := namespace(t)
	cfg.EnableListenNotify = true
	b := openTest(t, cfg)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	// Terminate exactly the dedicated listener in this isolated namespace.
	var killed bool
	if err := c.QueryRow(ctx, "SELECT pg_terminate_backend($1)", int32(b.listener.pid.Load())).Scan(&killed); err != nil || !killed {
		t.Fatal("could not drop listener")
	}
	for {
		select {
		case <-b.Wakeups():
			return
		case <-ctx.Done():
			t.Fatal("listener did not recover from disconnect")
		case <-time.After(30 * time.Millisecond):
			if _, err := c.Exec(ctx, "SELECT pg_notify($1,'')", b.Channel()); err != nil {
				t.Fatal("could not notify recovered listener")
			}
		}
	}
}
