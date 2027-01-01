package postgres

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
	"github.com/mudssky/jobloom/go/internal/contracts"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

func pgEventually(t *testing.T, what string, ready func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for !ready() {
		if time.Now().After(end) {
			t.Fatal(what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func searchPath(t *testing.T, cfg Config) Config {
	t.Helper()
	u, err := url.Parse(cfg.DSN)
	if err != nil {
		t.Fatal("invalid test endpoint")
	}
	params := u.Query()
	params.Set("search_path", cfg.Naming.Schema)
	u.RawQuery = params.Encode()
	cfg.DSN = u.String()
	cfg.Naming.Schema = ""
	return cfg
}

func pgSessionPID(t *testing.T, b *Backend) int32 {
	t.Helper()
	var pid int32
	if b.Pool().QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&pid) != nil {
		t.Fatal("cannot identify test session")
	}
	return pid
}

func TestC53PostgresReverseKeyOrder(t *testing.T) {
	cfg, control := namespace(t)
	cfg.DSN = oneConnection(t, cfg.DSN)
	a := openTest(t, cfg)
	cfg.AutoMigrate = false
	b := openTest(t, searchPath(t, cfg))
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	for _, key := range []string{"A", "B"} {
		n := 1
		if _, err := a.SetResourceLimit(ctx, jl.ResourceLimit{ResourceKey: key, MaxConcurrency: &n}); err != nil {
			t.Fatal(err)
		}
	}
	_, err := a.EnqueueBatch(ctx, []jl.EnqueueRequest{
		{Queue: "left", JobType: "fetch", Priority: 10, ConcurrencyKey: "A"},
		{Queue: "left", JobType: "fetch", ConcurrencyKey: "B"},
		{Queue: "right", JobType: "fetch", Priority: 10, ConcurrencyKey: "B"},
		{Queue: "right", JobType: "fetch", ConcurrencyKey: "A"},
	})
	if err != nil {
		t.Fatal(err)
	}
	pidA, pidB := pgSessionPID(t, a), pgSessionPID(t, b)
	if pidA == pidB {
		t.Fatal("shared claim connection")
	}
	limits, _ := cfg.Naming.Table(jl.BackendModePostgres, "resource_limits")
	tx, err := control.Begin(ctx)
	if err != nil {
		t.Fatal("cannot begin discovery barrier")
	}
	defer tx.Rollback(context.Background())
	// Hold only A in the coordinator. Both transactions must finish
	// discovery and wait on A before either can reserve a Job. If B had
	// been acquired first on the right, the barrier would expose that.
	if _, err = tx.Exec(ctx, "SELECT 1 FROM "+limits+" WHERE resource_key='A' FOR UPDATE"); err != nil {
		t.Fatal("cannot install discovery barrier")
	}
	type result struct {
		rows []jl.ClaimedJob
		err  error
	}
	out := make(chan result, 2)
	claim := func(b *Backend, queue string) {
		rows, err := b.Claim(ctx, jl.ClaimRequest{Queue: queue, WorkerID: queue, Limit: 2, LeaseDuration: time.Minute})
		out <- result{rows, err}
	}
	go claim(a, "left")
	go claim(b, "right")
	pgEventually(t, "both claimants did not reach the resource barrier", func() bool {
		var count int
		// pg_locks is live even when statistics snapshots are cached.
		err := tx.QueryRow(ctx, "SELECT count(DISTINCT pid) FROM pg_locks WHERE pid IN ($1,$2) AND NOT granted", pidA, pidB).Scan(&count)
		return err == nil && count == 2
	})
	if _, err = tx.Exec(ctx, "SELECT 1 FROM "+limits+" WHERE resource_key='B' FOR UPDATE NOWAIT"); err != nil {
		t.Fatal("reverse contender acquired B before A")
	}
	if tx.Commit(ctx) != nil {
		t.Fatal("could not release discovery barrier")
	}
	var jobs []jl.ClaimedJob
	for range 2 {
		got := <-out
		if got.err != nil {
			t.Fatal(got.err)
		}
		jobs = append(jobs, got.rows...)
	}
	if len(jobs) != 2 || jobs[0].Job.ConcurrencyKey == jobs[1].Job.ConcurrencyKey || jobs[0].Job.Priority != 10 || jobs[1].Job.Priority != 0 {
		t.Fatal("overbooked key, missing reservation or wrong claim order")
	}
	for _, queue := range []string{"left", "right"} {
		claim(b, queue)
		if got := <-out; got.err != nil || len(got.rows) != 0 {
			t.Fatal("capacity was bypassed after a lock wait")
		}
	}
	attempts, _ := cfg.Naming.Table(jl.BackendModePostgres, "attempts")
	var n int
	if control.QueryRow(ctx, "SELECT count(*) FROM "+attempts).Scan(&n) != nil || n != 2 {
		t.Fatal("unexpected number of Attempts")
	}
}

func TestC41PostgresMissingRowGuards(t *testing.T) {
	for _, gate := range []string{"pause", "resource", "global", "queue"} {
		t.Run(gate, func(t *testing.T) {
			cfg, control := namespace(t)
			cfg.DSN = oneConnection(t, cfg.DSN)
			writer := openTest(t, cfg)
			cfg.AutoMigrate = false
			b := openTest(t, searchPath(t, cfg))
			ctx := t.Context()
			_, err := writer.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", Queue: "q", ConcurrencyKey: "A"})
			if err != nil {
				t.Fatal(err)
			}
			if gate == "global" || gate == "queue" {
				_, err = writer.Enqueue(ctx, jl.EnqueueRequest{JobType: "other", Queue: "q", Priority: 20})
				if err != nil {
					t.Fatal(err)
				}
				rows, err := writer.Claim(ctx, jl.ClaimRequest{Queue: "q", WorkerID: "held", LeaseDuration: time.Minute})
				if err != nil || len(rows) != 1 {
					t.Fatal("missing active Job for cap")
				}
			}
			table, key := "configs", gate+":q"
			switch gate {
			case "pause":
				table, key = "queue_pauses", "q"
			case "resource":
				table, key = "resource_limits", "A"
			case "global":
				key = "global:default"
			}
			name, _ := cfg.Naming.Table(jl.BackendModePostgres, table)
			tx, err := control.Begin(ctx)
			if err != nil {
				t.Fatal("missing row fixture unavailable")
			}
			defer tx.Rollback(context.Background())
			if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,to_regclass($2)::oid::bigint))", key, name); err != nil {
				t.Fatal("cannot install cross-schema guard")
			}
			pid := pgSessionPID(t, b)
			done := make(chan error, 1)
			go func() {
				rows, err := b.Claim(ctx, jl.ClaimRequest{Queue: "q", WorkerID: "consumer"})
				if len(rows) != 0 {
					err = jl.ErrInvalidTransition
				}
				done <- err
			}()
			pgEventually(t, "claim did not lock a missing gate", func() bool {
				var blocked bool
				return tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=$1 AND NOT granted)", pid).Scan(&blocked) == nil && blocked
			})
			switch gate {
			case "pause":
				_, err = tx.Exec(ctx, "INSERT INTO "+name+"(id,queue,paused_at) VALUES('pause','q',clock_timestamp())")
			case "resource":
				_, err = tx.Exec(ctx, "INSERT INTO "+name+"(resource_key,max_concurrency,cooldown_until) VALUES('A',1,clock_timestamp()+interval '1 minute')")
			default:
				id := "q"
				if gate == "global" {
					id = "default"
				}
				_, err = tx.Exec(ctx, "INSERT INTO "+name+`(scope_type,scope_id,namespace,config_json,revision) VALUES ($1,$2,'runtime','{"global_limit":1}',1)`, gate, id)
			}
			if err != nil || tx.Commit(ctx) != nil {
				t.Fatal("could not commit the first gate")
			}
			if err = <-done; err != nil {
				t.Fatal("claim ignored a newly committed gate", err)
			}
		})
	}
}

func TestC54PostgresListenerReuse(t *testing.T) {
	cfg, control := namespace(t)
	if os.Getenv("JOBLOOM_TEST_EPHEMERAL") != "1" {
		t.Fatal("listener login isolation requires scripts/test-services.sh")
	}
	ctx := t.Context()
	writer := openTest(t, cfg)
	alt := cfg
	alt.Naming.TablePrefix = "alt_"
	other := openTest(t, alt)
	cfg.AutoMigrate = false
	cfg.EnableListenNotify = true
	role := "listener_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{role}.Sanitize()
	schema := pgx.Identifier{cfg.Naming.Schema}.Sanitize()
	password := rand.Text()
	// A unique disposable role lets us suspend only this listener's
	// reconnects. Existing query-pool sessions remain available to poll.
	exec := func(stmt string) {
		t.Helper()
		if _, err := control.Exec(ctx, stmt); err != nil {
			t.Fatal("isolated listener role operation failed")
		}
	}
	exec("CREATE ROLE " + quoted + " LOGIN PASSWORD '" + password + "'")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, stmt := range []string{
			"REVOKE SELECT ON ALL TABLES IN SCHEMA " + schema + " FROM " + quoted,
			"REVOKE USAGE ON SCHEMA " + schema + " FROM " + quoted,
			"DROP ROLE " + quoted,
		} {
			if _, err := control.Exec(ctx, stmt); err != nil {
				t.Error("listener role cleanup failed")
			}
		}
	})
	exec("GRANT USAGE ON SCHEMA " + schema + " TO " + quoted)
	exec("GRANT SELECT ON ALL TABLES IN SCHEMA " + schema + " TO " + quoted)
	u, err := url.Parse(cfg.DSN)
	if err != nil {
		t.Fatal("invalid test server")
	}
	u.User = url.UserPassword(role, password)
	clientCfg := cfg
	clientCfg.DSN = oneConnection(t, u.String())
	a := openTest(t, clientCfg)
	b := openTest(t, searchPath(t, clientCfg))
	count := func(want int) {
		t.Helper()
		pgEventually(t, "unexpected number of LISTEN sessions", func() bool {
			var n int
			err := control.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
				AND query LIKE 'LISTEN %' AND (strpos(query,$1)>0 OR strpos(query,$2)>0)`, writer.Channel(), other.Channel()).Scan(&n)
			return err == nil && n == want
		})
	}
	count(1)
	if a.listener != b.listener || a.Wakeups() == b.Wakeups() || b.Channel() != writer.Channel() {
		t.Fatal("incompatible subscriber fanout")
	}
	otherPrincipal := openTest(t, cfg)
	alt2 := clientCfg
	alt2.Naming.TablePrefix = alt.Naming.TablePrefix
	otherNamespace := openTest(t, alt2)
	count(3)
	_ = otherNamespace.Close()
	_ = otherPrincipal.Close()
	count(1)
	tx, err := writer.Pool().Begin(ctx)
	if err != nil {
		t.Fatal("begin listener fixture")
	}
	out, err := writer.EnqueueInTx(ctx, tx, jl.EnqueueRequest{JobType: "fetch"})
	if err != nil || tx.Rollback(ctx) != nil {
		t.Fatal("rollback listener fixture")
	}
	if _, err = a.GetJob(ctx, out.Job.ID); !jl.IsCode(err, "not_found") {
		t.Fatal("rollback leaked work")
	}
	select {
	case <-a.Wakeups():
		t.Fatal("rollback woke A")
	case <-b.Wakeups():
		t.Fatal("rollback woke B")
	case <-time.After(100 * time.Millisecond):
	}
	exec("ALTER ROLE " + quoted + " NOLOGIN")
	pid := a.listener.pid.Load()
	var killed bool
	if control.QueryRow(ctx, "SELECT pg_terminate_backend($1)", int32(pid)).Scan(&killed) != nil || !killed {
		t.Fatal("cannot disconnect own listener")
	}
	pgEventually(t, "listener did not observe disconnect", func() bool { return a.listener.pid.Load() == 0 })
	out, err = writer.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = writer.UpsertConfig(ctx, jl.UpsertConfigRequest{ScopeType: jl.ConfigScopeGlobal, Config: json.RawMessage(`{"local_limit":2}`)})
	if err != nil {
		t.Fatal(err)
	}
	pending, err := b.ListJobs(ctx, jl.JobFilter{Status: jl.JobStatusPending})
	effective, configErr := jl.New(jl.WithBackend(b)).GetEffectiveConfig(ctx, "runtime", "", "", "")
	var dyn jl.RuntimeDynamicConfig
	if err != nil || len(pending) != 1 || pending[0].ID != out.Job.ID || configErr != nil || json.Unmarshal(effective.Config, &dyn) != nil ||
		dyn.LocalLimit == nil || *dyn.LocalLimit != 2 || b.listener.pid.Load() != 0 {
		t.Fatal("poll after missed enqueue/config notification failed")
	}
	exec("ALTER ROLE " + quoted + " LOGIN")
	wait := func(b *Backend) {
		t.Helper()
		select {
		case <-b.Wakeups():
		case <-time.After(4 * time.Second):
			t.Fatal("missing listener fanout")
		}
	}
	wait(a)
	wait(b)
	if b.listener.pid.Load() == 0 || b.listener.pid.Load() == pid {
		t.Fatal("listener did not resubscribe")
	}
	if _, err := writer.CancelJob(ctx, out.Job.ID); err != nil {
		t.Fatal(err)
	}
	for _, listener := range []*Backend{a, b} {
		wait(listener)
		j, err := listener.GetJob(ctx, out.Job.ID)
		if err != nil || j.Status != jl.JobStatusCancelled {
			t.Fatal("notification preceded commit")
		}
	}
	_ = a.Close()
	count(1)
	_ = b.Close()
	count(0)
}

func TestC56PostgresGovernanceCutover(t *testing.T) {
	cfg, control := namespace(t)
	ctx := t.Context()
	cfg.Naming.TablePrefix = "jobloom_"
	if _, err := control.Exec(ctx, "SET search_path TO "+pgx.Identifier{cfg.Naming.Schema}.Sanitize()); err != nil {
		t.Fatal("test schema unavailable")
	}
	for i, source := range []string{contracts.Postgres, contracts.Postgres0002, contracts.Postgres0003} {
		if _, err := control.Exec(ctx, source); err != nil {
			t.Fatal("cannot prepare previous layout")
		}
		hash := sha256.Sum256([]byte(source))
		if _, err := control.Exec(ctx, "INSERT INTO jobloom_schema_migrations(version,checksum,applied_at) VALUES($1,$2,clock_timestamp())", fmt.Sprintf("%04d", i+1), hex.EncodeToString(hash[:])); err != nil {
			t.Fatal("cannot prepare previous migration ledger")
		}
	}
	if _, err := control.Exec(ctx, `INSERT INTO jobloom_jobs(id,queue,job_type,status,submission_id,priority,payload_json,attempts,max_attempts,fencing_token,run_at,created_at,updated_at)
		VALUES('j','default','fetch','pending','kept',0,'{}',0,3,9007199254740993,now(),now(),now());
		INSERT INTO jobloom_resource_limits(resource_key,max_concurrency,next_allowed_at) VALUES('A',1,now()+interval '1 hour')`); err != nil {
		t.Fatal("cannot seed previous Job")
	}
	old := func() error {
		legacy, err := pgx.Connect(ctx, searchPath(t, cfg).DSN)
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		defer closeSession(legacy)
		rows, err := legacy.Query(ctx, "SELECT version,checksum FROM jobloom_schema_migrations ORDER BY version LIMIT 4")
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		defer rows.Close()
		return conformance.LegacyWriterCheck(rows, true)
	}
	conformance.RunSQLCutover(t, old, func(readOnly bool) (jl.Backend, error) {
		cfg.ReadOnly, cfg.AutoMigrate = readOnly, !readOnly
		b, err := Open(ctx, cfg)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = b.Close() })
		var latest string
		if control.QueryRow(ctx, "SELECT max(version) FROM jobloom_schema_migrations").Scan(&latest) != nil || latest != "0006" {
			t.Fatal("missing governance revision")
		}
		return b, nil
	})
}

func TestC52CleanupSkipsLockedWorkerRegistration(t *testing.T) {
	cfg, control := namespace(t)
	b := openTest(t, cfg)
	ctx := t.Context()
	_, err := b.UpsertWorker(ctx, jl.WorkerRegistration{WorkerID: "replaced", Status: jl.WorkerStatusOffline})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	guard, err := b.TryAcquire(ctx, jl.MaintenanceLock, "cleaner", time.Minute)
	if err != nil || guard == nil {
		t.Fatal("missing maintenance lease")
	}
	defer b.Release(ctx, *guard)
	table, _ := cfg.Naming.Table(jl.BackendModePostgres, "workers")
	tx, err := control.Begin(ctx)
	if err != nil {
		t.Fatal("cannot begin worker replacement")
	}
	defer tx.Rollback(context.Background())
	// Keep started_at and worker_id, but refresh the heartbeat before
	// cleanup can lock the old expired snapshot.
	tag, err := tx.Exec(ctx, "UPDATE "+table+` SET status='online',last_heartbeat_at=now(),
		expires_at=now()+interval '1 minute',updated_at=now() WHERE worker_id='replaced'`)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatal("cannot refresh worker")
	}
	limited, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	policy := jl.RetentionPolicy{Workers: time.Millisecond, Limit: 1}
	report, err := b.CleanupGuarded(limited, policy, *guard)
	if err != nil || report.Workers != 0 {
		t.Fatal("cleanup waited for or deleted a refreshed worker")
	}
	if tx.Commit(ctx) != nil {
		t.Fatal("worker commit failed")
	}
	report, err = b.CleanupGuarded(ctx, policy, *guard)
	if err != nil || report.Workers != 0 {
		t.Fatal("cleanup reused an obsolete candidate")
	}
	rows, err := b.ListWorkers(ctx, jl.WorkerFilter{Status: jl.WorkerStatusOnline})
	if err != nil || len(rows) != 1 || rows[0].WorkerID != "replaced" {
		t.Fatal("refreshed worker missing")
	}
}

// Count statements on the real pgx transaction without inspecting SQL
// values or changing the transaction, lock, or commit protocol.
type countingDB struct {
	sqlstore.DB
	statements int
}

func (db *countingDB) Begin(ctx context.Context) (sqlstore.Tx, error) {
	tx, err := db.DB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return countingTx{tx, db}, nil
}

type countingTx struct {
	sqlstore.Tx
	db *countingDB
}

func (t countingTx) Exec(ctx context.Context, stmt string, args ...any) (int64, error) {
	t.db.statements++
	return t.Tx.Exec(ctx, stmt, args...)
}
func (t countingTx) Query(ctx context.Context, stmt string, args ...any) (sqlstore.Rows, error) {
	t.db.statements++
	return t.Tx.Query(ctx, stmt, args...)
}
func (t countingTx) QueryRow(ctx context.Context, stmt string, args ...any) sqlstore.Row {
	t.db.statements++
	return t.Tx.QueryRow(ctx, stmt, args...)
}

func TestC53PostgresBatchesResourceDiscovery(t *testing.T) {
	cfg, _ := namespace(t)
	ctx := t.Context()
	writer := openTest(t, cfg)
	db := &countingDB{DB: database{conn{writer.Pool()}, writer.Pool()}}
	reader, err := sqlstore.Open(ctx, db, sqlstore.Config{Mode: jl.BackendModePostgres, Naming: cfg.Naming})
	if err != nil {
		t.Fatal(err)
	}
	items := make([]jl.EnqueueRequest, 170)
	for i := range items {
		items[i] = jl.EnqueueRequest{JobType: "fetch", Priority: jl.Priority(170 - i), ConcurrencyKey: fmt.Sprintf("resource_%03d", i)}
	}
	if _, err = writer.EnqueueBatch(ctx, items); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if i == 1 {
			maximum := 1
			for _, req := range items[1:11] {
				if _, err = writer.SetResourceLimit(ctx, jl.ResourceLimit{ResourceKey: req.ConcurrencyKey, MaxConcurrency: &maximum}); err != nil {
					t.Fatal(err)
				}
			}
		}
		db.statements = 0
		rows, err := reader.Claim(ctx, jl.ClaimRequest{WorkerID: "consumer", Limit: 1})
		if err != nil || len(rows) != 1 || rows[0].Job.Priority != items[i].Priority {
			t.Fatal("wrong selection in high-cardinality queue", err)
		}
		t.Logf("170 ordered distinct keys, capped=%v: %d SQL statements", i == 1, db.statements)
		if db.statements > 20 {
			t.Fatal("one round trip per resource key")
		}
	}
}

func TestC42LockedAlternateHeadCannotHideHigherPriorityTail(t *testing.T) {
	cfg, control := namespace(t)
	store := openTest(t, cfg)
	ctx := t.Context()
	one := 1
	if _, err := store.SetResourceLimit(ctx, jl.ResourceLimit{ResourceKey: "A", MaxConcurrency: &one}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CooldownResource(ctx, "A", time.Minute); err != nil {
		t.Fatal(err)
	}
	items := make([]jl.EnqueueRequest, 170)
	for i := range items {
		items[i] = jl.EnqueueRequest{JobType: "fetch", Priority: 100, ConcurrencyKey: "A"}
	}
	items = append(items,
		jl.EnqueueRequest{JobType: "fetch", Priority: 20, ConcurrencyKey: "B"},
		jl.EnqueueRequest{JobType: "fetch", Priority: 10, ConcurrencyKey: "B"},
		jl.EnqueueRequest{JobType: "fetch", Priority: 5, ConcurrencyKey: "C"})
	rows, err := store.EnqueueBatch(ctx, items)
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := cfg.Naming.Table(jl.BackendModePostgres, "jobs")
	tx, err := control.Begin(ctx)
	if err != nil {
		t.Fatal("cannot start contention fixture")
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "SELECT id FROM "+jobs+" WHERE id=$1 FOR UPDATE", rows[170].ID); err != nil {
		t.Fatal("cannot lock alternate head")
	}
	claimed, err := store.Claim(ctx, jl.ClaimRequest{WorkerID: "consumer"})
	if err != nil || len(claimed) != 0 {
		t.Fatal("selected lower-priority C without proving the B tail")
	}
	if tx.Rollback(ctx) != nil {
		t.Fatal("cannot release alternate head")
	}
	claimed, err = store.Claim(ctx, jl.ClaimRequest{WorkerID: "consumer"})
	if err != nil || len(claimed) != 1 || claimed[0].Job.ID != rows[170].ID {
		t.Fatal("alternate priority was not restored")
	}
}

// Hold the actual assignment statement after candidate and gate discovery.
// Another session can finish an unrelated holder without acquiring its
// resource row, so reusing the discovery count here would overtake B.
type beforeAssignmentDB struct {
	sqlstore.DB
	entered, proceed chan struct{}
}
type beforeAssignmentTx struct {
	sqlstore.Tx
	db *beforeAssignmentDB
}

func (b *beforeAssignmentDB) Begin(ctx context.Context) (sqlstore.Tx, error) {
	tx, err := b.DB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return beforeAssignmentTx{Tx: tx, db: b}, nil
}
func (tx beforeAssignmentTx) Exec(ctx context.Context, stmt string, args ...any) (int64, error) {
	if strings.Contains(stmt, " SET status='running',attempts=") {
		close(tx.db.entered)
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-tx.db.proceed:
		}
	}
	return tx.Tx.Exec(ctx, stmt, args...)
}

func TestC42RecheckSkippedGatesAtAssignment(t *testing.T) {
	for _, gate := range []string{"capacity", "cooldown"} {
		t.Run(gate, func(t *testing.T) {
			cfg, _ := namespace(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			writer := openTest(t, cfg)
			db := &beforeAssignmentDB{DB: database{conn{writer.Pool()}, writer.Pool()}, entered: make(chan struct{}), proceed: make(chan struct{})}
			reader, err := sqlstore.Open(ctx, db, sqlstore.Config{Mode: jl.BackendModePostgres, Naming: cfg.Naming})
			if err != nil {
				t.Fatal(err)
			}
			one := 1
			for _, key := range []string{"A", "B"} {
				if _, err = writer.SetResourceLimit(ctx, jl.ResourceLimit{ResourceKey: key, MaxConcurrency: &one}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = writer.CooldownResource(ctx, "A", time.Minute); err != nil {
				t.Fatal(err)
			}
			var inputs []jl.EnqueueRequest
			for i, key := range []string{"A", "B"} {
				for range 170 {
					inputs = append(inputs, jl.EnqueueRequest{JobType: "fetch", Priority: jl.Priority(50 - i*10), ConcurrencyKey: key})
				}
			}
			inputs = append(inputs, jl.EnqueueRequest{JobType: "fetch", Priority: 20, ConcurrencyKey: "C"})
			for i := range 27 {
				inputs = append(inputs, jl.EnqueueRequest{JobType: "fetch", Priority: 10, ConcurrencyKey: fmt.Sprintf("low%d", i)})
			}
			if _, err = writer.EnqueueBatch(ctx, inputs); err != nil {
				t.Fatal(err)
			}
			var holder jl.ClaimedJob
			var until time.Time
			if gate == "capacity" {
				if _, err = writer.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", Queue: "other", ConcurrencyKey: "B"}); err != nil {
					t.Fatal(err)
				}
				rows, err := writer.Claim(ctx, jl.ClaimRequest{Queue: "other", WorkerID: "outside"})
				if err != nil || len(rows) != 1 {
					t.Fatal("missing outside holder", err)
				}
				holder = rows[0]
			} else {
				until, err = writer.CooldownResource(ctx, "B", 800*time.Millisecond)
				if err != nil {
					t.Fatal(err)
				}
			}
			req := jl.ClaimRequest{WorkerID: "inside", Limit: 1}
			type result struct {
				rows []jl.ClaimedJob
				err  error
			}
			done := make(chan result, 1)
			go func() { rows, err := reader.Claim(ctx, req); done <- result{rows, err} }()
			select {
			case <-db.entered:
			case <-ctx.Done():
				t.Fatal("alternate did not reach assignment")
			}
			if gate == "capacity" {
				if _, err = writer.Complete(ctx, holder.Job.ID, holder.Attempt.ID, holder.Job.FencingToken, nil); err != nil {
					t.Fatal(err)
				}
			} else {
				pgEventually(t, "cooldown did not open", func() bool { now, err := writer.Now(ctx); return err == nil && !now.Before(until) })
			}
			close(db.proceed)
			first := <-done
			if first.err != nil || len(first.rows) != 0 {
				t.Fatal("alternate overtook reopened stream", first.err)
			}
			rows, err := writer.Claim(ctx, req)
			if err != nil || len(rows) != 1 || rows[0].Job.ConcurrencyKey != "B" {
				t.Fatal("next discovery did not restore B", err)
			}
		})
	}
}
