package sqlite_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
	"github.com/mudssky/jobloom/go/internal/conformance"
	"github.com/mudssky/jobloom/go/internal/contracts"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func config(t *testing.T) sqlite.Config {
	return sqlite.Config{DSN: filepath.Join(t.TempDir(), "jobs.db"), AutoMigrate: true}
}
func raw(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dsn)
	must(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}
func start(t *testing.T, db *sql.DB) *sql.Tx {
	t.Helper()
	tx, err := db.BeginTx(t.Context(), nil)
	must(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}
func execute(t *testing.T, db *sql.DB, stmt string, args ...any) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), stmt, args...)
	must(t, err)
}
func sha256Hex(s string) string {
	d := sha256.Sum256([]byte(s))
	return hex.EncodeToString(d[:])
}

func TestC27BusySnapshot(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	cfg.BusyTimeout = 20 * time.Millisecond
	a := open(t, cfg)
	// The first handle already enabled WAL. Re-running journal setup under
	// the 20ms contention budget can time out while a race-instrumented
	// driver parses the migrated schema, before we exercise the snapshot.
	cfg.PreserveJournalMode = true
	b := open(t, cfg)
	for _, store := range []*sqlite.Backend{a, b} {
		var mode string
		var budget int
		must(t, store.DB().QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode))
		must(t, store.DB().QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&budget))
		if mode != "wal" || budget != 20 {
			t.Fatal("snapshot fixture requires WAL and a 20ms connection timeout")
		}
	}
	reader := raw(t, "file:"+cfg.DSN+"?_pragma=foreign_keys(1)&_pragma=busy_timeout(20)")
	old := start(t, reader) // deferred, not a managed immediate writer
	var count int
	inspect := func() {
		t.Helper()
		must(t, old.QueryRowContext(ctx, "SELECT count(*) FROM jobloom_jobs").Scan(&count))
		if count != 0 {
			t.Fatal("the host transaction lost its original snapshot")
		}
	}
	inspect()
	other, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch"})
	must(t, err)
	input := jl.EnqueueRequest{JobType: "fetch", SubmissionID: "req"}
	_, err = a.EnqueueInTx(ctx, old, input)
	if !errors.Is(err, sqlite.ErrBusySnapshot) || !errors.Is(err, jl.ErrBackendUnavailable) {
		t.Fatalf("expected SQLITE_BUSY_SNAPSHOT: %v", err)
	}
	inspect()
	must(t, old.Rollback())

	writer := start(t, b.DB())
	before := time.Now()
	tx, err := a.DB().BeginTx(ctx, nil)
	var driverErr interface{ Code() int }
	if tx != nil || !errors.As(err, &driverErr) || driverErr.Code() != 5 || time.Since(before) > 2*time.Second {
		t.Fatalf("expected bounded SQLITE_BUSY on BEGIN IMMEDIATE, got %v", err)
	}
	must(t, writer.Rollback())
	fresh := start(t, a.DB())
	admitted, err := a.EnqueueInTx(ctx, fresh, input)
	must(t, err)
	must(t, fresh.Commit())
	again, err := b.Enqueue(ctx, input)
	must(t, err)
	jobs, err := b.ListJobs(ctx, jl.JobFilter{})
	must(t, err)
	if len(jobs) != 2 || !again.Deduplicated || again.Job.ID != admitted.Job.ID || other.Job.ID == admitted.Job.ID ||
		admitted.Job.Status != jl.JobStatusPending || admitted.Job.SubmissionID != "req" {
		t.Fatal("snapshot retry duplicated or lost an admission")
	}
}

func TestHostTransactionAndConnectionSettings(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	a := open(t, cfg)
	b := open(t, cfg)
	var conns []*sql.Conn
	for range 3 {
		c, err := a.DB().Conn(ctx)
		must(t, err)
		conns = append(conns, c)
		var mode string
		var fk, ms int
		must(t, c.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode))
		must(t, c.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&fk))
		must(t, c.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&ms))
		if mode != "wal" || fk != 1 || ms != 5000 {
			t.Fatal("connection settings not applied to the whole pool")
		}
	}
	for _, c := range conns {
		must(t, c.Close())
	}
	execute(t, a.DB(), "CREATE TABLE business(id INTEGER PRIMARY KEY)")
	for _, commit := range []bool{false, true} {
		tx := start(t, a.DB())
		_, err := tx.ExecContext(ctx, "INSERT INTO business(id) VALUES (1)")
		must(t, err)
		job, err := a.EnqueueInTx(ctx, tx, jl.EnqueueRequest{JobType: "export", SubmissionID: "same"})
		must(t, err)
		if _, err = b.GetJob(ctx, job.Job.ID); !errors.Is(err, jl.ErrNotFound) {
			t.Fatal("uncommitted work was visible")
		}
		if commit {
			must(t, tx.Commit())
		} else {
			must(t, tx.Rollback())
		}
		var rows int
		must(t, b.DB().QueryRowContext(ctx, "SELECT count(*) FROM business").Scan(&rows))
		jobs, err := b.ListJobs(ctx, jl.JobFilter{})
		must(t, err)
		if (rows == 1) != commit || rows != len(jobs) {
			t.Fatal("host and job diverged")
		}
	}
}

func TestNamespaceIsolationAndExplicitReadOnly(t *testing.T) {
	ctx := t.Context()
	empty := config(t)
	empty.AutoMigrate = false
	empty.ReadOnly = true
	if _, err := sqlite.Open(ctx, empty); err == nil {
		t.Fatal("reader created database")
	}
	if _, err := os.Stat(empty.DSN); !os.IsNotExist(err) {
		t.Fatal("read-only open touched missing file")
	}
	for _, suffix := range []string{"?mode=rwc", "?_pragma=query_only(0)", "?mode=ro&mode=rw", "?_txlock=deferred"} {
		bad := empty
		bad.DSN += suffix
		if _, err := sqlite.Open(ctx, bad); !errors.Is(err, jl.ErrInvalidArgument) {
			t.Fatal("driver option override accepted")
		}
	}
	cfg := config(t)
	cfg.DSN = filepath.Join(t.TempDir(), "queue %20 中文.db")
	a := open(t, cfg)
	cfg.Naming = jl.DatabaseNamingConfig{TablePrefix: "b_", Schema: "ignored"}
	b := open(t, cfg)
	job, err := b.Enqueue(ctx, jl.EnqueueRequest{JobType: "foo", Queue: "untrusted' OR 1=1 --"})
	must(t, err)
	items, err := a.ListJobs(ctx, jl.JobFilter{})
	must(t, err)
	if len(items) != 0 {
		t.Fatal("namespace bleed")
	}
	cfg.ReadOnly = true
	cfg.AutoMigrate = false
	ro := open(t, cfg)
	if _, err := ro.Cleanup(ctx, jl.RetentionPolicy{Jobs: time.Second}); !errors.Is(err, jl.ErrForbidden) {
		t.Fatal("read-only store accepted cleanup")
	}
	_, err = ro.GetJob(ctx, job.Job.ID)
	must(t, err)
	if _, err = ro.Enqueue(ctx, jl.EnqueueRequest{JobType: "forbidden"}); !errors.Is(err, jl.ErrForbidden) {
		t.Fatal("read-only backend wrote")
	}
	if _, err = ro.DB().ExecContext(ctx, "DELETE FROM b_jobs"); err == nil {
		t.Fatal("physical read-only bypass")
	}
	if _, err = b.GetJob(ctx, job.Job.ID); err != nil {
		t.Fatal("reader mutated the store")
	}
	data, err := json.Marshal(cfg)
	must(t, err)
	if strings.Contains(fmt.Sprintf("%v %#v %s", cfg, cfg, data), "queue %20") {
		t.Fatal("diagnostics leaked file path")
	}
	if _, err = sqlite.UpgradeSQL(jl.DatabaseNamingConfig{TablePrefix: "x;drop_"}); !errors.Is(err, jl.ErrInvalidArgument) {
		t.Fatal("unsafe prefix accepted")
	}
}

func TestCancellationAtTokenCeiling(t *testing.T) {
	b := open(t, config(t))
	conformance.RunTokenBoundary(t, b, func(id string, token int64) {
		execute(t, b.DB(), "UPDATE jobloom_jobs SET fencing_token=? WHERE id=?", token, id)
	})
}

func TestConcurrentFirstWALStartup(t *testing.T) {
	cfg := config(t)
	const clients = 12
	start := make(chan struct{})
	errs := make(chan error, clients)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for range clients {
		go func() {
			<-start
			b, err := sqlite.Open(ctx, cfg)
			if err == nil {
				err = b.Close()
			}
			errs <- err
		}()
	}
	close(start)
	for range clients {
		if err := <-errs; err != nil {
			t.Errorf("concurrent first open: %v", err)
		}
	}
	cfg.AutoMigrate = false
	b := open(t, cfg)
	var entries int
	must(t, b.DB().QueryRow("SELECT count(*) FROM jobloom_schema_migrations").Scan(&entries))
	if entries != 6 {
		t.Fatalf("concurrent initialization migration count: got %d, want 6", entries)
	}
}

func TestWALContentionAndReadOnlyJournal(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	cfg.PreserveJournalMode = true
	original := open(t, cfg)
	view := cfg
	view.AutoMigrate, view.ReadOnly, view.PreserveJournalMode = false, true, false
	reader := open(t, view)
	var mode string
	must(t, reader.DB().QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode))
	if mode != "delete" {
		t.Fatal("read-only open changed the host journal")
	}
	held := start(t, original.DB())
	executeConfig := cfg
	executeConfig.PreserveJournalMode = false
	executeConfig.BusyTimeout = 30 * time.Millisecond
	before := time.Now()
	other, err := sqlite.Open(ctx, executeConfig)
	if other != nil {
		_ = other.Close()
	}
	if !errors.Is(err, jl.ErrBackendUnavailable) || time.Since(before) > time.Second {
		t.Fatal("expected bounded WAL initialization failure", err)
	}
	must(t, held.Rollback())
	executeConfig.BusyTimeout = 5 * time.Second
	reopened := open(t, executeConfig)
	must(t, reopened.DB().QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode))
	if mode != "wal" {
		t.Fatal("journal not initialized after contention")
	}
}

func TestMigrationHistoryAndOfflineSQL(t *testing.T) {
	ctx := t.Context()
	for _, corruption := range []string{
		"UPDATE custom_schema_migrations SET checksum='bad' WHERE version='0001'",
		"UPDATE custom_schema_migrations SET checksum='bad' WHERE version='0002'",
		"UPDATE custom_schema_migrations SET checksum='bad' WHERE version='0003'",
		"UPDATE custom_schema_migrations SET checksum='bad' WHERE version='0004'",
		"UPDATE custom_schema_migrations SET checksum='bad' WHERE version='0005'",
		"UPDATE custom_schema_migrations SET checksum='bad' WHERE version='0006'",
		"INSERT INTO custom_schema_migrations VALUES ('0007','unknown',0)",
		"DROP TABLE custom_job_steps",
		"DELETE FROM custom_schema_migrations WHERE version='0006'",
		"DROP TABLE custom_run_finishes",
		"DELETE FROM custom_schema_migrations WHERE version='0005'",
		"DROP TABLE custom_queue_pauses",
		"DELETE FROM custom_schema_migrations WHERE version='0004'",
		"DROP TABLE custom_schedule_runs",
		"DROP TABLE custom_workers",
		"DROP TABLE custom_configs",
		"DELETE FROM custom_schema_migrations WHERE version='0002'",
		"DELETE FROM custom_schema_migrations WHERE version='0003'",
		"DELETE FROM custom_schema_migrations",
		"DROP TABLE custom_config_schemas",
	} {
		cfg := config(t)
		cfg.Naming.TablePrefix = "custom_"
		ddl, err := sqlite.UpgradeSQL(cfg.Naming)
		must(t, err)
		db := raw(t, cfg.DSN)
		execute(t, db, ddl)
		online := open(t, cfg)
		execute(t, online.DB(), corruption)
		for _, auto := range []bool{false, true} {
			cfg.AutoMigrate = auto
			if _, err = sqlite.Open(ctx, cfg); !errors.Is(err, jl.ErrInvalidTransition) {
				t.Fatalf("silently adopted incompatible schema: %v", err)
			}
		}
	}
	cfg := config(t)
	legacy := raw(t, cfg.DSN)
	execute(t, legacy, "CREATE TABLE jobloom_jobs(id TEXT)")
	if _, err := sqlite.Open(ctx, cfg); !errors.Is(err, jl.ErrInvalidTransition) {
		t.Fatal("silently adopted prototype table")
	}
	memory := open(t, sqlite.Config{DSN: ":memory:", AutoMigrate: true})
	_, err := memory.Enqueue(ctx, jl.EnqueueRequest{JobType: "one"})
	must(t, err)
	rows, err := memory.ListJobs(ctx, jl.JobFilter{})
	must(t, err)
	if len(rows) != 1 {
		t.Fatal("lost in-memory connection")
	}
}

func TestUpgradeFrom0001To0006(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	db := raw(t, cfg.DSN)
	// Seed a genuine revision 0001 database with canonical 0001 checksum and a pre-existing job.
	execute(t, db, contracts.SQLite)
	execute(t, db, "INSERT INTO jobloom_schema_migrations (version,checksum,applied_at) VALUES ('0001',?,1000)", sha256Hex(contracts.SQLite))
	execute(t, db, `INSERT INTO jobloom_jobs (id,queue,job_type,priority,status,payload_json,attempts,max_attempts,fencing_token,run_at,created_at,updated_at)
		VALUES ('job_legacy','default','fetch',0,'pending','{"v":1}',0,3,0,1000,1000,1000)`)

	// Opening without AutoMigrate must refuse an un-upgraded 0001 database.
	cfg.AutoMigrate = false
	if _, err := sqlite.Open(ctx, cfg); !errors.Is(err, jl.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition on 0001 DB without AutoMigrate, got %v", err)
	}

	// Opening with AutoMigrate must cleanly apply through 0006 while preserving 0001 data and checksum.
	cfg.AutoMigrate = true
	upgraded := open(t, cfg)
	var count int
	must(t, upgraded.DB().QueryRowContext(ctx, "SELECT count(*) FROM jobloom_schema_migrations").Scan(&count))
	if count != 6 {
		t.Fatalf("expected 6 migration rows after 0001->0006 upgrade, got %d", count)
	}
	legacy, err := upgraded.GetJob(ctx, "job_legacy")
	must(t, err)
	if legacy.ID != "job_legacy" || legacy.ConcurrencyKey != "" {
		t.Fatalf("legacy job corrupted during upgrade: %+v", legacy)
	}
	// New 0002 tables and columns must be operational.
	w, err := upgraded.UpsertWorker(ctx, jl.WorkerRegistration{WorkerID: "w1", Queues: []string{"default"}, JobTypes: []string{"fetch"}, Concurrency: 2})
	must(t, err)
	if w.WorkerID != "w1" || w.Status != jl.WorkerStatusOnline {
		t.Fatalf("unexpected worker after upgrade: %+v", w)
	}
	cap1 := 1
	_, err = upgraded.SetResourceLimit(ctx, jl.ResourceLimit{ResourceKey: "site:a", MaxConcurrency: &cap1})
	must(t, err)
	out, err := upgraded.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch", ConcurrencyKey: "site:a"})
	must(t, err)
	if out.Job.ConcurrencyKey != "site:a" {
		t.Fatalf("concurrency_key not persisted after upgrade: %+v", out.Job)
	}
}

func TestAtomicBatchCrossChunkAndTokenOverflow(t *testing.T) {
	ctx := t.Context()
	a := open(t, config(t))
	batch := make([]jl.EnqueueRequest, 130)
	for i := range batch {
		batch[i] = jl.EnqueueRequest{JobType: "export", SubmissionID: fmt.Sprintf("r%d", i)}
	}
	batch[129].SubmissionID = batch[0].SubmissionID
	if _, err := a.EnqueueBatch(ctx, batch); !errors.Is(err, jl.ErrAlreadyExists) {
		t.Fatalf("late conflict: %v", err)
	}
	items, err := a.ListJobs(ctx, jl.JobFilter{})
	must(t, err)
	if len(items) != 0 {
		t.Fatal("partial first chunk")
	}
	out, err := a.EnqueueBatch(ctx, batch[:2])
	must(t, err)
	execute(t, a.DB(), "UPDATE jobloom_jobs SET fencing_token=?,priority=-10 WHERE id=?", int64(math.MaxInt64), out[1].ID)
	if _, err = a.Claim(ctx, jl.ClaimRequest{WorkerID: "a", Limit: 2}); !errors.Is(err, jl.ErrInvalidTransition) {
		t.Fatal("token overflow")
	}
	job, err := a.GetJob(ctx, out[0].ID)
	must(t, err)
	if job.Attempts != 0 || job.FencingToken != 0 || job.Status != jl.JobStatusPending {
		t.Fatal("overflow leaked a partial multi-claim")
	}
}

func TestParallelWritersAndFullTransactionRetry(t *testing.T) {
	cfg := config(t)
	cfg.BusyTimeout = 25 * time.Millisecond
	a := open(t, cfg)
	// The first handle set WAL. Reserve the short timeout for contention,
	// not a second journal-mode change while opening the migrated schema.
	cfg.PreserveJournalMode = true
	b := open(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lock := start(t, b.DB())
	var wg sync.WaitGroup
	outcomes := make(chan jl.EnqueueOutcome, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := a.Enqueue(ctx, jl.EnqueueRequest{JobType: "sync", SubmissionID: "r"})
			if err != nil {
				t.Error(err)
				return
			}
			outcomes <- out
		}()
	}
	time.Sleep(35 * time.Millisecond)
	must(t, lock.Rollback())
	wg.Wait()
	close(outcomes)
	ids := map[string]bool{}
	fresh := 0
	for v := range outcomes {
		ids[v.Job.ID] = true
		if !v.Deduplicated {
			fresh++
		}
	}
	if len(ids) != 1 || fresh != 1 {
		t.Fatal("racing receipt produced divergent admissions")
	}
}

func TestBusyCommitDoesNotPoisonPooledConnection(t *testing.T) {
	cfg := config(t)
	cfg.PreserveJournalMode = true
	cfg.BusyTimeout = 20 * time.Millisecond
	a := open(t, cfg)
	a.DB().SetMaxOpenConns(1)
	db := raw(t, cfg.DSN)
	reader := start(t, db)
	// In rollback-journal mode an old reader can allow BEGIN IMMEDIATE
	// and every statement, but still prevent COMMIT's exclusive lock.
	var n int
	must(t, reader.QueryRow("SELECT count(*) FROM jobloom_jobs").Scan(&n))
	req := jl.EnqueueRequest{JobType: "send", SubmissionID: "busy-commit"}
	if _, err := a.Enqueue(t.Context(), req); !errors.Is(err, jl.ErrBackendUnavailable) {
		t.Fatalf("expected confirmed rollback of busy commit, got %v", err)
	}
	must(t, reader.Rollback())
	items, err := a.ListJobs(t.Context(), jl.JobFilter{})
	must(t, err)
	if len(items) != 0 {
		t.Fatal("pooled connection retained uncommitted jobs")
	}
	out, err := a.Enqueue(t.Context(), req)
	must(t, err)
	if out.Deduplicated {
		t.Fatal("uncommitted job became visible")
	}
	must(t, db.QueryRow("SELECT count(*) FROM jobloom_jobs").Scan(&n))
	if n != 1 {
		t.Fatal("subsequent retry did not commit")
	}
}

func TestC56SQLiteGovernanceCutover(t *testing.T) {
	cfg := config(t)
	db := raw(t, cfg.DSN)
	for i, source := range []string{contracts.SQLite, contracts.SQLite0002, contracts.SQLite0003} {
		execute(t, db, source)
		execute(t, db, "INSERT INTO jobloom_schema_migrations(version,checksum,applied_at) VALUES(?,?,1000)", fmt.Sprintf("%04d", i+1), sha256Hex(source))
	}
	execute(t, db, `INSERT INTO jobloom_jobs(id,queue,job_type,status,submission_id,priority,payload_json,attempts,max_attempts,fencing_token,run_at,created_at,updated_at)
		VALUES('j','default','fetch','pending','kept',0,'{}',0,3,9007199254740993,1000,1000,1000)`)
	execute(t, db, `INSERT INTO jobloom_resource_limits(resource_key,max_concurrency,next_allowed_at,updated_at) VALUES('A',1,99999999999999,1000)`)
	must(t, db.Close())
	old := func() error {
		legacy, err := sql.Open("sqlite", cfg.DSN)
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		defer legacy.Close()
		rows, err := legacy.QueryContext(t.Context(), "SELECT version,checksum FROM jobloom_schema_migrations ORDER BY version LIMIT 4")
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		defer rows.Close()
		return conformance.LegacyWriterCheck(rows, false)
	}
	conformance.RunSQLCutover(t, old, func(readOnly bool) (jl.Backend, error) {
		cfg.ReadOnly, cfg.AutoMigrate = readOnly, !readOnly
		b, err := sqlite.Open(t.Context(), cfg)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = b.Close() })
		var latest string
		must(t, b.DB().QueryRow("SELECT max(version) FROM jobloom_schema_migrations").Scan(&latest))
		if latest != "0006" {
			t.Fatal("missing governance revision")
		}
		return b, nil
	})
}
