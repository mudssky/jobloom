package sqlite_test

import (
	"context"
	"database/sql"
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

func TestC27BusySnapshot(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	cfg.BusyTimeout = 20 * time.Millisecond
	a := open(t, cfg)
	b := open(t, cfg)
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
	if entries != 1 {
		t.Fatal("concurrent initialization duplicated a migration")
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
		"UPDATE custom_schema_migrations SET checksum='bad'",
		"INSERT INTO custom_schema_migrations VALUES ('0002','unknown',0)",
		"DROP TABLE custom_schedule_runs",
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
