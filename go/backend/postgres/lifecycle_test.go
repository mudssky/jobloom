package postgres

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/contracts"
)

func TestMigrationAndNamespace(t *testing.T) {
	cfg, c := namespace(t)
	ctx := t.Context()
	ddl, err := UpgradeSQL(cfg.Naming)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, ddl); err != nil {
		t.Fatal("offline migration failed")
	}
	// Opening twice (with and without migration) must verify the same revision.
	a := openTest(t, cfg)
	cfg.AutoMigrate = false
	peer := openTest(t, cfg)
	job, err := a.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.GetJob(ctx, job.Job.ID); err != nil {
		t.Fatal("reopened namespace cannot read job")
	}
	other := cfg
	other.Naming.TablePrefix = "jobs_"
	other.AutoMigrate = true
	b := openTest(t, other)
	if _, err := b.GetJob(ctx, job.Job.ID); !errors.Is(err, jl.ErrNotFound) || a.Channel() == b.Channel() {
		t.Fatal("prefix did not isolate data and notifications")
	}
	for _, store := range []*Backend{a, b} {
		g, err := store.TryAcquire(ctx, "scheduler", "holder", time.Minute)
		if err != nil || g == nil {
			t.Fatal("independent namespaces shared an advisory lock")
		}
	}
}

func TestUpgradeFrom0001To0006(t *testing.T) {
	cfg, c := namespace(t)
	cfg.Naming.TablePrefix = "jobloom_"
	ctx := t.Context()
	if _, err := c.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS "`+cfg.Naming.Schema+`"`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, `SET search_path TO "`+cfg.Naming.Schema+`"`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, contracts.Postgres); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(contracts.Postgres))
	if _, err := c.Exec(ctx, `INSERT INTO jobloom_schema_migrations (version,checksum,applied_at) VALUES ('0001',$1,clock_timestamp())`, hex.EncodeToString(sum[:])); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, `INSERT INTO jobloom_jobs (id,queue,job_type,priority,status,payload_json,attempts,max_attempts,fencing_token,run_at,created_at,updated_at)
		VALUES ('job_legacy','default','fetch',0,'pending','{}'::jsonb,0,3,0,clock_timestamp(),clock_timestamp(),clock_timestamp())`); err != nil {
		t.Fatal(err)
	}
	cfg.AutoMigrate = false
	if b, err := Open(ctx, cfg); !errors.Is(err, jl.ErrInvalidTransition) {
		if b != nil {
			_ = b.Close()
		}
		t.Fatalf("expected ErrInvalidTransition on 0001 PG without AutoMigrate, got %v", err)
	}
	cfg.AutoMigrate = true
	upgraded := openTest(t, cfg)
	j, err := upgraded.GetJob(ctx, "job_legacy")
	if err != nil || j.ID != "job_legacy" || strings.TrimSpace(j.ConcurrencyKey) != "" {
		t.Fatalf("legacy job corrupted during PG upgrade: %+v, %v", j, err)
	}
}

func TestRejectMigrationDrift(t *testing.T) {
	for _, tc := range []string{"unversioned", "unknown-version", "checksum"} {
		t.Run(tc, func(t *testing.T) {
			cfg, c := namespace(t)
			jobs, _ := cfg.Naming.Table(jl.BackendModePostgres, "jobs")
			revisions, _ := cfg.Naming.Table(jl.BackendModePostgres, "schema_migrations")
			stmt := "CREATE TABLE " + jobs + " (id text)"
			if tc != "unversioned" {
				_ = openTest(t, cfg).Close()
				stmt = "UPDATE " + revisions + " SET version='9999' WHERE version='0001'"
				if tc == "checksum" {
					stmt = "UPDATE " + revisions + " SET checksum=repeat('0',64)"
				}
			}
			if _, err := c.Exec(t.Context(), stmt); err != nil {
				t.Fatal("could not prepare incompatible namespace")
			}
			b, err := Open(t.Context(), cfg)
			if b != nil {
				_ = b.Close()
			}
			if !errors.Is(err, jl.ErrInvalidTransition) {
				t.Fatal("migration adopted an incompatible schema")
			}
		})
	}
}

// Step contenders must see commits made while they wait on the Job lock.
// A host default repeatable-read snapshot would retain the old byte budget.
func TestStepTransactionIsolation(t *testing.T) {
	cfg, _ := namespace(t)
	cfg.DSN = oneConnection(t, cfg.DSN)
	b := openTest(t, cfg)
	ctx := t.Context()
	if _, err := b.Pool().Exec(ctx, "SET default_transaction_isolation TO 'repeatable read'"); err != nil {
		t.Fatal(err)
	}
	d := database{conn{b.Pool()}, b.Pool()}
	tx, err := d.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var isolation string
	err = tx.QueryRow(ctx, "SHOW transaction_isolation").Scan(&isolation)
	if rollback := tx.Rollback(ctx); err != nil || rollback != nil || isolation != "read committed" {
		t.Fatal("step store retained a stale transaction snapshot")
	}
	if err = b.Pool().QueryRow(ctx, "SHOW default_transaction_isolation").Scan(&isolation); err != nil || isolation != "repeatable read" {
		t.Fatal("changed the host isolation policy")
	}
}

func TestLocalLockTimeout(t *testing.T) {
	cfg, _ := namespace(t)
	cfg.DSN = oneConnection(t, cfg.DSN)
	b := openTest(t, cfg)
	ctx := t.Context()
	d := database{conn{b.Pool()}, b.Pool()}
	for _, tc := range []struct{ setting, want string }{
		{"0", "5s"}, {"25s", "5s"}, {"175ms", "175ms"},
	} {
		if _, err := b.Pool().Exec(ctx, "SELECT set_config('lock_timeout',$1,false)", tc.setting); err != nil {
			t.Fatal("could not set session lock timeout")
		}
		tx, err := d.Begin(ctx)
		if err != nil {
			t.Fatal("begin failed")
		}
		var value string
		err = tx.QueryRow(ctx, "SHOW lock_timeout").Scan(&value)
		if rollback := tx.Rollback(ctx); err != nil || rollback != nil || value != tc.want {
			t.Fatalf("transaction lock timeout: got %q want %q", value, tc.want)
		}
		if err = b.Pool().QueryRow(ctx, "SHOW lock_timeout").Scan(&value); err != nil || value != tc.setting {
			t.Fatal("local timeout leaked to the host")
		}
	}
}

func awaitLoss(t *testing.T, g *jl.LeaderGuard) {
	t.Helper()
	select {
	case <-g.Lost():
	case <-time.After(3 * time.Second):
		t.Fatal("leader loss was not signaled")
	}
}

func TestLeaderExpiryAndShutdown(t *testing.T) {
	f := fixture(t)
	a, b := f.Store.(*Backend), f.Peer.(*Backend)
	ctx := t.Context()
	old, err := a.TryAcquire(ctx, "scheduler", "holder", 200*time.Millisecond)
	if err != nil || old == nil {
		t.Fatal("initial acquisition failed")
	}
	awaitLoss(t, old)
	// Lost is signalled before socket cleanup, so a peer may briefly contend.
	var current *jl.LeaderGuard
	for deadline := time.Now().Add(2 * time.Second); current == nil && time.Now().Before(deadline); {
		current, err = b.TryAcquire(ctx, old.LockName, old.HolderID, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if current == nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if current == nil || current.Generation <= old.Generation {
		t.Fatal("expired leader blocked same-holder takeover")
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	awaitLoss(t, current)
	next, err := a.TryAcquire(ctx, current.LockName, "next", time.Minute)
	if err != nil || next == nil || next.Generation <= current.Generation {
		t.Fatal("orderly close did not release leadership")
	}
	if ok, _ := a.Release(ctx, *old); ok {
		t.Fatal("stale release affected a later session")
	}
}

func TestLeaderGenerationWatch(t *testing.T) {
	f := fixture(t)
	a, b := f.Store.(*Backend), f.Peer.(*Backend)
	ctx := t.Context()
	g, err := a.TryAcquire(ctx, "scheduler", "holder", time.Minute)
	if err != nil || g == nil {
		t.Fatal("acquisition failed")
	}
	// Simulate a lease-table-only peer superseding the durable authority
	// while the old advisory session is still physically connected.
	if ok, err := a.Store.Release(ctx, *g); !ok || err != nil {
		t.Fatal("failed to expire durable term")
	}
	next, err := b.Store.TryAcquire(ctx, g.LockName, g.HolderID, time.Minute)
	if err != nil || next == nil || next.Generation <= g.Generation {
		t.Fatal("durable successor failed")
	}
	awaitLoss(t, g)
	if ok, err := b.Owns(ctx, *next); err != nil || !ok {
		t.Fatal("retired monitor affected new generation")
	}
}

func TestConcurrentLeaderClose(t *testing.T) {
	cfg, _ := namespace(t)
	cfg.EnableListenNotify = true
	b := openTest(t, cfg)
	ctx := t.Context()
	g, err := b.TryAcquire(ctx, "scheduler", "owner", time.Minute)
	if err != nil || g == nil {
		t.Fatal("acquisition failed")
	}
	ready := make(chan struct{})
	var wg sync.WaitGroup
	for _, f := range []func(){
		func() { _, _ = b.Renew(ctx, *g, time.Minute) },
		func() { _, _ = b.Release(ctx, *g) },
		func() { _, _ = b.TryAcquire(ctx, "second", "owner", time.Minute) },
		func() { _ = b.Close() },
		func() { _ = b.Close() },
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-ready
			f()
		}()
	}
	close(ready)
	wg.Wait()
	awaitLoss(t, g)
	if _, open := <-b.Wakeups(); open {
		t.Fatal("listener did not shut down")
	}
	if g, err := b.TryAcquire(ctx, "scheduler", "owner", time.Minute); g != nil || err == nil {
		t.Fatal("closed backend admitted a leader")
	}
}
