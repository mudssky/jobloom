package sqlite_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
	"github.com/mudssky/jobloom/go/internal/contracts"
)

func TestSQLiteUpgradeFrom0002To0006AndConfigStore(t *testing.T) {
	ctx := t.Context()
	cfg := config(t)
	db := raw(t, cfg.DSN)

	// Seed a genuine revision 0001 + 0002 database.
	execute(t, db, contracts.SQLite)
	execute(t, db, "INSERT INTO jobloom_schema_migrations (version,checksum,applied_at) VALUES ('0001',?,1000)", sha256Hex(contracts.SQLite))
	execute(t, db, contracts.SQLite0002)
	execute(t, db, "INSERT INTO jobloom_schema_migrations (version,checksum,applied_at) VALUES ('0002',?,1000)", sha256Hex(contracts.SQLite0002))

	// Opening without AutoMigrate must refuse un-upgraded 0002 DB.
	cfg.AutoMigrate = false
	if _, err := sqlite.Open(ctx, cfg); !errors.Is(err, jl.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition on 0002 DB without AutoMigrate, got %v", err)
	}

	// AutoMigrate upgrades cleanly to 0006.
	cfg.AutoMigrate = true
	store := open(t, cfg)
	var count int
	must(t, store.DB().QueryRowContext(ctx, "SELECT count(*) FROM jobloom_schema_migrations").Scan(&count))
	if count != 6 {
		t.Fatalf("expected 6 migration rows after 0002->0006 upgrade, got %d", count)
	}

	// Verify backend-aware defaults for SQLite.
	loom := jl.New(jl.WithBackend(store), jl.WithServiceName("svc"))
	opts := loom.RuntimeOptions()
	if opts.PollInterval != 750*time.Millisecond || opts.SchedulerInterval != 2*time.Second {
		t.Fatalf("unexpected sqlite defaults: %+v", opts)
	}

	// Verify ConfigStore + Schema persistence + global_limit enforcement.
	_, err := loom.RegisterConfigSchema(ctx, "crawler", json.RawMessage(`{"type":"object","properties":{"max_pages":{"type":"integer","minimum":1,"maximum":50}}}`), "Crawler config")
	must(t, err)
	_, err = loom.UpsertConfig(ctx, jl.UpsertConfigRequest{
		ScopeType: jl.ConfigScopeQueue, ScopeID: "default", Namespace: jl.ConfigNamespaceRuntime,
		Config: json.RawMessage(`{"global_limit":1}`),
	})
	must(t, err)

	// Drain any wakeup triggered by UpsertConfig, then verify Enqueue triggers immediate in-process wakeup.
	select {
	case <-store.Wakeups():
	default:
	}

	_, err = store.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch"})
	must(t, err)
	select {
	case <-store.Wakeups():
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected immediate in-process wakeup after SQLite Enqueue")
	}

	_, err = store.Enqueue(ctx, jl.EnqueueRequest{JobType: "fetch"})
	must(t, err)
	c1, err := store.Claim(ctx, jl.ClaimRequest{WorkerID: "w1", Queue: "default", Limit: 2})
	must(t, err)
	if len(c1) != 1 {
		t.Fatalf("expected sqlite global_limit=1 to cap claim at 1, got %d", len(c1))
	}
	c2, err := store.Claim(ctx, jl.ClaimRequest{WorkerID: "w2", Queue: "default", Limit: 1})
	must(t, err)
	if len(c2) != 0 {
		t.Fatalf("expected second worker blocked by sqlite global_limit=1, got %d", len(c2))
	}
}
