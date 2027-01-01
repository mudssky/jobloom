package sqlite_test

import (
	"path/filepath"
	"strings"

	"github.com/mudssky/jobloom/go/internal/claimstats"
	"testing"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
	"github.com/mudssky/jobloom/go/internal/conformance"
)

func open(t *testing.T, cfg sqlite.Config) *sqlite.Backend {
	t.Helper()
	db, err := sqlite.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func fixture(t *testing.T) conformance.Fixture {
	t.Helper()
	cfg := sqlite.Config{DSN: filepath.Join(t.TempDir(), "queue.db"), Naming: jl.DatabaseNamingConfig{TablePrefix: "tenant_"}, AutoMigrate: true}
	a := open(t, cfg)
	cfg.AutoMigrate = false
	seed := conformance.SQLDispatchSeed(cfg.Naming, jl.BackendModeSQLite, func(stmt string, args ...any) {
		execute(t, a.DB(), stmt, args...)
	}, func(d claimstats.Due) {
		rows, err := a.DB().QueryContext(t.Context(), "EXPLAIN QUERY PLAN "+d.Statement, d.Args...)
		must(t, err)
		defer rows.Close()
		var plan string
		for rows.Next() {
			var i, j, k int
			var line string
			must(t, rows.Scan(&i, &j, &k, &line))
			plan += line
		}
		must(t, rows.Err())
		if !strings.Contains(plan, "schedules_seek") || strings.Contains(plan, "TEMP B-TREE") {
			t.Fatal("missing SQLite due index", plan)
		}
		t.Log("due plan:", plan)
	})
	return conformance.Fixture{Store: a, Peer: open(t, cfg), DispatchSeed: seed, StepCount: func(id string) int {
		var n int
		must(t, a.DB().QueryRowContext(t.Context(), "SELECT count(*) FROM tenant_job_steps WHERE job_id=?", id).Scan(&n))
		return n
	}, SeedToken: func(id string, token int64) {
		execute(t, a.DB(), "UPDATE tenant_jobs SET fencing_token=? WHERE status='pending' AND id=?", token, id)
	}}
}
func TestConformance(t *testing.T) {
	t.Parallel()
	t.Run("Backend", func(t *testing.T) {
		t.Parallel()
		conformance.RunBackendConformance(t, fixture)
	})
	t.Run("Runtime", func(t *testing.T) {
		t.Parallel()
		conformance.RunRuntimeConformance(t, fixture)
	})
	t.Run("Storage", func(t *testing.T) {
		t.Parallel()
		conformance.RunStorageChecks(t, fixture)
	})
	t.Run("HTTP", func(t *testing.T) {
		t.Parallel()
		conformance.RunHTTPConformance(t, fixture)
	})
}
