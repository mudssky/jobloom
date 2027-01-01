package sqlite_test

import (
	"path/filepath"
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
	return conformance.Fixture{Store: a, Peer: open(t, cfg), SeedToken: func(id string, token int64) {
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
