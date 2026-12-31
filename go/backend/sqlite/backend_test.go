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
	return conformance.Fixture{Store: a, Peer: open(t, cfg)}
}
func TestConformance(t *testing.T) {
	conformance.RunBackendConformance(t, fixture)
	conformance.RunRuntimeConformance(t, fixture)
	conformance.RunStorageChecks(t, fixture)
	conformance.RunHTTPConformance(t, fixture)
}
