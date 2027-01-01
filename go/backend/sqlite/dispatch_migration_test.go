package sqlite_test

import (
	"database/sql"
	"testing"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
	"github.com/mudssky/jobloom/go/internal/conformance"
)

func TestC76SQLiteDispatchCutover(t *testing.T) { runCutover(t, false) }

func TestC88SQLiteStepCutover(t *testing.T) { runCutover(t, true) }

func runCutover(t *testing.T, steps bool) {
	seed, checkLegacy, run := conformance.SeedPreDispatchSQL, conformance.PreDispatchWriterCheck, conformance.RunDispatchCutover
	if steps {
		seed, checkLegacy, run = conformance.SeedPreStepSQL, conformance.PreStepWriterCheck, conformance.RunStepCutover
	}

	cfg := config(t)
	ctx := t.Context()
	db := raw(t, cfg.DSN)
	seed(false, func(stmt string, args ...any) { execute(t, db, stmt, args...) })
	must(t, db.Close())
	legacy := func(_ string) error {
		previous, err := sql.Open("sqlite", cfg.DSN)
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		defer previous.Close()
		rows, err := previous.QueryContext(ctx, "SELECT version,checksum FROM jobloom_schema_migrations ORDER BY version LIMIT 6")
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		defer rows.Close()
		return checkLegacy(rows, false)
	}
	run(t, legacy, func(ro bool) (jl.Backend, error) {
		cfg.ReadOnly, cfg.AutoMigrate = ro, !ro
		b, err := sqlite.Open(ctx, cfg)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = b.Close() })
		var latest string
		must(t, b.DB().QueryRow("SELECT max(version) FROM jobloom_schema_migrations").Scan(&latest))
		if latest != "0006" {
			t.Fatal("wrong storage revision")
		}
		return b, nil
	})
}
