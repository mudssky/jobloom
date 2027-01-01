package sqlite

import (
	"path/filepath"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

func TestC75SQLiteDispatchLostReply(t *testing.T) {
	ctx := t.Context()
	cfg := Config{DSN: filepath.Join(t.TempDir(), "ack.db"), AutoMigrate: true}
	a, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	cfg.AutoMigrate = false
	other, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	p := pool{runner: runner{a.db}, db: a.db, key: cfg.DSN, local: make(writeSlot, 1), timeout: 5 * time.Second}
	seed := conformance.SQLDispatchSeed(cfg.Naming, jl.BackendModeSQLite, func(stmt string, args ...any) {
		if _, err := a.db.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}, nil)
	conformance.RunSQLDispatchFaults(t, conformance.Fixture{Store: a, Peer: other, DispatchSeed: seed}, p, sqlstore.Config{Mode: jl.BackendModeSQLite})
}
