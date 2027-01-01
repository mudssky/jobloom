package postgres

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/conformance"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

func TestC76PostgresDispatchCutover(t *testing.T) { runCutover(t, false) }

func TestC88PostgresStepCutover(t *testing.T) { runCutover(t, true) }

func runCutover(t *testing.T, steps bool) {
	seed, checkLegacy, run := conformance.SeedPreDispatchSQL, conformance.PreDispatchWriterCheck, conformance.RunDispatchCutover
	if steps {
		seed, checkLegacy, run = conformance.SeedPreStepSQL, conformance.PreStepWriterCheck, conformance.RunStepCutover
	}

	cfg, c := namespace(t)
	ctx := t.Context()
	cfg.Naming.TablePrefix = "jobloom_"
	if _, err := c.Exec(ctx, "SET search_path TO "+pgx.Identifier{cfg.Naming.Schema}.Sanitize()); err != nil {
		t.Fatal("cannot select test schema")
	}
	seed(true, func(stmt string, args ...any) {
		if _, err := c.Exec(ctx, stmt, args...); err != nil {
			t.Fatal("legacy dispatch fixture failed", err)
		}
	})
	legacy := func(_ string) error {
		previous, err := pgx.Connect(ctx, searchPath(t, cfg).DSN)
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		defer closeSession(previous)
		rows, err := previous.Query(ctx, "SELECT version,checksum FROM jobloom_schema_migrations ORDER BY version LIMIT 6")
		if err != nil {
			return jl.ErrBackendUnavailable
		}
		defer rows.Close()
		return checkLegacy(rows, true)
	}
	run(t, legacy, func(ro bool) (jl.Backend, error) {
		cfg.ReadOnly, cfg.AutoMigrate = ro, !ro
		b, err := Open(ctx, cfg)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = b.Close() })
		var latest string
		if c.QueryRow(ctx, "SELECT max(version) FROM jobloom_schema_migrations").Scan(&latest) != nil || latest != "0006" {
			t.Fatal("wrong storage revision")
		}
		return b, nil
	})
}

func TestC75PostgresDispatchLostReply(t *testing.T) { runSQLFault(t, conformance.RunSQLDispatchFaults) }

func TestC86PostgresStepDeadline(t *testing.T) { runSQLFault(t, conformance.RunSQLStepDeadline) }

func TestC87PostgresStepLostReply(t *testing.T) { runSQLFault(t, conformance.RunSQLStepFaults) }

func runSQLFault(t *testing.T, run func(*testing.T, conformance.Fixture, sqlstore.DB, sqlstore.Config)) {
	cfg, c := namespace(t)
	a := openTest(t, cfg)
	cfg.AutoMigrate = false
	peer := openTest(t, cfg)
	seed := conformance.SQLDispatchSeed(cfg.Naming, jl.BackendModePostgres, func(stmt string, args ...any) {
		if _, err := c.Exec(t.Context(), stmt, args...); err != nil {
			t.Fatal(err)
		}
	}, nil)
	db := database{conn{a.pool}, a.pool}
	run(t, conformance.Fixture{Store: a, Peer: peer, DispatchSeed: seed}, db, sqlstore.Config{Mode: jl.BackendModePostgres, Naming: cfg.Naming})
}

func TestRejectUnrepresentableDispatchInput(t *testing.T) {
	ctx := t.Context()
	f := fixture(t)
	app := jl.New(jl.WithBackend(f.Store), jl.WithDispatchPolicy("fixture", func(context.Context, jl.DispatchAuthorization) error { return nil }))
	d := jl.ScheduleDeclaration{Definition: jl.Every("s", time.Minute), Target: jl.DispatchTarget{Queue: "q", JobType: "send", Payload: json.RawMessage(`{"v":"\u0000"}`)}}
	reject := func(err error) {
		t.Helper()
		if !jl.IsCode(err, "invalid_argument") {
			t.Fatal("unsupported JSONB target was not rejected at admission", err)
		}
	}
	_, err := app.DeclareSchedule(ctx, d)
	reject(err)
	if _, err = f.Peer.GetSchedule(ctx, "s"); !jl.IsCode(err, "not_found") {
		t.Fatal("invalid declaration persisted")
	}
	valid := d
	valid.Target.Payload = json.RawMessage(`{"v":"ok"}`)
	v, err := app.DeclareSchedule(ctx, valid)
	if err != nil {
		t.Fatal(err)
	}
	d.ExpectedRevision = v.Revision
	_, err = app.DeclareSchedule(ctx, d)
	reject(err)
	s, err := f.Peer.GetSchedule(ctx, "s")
	if err != nil || s.Revision != 1 || s.Target == nil || string(s.Target.Payload) != string(valid.Target.Payload) || !s.NextRunAt.Equal(*v.Schedule.NextRunAt) {
		t.Fatal("invalid replacement changed prior declaration")
	}
	for _, payload := range []string{`{"v":"\u0000"}`, `1e1000000`} {
		d.Target.Payload = json.RawMessage(payload)
		_, err = app.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "fetch", Items: []jl.SubmitRunItem{{}}, OnFinish: &jl.RunFinishPolicy{Target: d.Target}})
		reject(err)
	}
	runs, err := f.Peer.ListRuns(ctx, jl.RunFilter{})
	if err != nil || len(runs) != 0 {
		t.Fatal("invalid finish left a parent")
	}
	jobs, err := f.Peer.ListJobs(ctx, jl.JobFilter{})
	if err != nil || len(jobs) != 0 {
		t.Fatal("invalid finish admitted members")
	}
}
