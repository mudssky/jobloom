package main

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openHost(t *testing.T, path string, check probe) (*jl.Loom, policies) {
	t.Helper()
	db, err := sqlite.Open(t.Context(), sqlite.Config{DSN: path, AutoMigrate: true})
	must(t, err)
	t.Cleanup(func() { must(t, db.Close()) })
	app, err := register(t.Context(), db, check)
	must(t, err)
	return app, policies{db.DB()}
}

func tick(t *testing.T, app *jl.Loom) {
	t.Helper()
	r, err := app.TriggerScheduleNow(t.Context(), dispatcher)
	must(t, err)
	if r.Status != jl.ScheduleRunCompleted {
		t.Fatal(r.Status)
	}
}

// A new process must reload policy state, not seed its stale startup snapshot.
func TestRestartAfterRemoval(t *testing.T) {
	const key = "JOBLOOM_EXAMPLE_RESTART_DB"
	path := os.Getenv(key)
	child := path != ""
	if !child {
		path = filepath.Join(t.TempDir(), "probe.db")
	}
	ctx := t.Context()
	app, p := openHost(t, path, func(context.Context, string) (bool, error) {
		return false, errors.New("removed source resurrected")
	})
	if child {
		if err := p.create(ctx, "catalog", time.Minute); !errors.Is(err, errStale) {
			t.Fatalf("stale initial seed: %v", err)
		}
		if err := p.replace(ctx, "catalog", 1, time.Minute); !errors.Is(err, errStale) {
			t.Fatalf("stale update: %v", err)
		}
		tick(t, app)
		return
	}
	must(t, p.create(ctx, "catalog", time.Minute))
	must(t, p.remove(ctx, "catalog", 1))
	must(t, p.db.Close())
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRestartAfterRemoval$")
	cmd.Env = append(os.Environ(), key+"="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("restart: %v: %s", err, out)
	}
}

func TestRemovalDuringProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "probe.db")
	started, release := make(chan struct{}), make(chan struct{})
	app, p := openHost(t, path, func(ctx context.Context, name string) (bool, error) {
		close(started)
		select {
		case <-release:
			return true, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	})
	other, editor := openHost(t, path, func(context.Context, string) (bool, error) { return false, nil })
	must(t, p.create(ctx, "catalog", time.Minute))
	done := make(chan error, 1)
	go func() {
		r, err := app.TriggerScheduleNow(ctx, dispatcher)
		if err == nil && r.Status != jl.ScheduleRunCompleted {
			err = errors.New("scan failed")
		}
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := other.TriggerScheduleNow(ctx, dispatcher); !errors.Is(err, jl.ErrScheduleAlreadyRunning) {
		t.Fatalf("overlapping dispatch: %v", err)
	}
	must(t, editor.remove(ctx, "catalog", 1))
	must(t, editor.replace(ctx, "catalog", 2, time.Hour))
	must(t, editor.pause(ctx, "catalog", 3, true))
	close(release)
	must(t, <-done)
	var present sql.NullBool
	must(t, p.db.QueryRowContext(ctx, "SELECT present FROM source_policy WHERE name='catalog'").Scan(&present))
	if present.Valid {
		t.Fatal("old callback wrote into the new source")
	}
	must(t, editor.pause(ctx, "catalog", 3, false))
	tick(t, other)
	must(t, p.db.QueryRowContext(ctx, "SELECT present FROM source_policy WHERE name='catalog'").Scan(&present))
	if !present.Valid || present.Bool {
		t.Fatal("recreated source not probed")
	}
}

func TestPauseExpiryAndEdit(t *testing.T) {
	ctx := t.Context()
	_, p := openHost(t, filepath.Join(t.TempDir(), "probe.db"), func(context.Context, string) (bool, error) { return false, nil })
	must(t, p.create(ctx, "catalog", time.Minute))
	first, err := p.claim(ctx)
	must(t, err)
	must(t, p.pause(ctx, first.name, first.revision, true))
	must(t, p.finish(ctx, first, true)) // Pause does not cancel an admitted probe.
	must(t, p.replace(ctx, first.name, first.revision, time.Hour))
	if _, err := p.claim(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("period change resumed a paused source: %v", err)
	}
	must(t, p.pause(ctx, first.name, 2, false))
	old, err := p.claim(ctx)
	must(t, err)
	// Model a process stopping after admission, without waiting for a real timeout.
	_, err = p.db.ExecContext(ctx, "UPDATE source_policy SET lease_end_s=unixepoch()")
	must(t, err)
	if err := p.finish(ctx, old, true); !errors.Is(err, errStale) {
		t.Fatalf("expired claim: %v", err)
	}
	fresh, err := p.claim(ctx)
	must(t, err)
	if err := p.finish(ctx, old, true); !errors.Is(err, errStale) {
		t.Fatalf("superseded claim: %v", err)
	}
	must(t, p.replace(ctx, fresh.name, fresh.revision, time.Minute))
	if err := p.finish(ctx, fresh, true); !errors.Is(err, errStale) {
		t.Fatalf("edited claim: %v", err)
	}
}

// JobLoom's dispatcher revision is independent of the host's per-source revision.
func TestDispatcherRevision(t *testing.T) {
	ctx := t.Context()
	app, _ := openHost(t, filepath.Join(t.TempDir(), "probe.db"), func(context.Context, string) (bool, error) {
		return true, nil
	})
	db := app.Backend()
	first, err := db.GetSchedule(ctx, dispatcher)
	must(t, err)
	handler := func(context.Context) (string, error) { return "", nil }
	same, err := app.RegisterSchedule(ctx, first.ScheduleDef, handler)
	must(t, err)
	if same.Revision != first.Revision || !same.NextRunAt.Equal(*first.NextRunAt) {
		t.Fatal("identical registration changed the cursor")
	}
	paused, err := db.PauseSchedule(ctx, dispatcher)
	must(t, err)
	edited, err := app.RegisterSchedule(ctx, jl.Every(dispatcher, time.Minute), handler)
	must(t, err)
	if !edited.Paused || edited.Revision != paused.Revision+1 {
		t.Fatal("edit lost pause or did not revise definition")
	}
	_, err = db.ResumeSchedule(ctx, dispatcher)
	must(t, err)
	// Use a due instant, not a future one: only the wrong revision can reject the claim.
	now, err := db.Now(ctx)
	must(t, err)
	due, next := now.Add(-time.Minute), now.Add(time.Minute)
	current, err := db.UpsertSchedule(ctx, first.ScheduleDef, &due)
	must(t, err)
	req := jl.ScheduleClaim{ScheduleID: dispatcher, InstanceID: "worker", TriggerSource: jl.TriggerSchedule,
		ExpectedRevision: first.Revision, ScheduledFor: &due, NextRunAt: &next, LeaseDuration: time.Minute}
	if _, err := db.ClaimScheduleRun(ctx, req); !errors.Is(err, jl.ErrInvalidTransition) {
		t.Fatalf("stale dispatcher claim: %v", err)
	}
	req.ExpectedRevision = current.Revision
	r, err := db.ClaimScheduleRun(ctx, req)
	must(t, err)
	_, err = db.FinishScheduleRun(ctx, r.Owner(), jl.ScheduleRunCompleted, "", "")
	must(t, err)
	if _, err := db.FinishScheduleRun(ctx, r.Owner(), jl.ScheduleRunCompleted, "late", ""); !errors.Is(err, jl.ErrFencingMismatch) {
		t.Fatalf("late finish: %v", err)
	}
}
