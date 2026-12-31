// Command dynamic_schedule uses a single durable tick to probe a changing set
// of host-owned sources. No SDK schedule is created for an individual source.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
)

const dispatcher = "source.scan"

type probe func(context.Context, string) (bool, error)

func register(ctx context.Context, db *sqlite.Backend, check probe) (*jl.Loom, error) {
	if _, err := db.DB().ExecContext(ctx, schema); err != nil {
		return nil, err
	}
	app := jl.New(jl.WithBackend(db))
	p := policies{db.DB()}
	_, err := app.RegisterSchedule(ctx, jl.Every(dispatcher, time.Second), p.scan(check))
	return app, err
}

func (p policies) scan(check probe) jl.ScheduleHandler {
	return func(ctx context.Context) (string, error) {
		// Bound both the number of admissions and time spent in a single probe.
		for range 8 {
			c, err := p.claim(ctx)
			if errors.Is(err, sql.ErrNoRows) {
				break
			}
			if err != nil {
				return "", errors.New("claim failed")
			}
			limited, cancel := context.WithTimeout(ctx, 2*time.Second)
			present, err := check(limited, c.name)
			deadlineErr := limited.Err()
			cancel()
			if err != nil || deadlineErr != nil {
				// Leave the claim to expire; do not put raw source errors in Ops.
				return "", errors.New("probe failed")
			}
			if err := p.finish(ctx, c, present); err != nil && !errors.Is(err, errStale) {
				return "", errors.New("save failed")
			}
		}
		return "scan complete", nil
	}
}

func run(ctx context.Context) error {
	dir, err := os.MkdirTemp("", "dynamic-schedule-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	manifest := filepath.Join(dir, "catalog.json")
	if err := os.WriteFile(manifest, []byte(`{"articles":[]}`), 0600); err != nil {
		return err
	}
	db, err := sqlite.Open(ctx, sqlite.Config{DSN: filepath.Join(dir, "probe.db"), AutoMigrate: true})
	if err != nil {
		return err
	}
	defer db.Close()
	app, err := register(ctx, db, func(_ context.Context, name string) (bool, error) {
		// The policy stores a logical name, never an arbitrary path.
		if name != "catalog" {
			return false, errors.New("unknown source")
		}
		_, err := os.Stat(manifest)
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil {
		return err
	}
	p := policies{db.DB()}
	if err := p.create(ctx, "catalog", time.Minute); err != nil {
		return err
	}
	// Run a single tick for the CLI demo. A service calls app.Start(ctx).
	r, err := app.TriggerScheduleNow(ctx, dispatcher)
	if err != nil {
		return err
	}
	if r.Status != jl.ScheduleRunCompleted {
		return fmt.Errorf("scan: %s", r.Status)
	}
	var present bool
	var revision int64
	if err := db.DB().QueryRowContext(ctx, "SELECT present, revision FROM source_policy WHERE name='catalog'").Scan(&present, &revision); err != nil {
		return err
	}
	fmt.Printf("catalog: present=%t\n", present)
	return p.remove(ctx, "catalog", revision)
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
