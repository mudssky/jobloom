package main

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// These are application tables, not a second view of JobLoom's schema.
// Keep tombstones: resetting a reused name to revision 1 would admit old work.
const schema = `
CREATE TABLE IF NOT EXISTS source_policy (
	name TEXT PRIMARY KEY,
	revision INTEGER NOT NULL DEFAULT 1,
	period_s INTEGER CHECK (period_s > 0),
	paused INTEGER NOT NULL DEFAULT 0,
	due_s INTEGER NOT NULL,
	claim_no INTEGER NOT NULL DEFAULT 0,
	lease_end_s INTEGER NOT NULL DEFAULT 0,
	present INTEGER
) STRICT;
CREATE INDEX IF NOT EXISTS source_due ON source_policy(due_s, name)
	WHERE period_s IS NOT NULL AND paused=0;`

type policies struct{ db *sql.DB }
type claim struct {
	name             string
	revision, number int64
}

var errStale = errors.New("stale policy or claim")

func changed(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return errStale
	}
	return err
}

func (p policies) create(ctx context.Context, name string, period time.Duration) error {
	if period <= 0 || period%time.Second != 0 {
		return errors.New("expected positive whole seconds")
	}
	return changed(p.db.ExecContext(ctx, `INSERT INTO source_policy(name, period_s, due_s)
		VALUES (?, ?, unixepoch()) ON CONFLICT(name) DO NOTHING`, name, period/time.Second))
}

// replace handles both a period edit and explicit re-creation of a tombstone.
// Preserve an existing pause. A stale configuration snapshot must not resurrect a source.
func (p policies) replace(ctx context.Context, name string, revision int64, period time.Duration) error {
	if period <= 0 || period%time.Second != 0 {
		return errors.New("expected positive whole seconds")
	}
	return changed(p.db.ExecContext(ctx, `UPDATE source_policy SET period_s=?, due_s=unixepoch(),
		revision=revision+1, lease_end_s=0, present=NULL WHERE name=? AND revision=?`, period/time.Second, name, revision))
}

func (p policies) remove(ctx context.Context, name string, revision int64) error {
	return changed(p.db.ExecContext(ctx, `UPDATE source_policy SET period_s=NULL, paused=0,
		revision=revision+1, lease_end_s=0, present=NULL
		WHERE name=? AND revision=? AND period_s IS NOT NULL`, name, revision))
}

// A pause affects admission only, not an already running probe.
func (p policies) pause(ctx context.Context, name string, revision int64, paused bool) error {
	return changed(p.db.ExecContext(ctx, `UPDATE source_policy SET paused=?
		WHERE name=? AND revision=? AND period_s IS NOT NULL`, paused, name, revision))
}

// A single SQLite statement claims one due source. No transaction spans the probe.
func (p policies) claim(ctx context.Context) (claim, error) {
	var c claim
	err := p.db.QueryRowContext(ctx, `UPDATE source_policy SET claim_no=claim_no+1,
		lease_end_s=unixepoch()+10 WHERE name=(
			SELECT name FROM source_policy WHERE period_s IS NOT NULL AND paused=0
			AND due_s<=unixepoch() AND lease_end_s<=unixepoch() ORDER BY due_s, name LIMIT 1
		) RETURNING name, revision, claim_no`).Scan(&c.name, &c.revision, &c.number)
	return c, err
}

// Revision fences edits; claim_no fences a retry within the same revision.
func (p policies) finish(ctx context.Context, c claim, present bool) error {
	return changed(p.db.ExecContext(ctx, `UPDATE source_policy
		SET present=?, due_s=unixepoch()+period_s, lease_end_s=0
		WHERE name=? AND revision=? AND claim_no=? AND lease_end_s>unixepoch()`,
		present, c.name, c.revision, c.number))
}
