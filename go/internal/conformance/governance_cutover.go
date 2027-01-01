package conformance

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/contracts"
)

// LegacyRows is implemented by pgx.Rows and database/sql.Rows.
type LegacyRows interface {
	Next() bool
	Scan(...any) error
	Err() error
}

// LegacyWriterCheck performs the previous 0003 writer's exact opening
// barrier against a fresh connection, including immutable checksums and
// rejection of a fourth row. It never pretends to evict an existing writer.
func LegacyWriterCheck(rows LegacyRows, pg bool) error { return previousLedger(rows, pg, 3) }

// PreDispatchWriterCheck checks the four immutable pre-dispatch revisions
// using the previous writer's bounded read, including its rejection row.
func PreDispatchWriterCheck(rows LegacyRows, pg bool) error { return previousLedger(rows, pg, 4) }

func previousLedger(rows LegacyRows, pg bool, count int) error {
	sources := []string{contracts.SQLite, contracts.SQLite0002, contracts.SQLite0003, contracts.SQLite0004, contracts.SQLite0005}
	if pg {
		sources = []string{contracts.Postgres, contracts.Postgres0002, contracts.Postgres0003, contracts.Postgres0004, contracts.Postgres0005}
	}
	for i, v := range []string{"0001", "0002", "0003", "0004", "0005"}[:count] {
		var version, sum string
		if !rows.Next() || rows.Scan(&version, &sum) != nil {
			return jl.ErrBackendUnavailable
		}
		hash := sha256.Sum256([]byte(sources[i]))
		if version != v || sum != hex.EncodeToString(hash[:]) {
			return jl.ErrInvalidTransition
		}
	}
	if rows.Next() {
		return jl.ErrInvalidTransition
	}
	if rows.Err() != nil {
		return jl.ErrBackendUnavailable
	}
	return nil
}

// RunSQLCutover verifies that a read-only handle never upgrades and that
// a real migrated consumer preserves a previous receipt and exact proof.
func RunSQLCutover(t *testing.T, oldWriter func() error, open func(readOnly bool) (jl.Backend, error)) {
	t.Helper()
	s := &scenario{t, Fixture{}, t.Context()}
	s.check(oldWriter())
	_, err := open(true)
	s.code(err, "invalid_state_transition")
	s.check(oldWriter())
	s.Store, err = open(false)
	s.check(err)
	s.Peer, err = open(true)
	s.check(err)
	_, err = s.governance().PauseQueue(s.ctx, "default")
	s.check(err)
	s.code(oldWriter(), "invalid_state_transition")
	s.claim("a", 1)
	_, err = s.governance().ResumeQueue(s.ctx, "default")
	s.check(err)
	receipt := s.enqueue(jl.EnqueueRequest{SubmissionID: "kept"})
	s.want(receipt.Deduplicated && receipt.Job.ID == "j" && receipt.Job.FencingToken == 9007199254740993, "existing SQL receipt changed")
	rl, err := s.limits().GetResourceLimit(s.ctx, "A")
	s.check(err)
	s.want(rl != nil && rl.NextAllowedAt == nil && rl.CooldownUntil == nil, "migration failed to distinguish pacing from cooldown")
	c := s.reserve("default", 1, time.Minute)
	s.want(len(c) == 1 && c[0].Job.ID == "j" && c[0].Job.FencingToken == 9007199254740994 && c[0].Job.Attempts == 1 &&
		c[0].Job.ExecutionTimeout == nil && c[0].Job.ExpiresAt == nil && c[0].Attempt.ExecutionDeadline == nil, "cutover changed token or enabled time bounds")
	s.complete(c[0])
	s.timeline("j", true, 0)
	readApp := jl.New(jl.WithBackend(s.Peer), jl.WithMaintenance(time.Second, jl.RetentionPolicy{Jobs: time.Second}))
	s.code(readApp.Start(s.ctx), "forbidden")
	_, err = s.controls().PauseQueue(s.ctx, "default")
	s.code(err, "forbidden")
	_, err = s.controls().ExpireJobs(s.ctx, 1)
	s.code(err, "forbidden")
	_, err = s.controls().ReplayDeadJobs(s.ctx, jl.ReplayRequest{Targets: []jl.ReplayTarget{{ID: "j", FencingToken: 1}}})
	s.code(err, "forbidden")
}
