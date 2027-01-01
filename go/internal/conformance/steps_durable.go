package conformance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/contracts"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

// RunLostStepReply uses the regular handler path. Only the owner operations
// go through the fault link so a later settlement cannot hide the result.
func RunLostStepReply(t *testing.T, f Fixture, writer jl.StepStore, arm func()) {
	t.Helper()
	s := &scenario{t, f, t.Context()}
	id := s.enqueue(jl.EnqueueRequest{}).Job.ID
	client := &struct {
		jl.Backend
		jl.StepStore
	}{s.Store, writer}
	calls := 0
	l := jl.New(jl.WithBackend(client), jl.WithLeaseDuration(time.Second))
	s.check(l.RegisterJob("fetch", func(ctx context.Context, _ *jl.Job) error {
		_, err := jl.Step(ctx, "parse@v1", func(context.Context) (string, error) {
			calls++
			arm()
			return "跨语言🌱", nil
		})
		return err
	}))
	n, err := l.RunOnce(s.ctx, "", 1)
	s.want(n == 0 && errors.Is(err, jl.ErrOutcomeUnknown), "uncertain step became an acknowledged settlement")
	j := s.job(id)
	s.want(j.Status == jl.JobStatusRunning && j.Attempts == 1 && j.LockedUntil != nil, "receipt loss spent a retry or removed ownership")
	p := jl.StepProof{JobID: j.ID, AttemptID: j.ActiveAttemptID, FencingToken: j.FencingToken}
	raw, err := s.Peer.(jl.StepStore).LoadStep(s.ctx, p, "parse@v1")
	s.check(err)
	s.want(string(raw) == `"跨语言🌱"`, "lost acknowledgement hid a committed value")
	// Only natural lease rescue, not the unknown acknowledgement, allows
	// the successor to run on the same authority.
	s.at(*j.LockedUntil)
	_, err = s.Peer.RescueExpiredLeases(s.ctx)
	s.check(err)
	s.runStepHandler(s.Peer, func(ctx context.Context, j *jl.Job) error {
		value, err := jl.Step(ctx, "parse@v1", func(context.Context) (string, error) { calls++; return "wrong", nil })
		s.check(err)
		s.want(value == "跨语言🌱", "reconciliation changed result")
		return nil
	})
	s.want(calls == 1 && s.job(id).Status == jl.JobStatusCompleted && s.timeline(id, true, 1)[0].ReusedAttempt == 2, "uncertain write replayed")
}

// RunSQLStepDeadline holds a real mutation inside Exec until its owner expires.
// The transaction is still open, so a late INSERT or UPDATE must roll back.
func RunSQLStepDeadline(t *testing.T, f Fixture, db sqlstore.DB, cfg sqlstore.Config) {
	s := &scenario{t, f, t.Context()}
	transport := &faultDB{DB: db}
	writer, err := sqlstore.Open(t.Context(), transport, cfg)
	s.check(err)
	timeout := 250 * time.Millisecond
	for _, reuse := range []bool{true, false} {
		req := jl.EnqueueRequest{MaxAttempts: 3}
		if !reuse {
			req.ExecutionTimeout = &timeout
		}
		id := s.enqueue(req).Job.ID
		if reuse {
			old := s.claim("a", 1, id)[0]
			s.check(s.Store.(jl.StepStore).CommitStep(s.ctx, old.StepProof(), "x@v1", []byte("1"), ""))
			now := s.now()
			s.fail(old, &now)
		}
		lease := time.Second
		if reuse {
			lease = timeout
		}
		claims, err := s.Store.Claim(s.ctx, jl.ClaimRequest{WorkerID: "b", Limit: 1, LeaseDuration: lease})
		s.check(err)
		c := claims[0]
		transport.afterStepWrite = func() {
			transport.afterStepWrite = nil
			s.at(*c.Job.LockedUntil)
		}
		if reuse {
			_, err = writer.LoadStep(s.ctx, c.StepProof(), "x@v1")
		} else {
			err = writer.CommitStep(s.ctx, c.StepProof(), "x@v1", []byte("2"), "")
		}
		s.code(err, "fencing_mismatch")
		s.want(transport.afterStepWrite == nil, "mutation did not reach the delayed driver")
		if reuse {
			s.want(s.timeline(id, true, 1)[0].ReusedAt == nil, "expired reuse persisted")
		} else {
			s.timeline(id, true, 0)
		}
	}
}

// RunSQLStepFaults drops the real driver acknowledgement only after COMMIT.
func RunSQLStepFaults(t *testing.T, f Fixture, db sqlstore.DB, cfg sqlstore.Config) {
	t.Helper()
	transport := &faultDB{DB: db}
	writer, err := sqlstore.Open(t.Context(), transport, cfg)
	if err != nil {
		t.Fatal(err)
	}
	RunLostStepReply(t, f, writer, func() { transport.after = "step" })
	if transport.submissions != 2 || transport.committed != 2 || transport.after != "" {
		t.Fatal("expected one lookup and exactly one submitted checkpoint")
	}
}

// SeedPreStepSQL creates a genuine revision 0005 with retained M9 work.
func SeedPreStepSQL(pg bool, exec func(string, ...any)) {
	SeedPreDispatchSQL(pg, exec)
	source := contracts.SQLite0005
	var at any = int64(1000)
	if pg {
		source, at = contracts.Postgres0005, time.UnixMilli(1000).UTC()
	}
	exec(source)
	digest := sha256.Sum256([]byte(source))
	exec("INSERT INTO jobloom_schema_migrations(version,checksum,applied_at) VALUES ('0005',$1,$2)", hex.EncodeToString(digest[:]), at)
}

// PreStepWriterCheck implements the five-revision M9 opening barrier.
func PreStepWriterCheck(rows LegacyRows, pg bool) error { return previousLedger(rows, pg, 5) }

// RunStepCutover verifies the offline barrier, including an old writer on a
// fresh connection and no backfilled checkpoint on an existing Job.
func RunStepCutover(t *testing.T, legacy func(operation string) error, open func(readOnly bool) (jl.Backend, error)) {
	t.Helper()
	s := &scenario{t, Fixture{}, t.Context()}
	s.check(legacy("claim"))
	_, err := open(true)
	s.code(err, "invalid_state_transition")
	s.check(legacy("claim"))
	s.Store, err = open(false)
	s.check(err)
	s.code(legacy("claim"), "invalid_state_transition")
	s.Peer, err = open(true)
	s.check(err)
	x, err := s.Peer.GetJob(s.ctx, "x")
	s.check(err)
	s.want(x.ID == "x" && x.FencingToken == 1 && x.Status == jl.JobStatusCompleted, "lost pre-step Job")
	s.timeline(x.ID, true, 0)
	s.timeline("gone", false, 0)
	reader := s.Peer.(jl.StepStore)
	_, err = reader.LoadStep(s.ctx, jl.StepProof{JobID: x.ID}, "x@v1")
	s.code(err, "forbidden")
	s.code(reader.CommitStep(s.ctx, jl.StepProof{JobID: x.ID}, "x@v1", []byte("0"), ""), "forbidden")
	id := s.enqueue(jl.EnqueueRequest{}).Job.ID
	c := s.claim("a", 1, id)[0]
	s.check(s.Store.(jl.StepStore).CommitStep(s.ctx, c.StepProof(), "x@v1", []byte("0"), ""))
	s.timeline(id, true, 1)
}
