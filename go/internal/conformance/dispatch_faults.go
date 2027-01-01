package conformance

import (
	"context"
	"errors"
	"strings"
	"testing"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

// DispatchFaults injects only at a marked mutation. Reconnect must wait for
// the original handle to recover; the driver never retries an unknown write.
type DispatchFaults struct {
	Writer    jl.Backend
	Arm       func(operation string)
	Reconnect func()
	Verify    func()
	Precommit func(operation string)
}

// RunDispatchFaults is the durable C75 driver. All visibility checks use
// handles independent of the one losing its post-commit acknowledgement.
func RunDispatchFaults(t *testing.T, f Fixture, fault DispatchFaults) {
	s := &scenario{t, f, t.Context()}
	r := s.submitFinish(finishRequest())
	st := s.install(declaration("s"), s.now(), false)
	req := automatic(st, nil)
	store := fault.Writer.(jl.DispatchStore)
	if fault.Precommit != nil {
		fault.Precommit("dispatch")
		_, err := store.DispatchSchedule(s.ctx, req)
		s.code(err, "backend_unavailable")
		s.want(len(s.deliveries("s")) == 0 && s.scheduleState("s").NextRunAt.Equal(*st.NextRunAt), "failed dispatch moved cursor")
		s.totals(1, 1)
	}
	fault.Arm("dispatch")
	_, err := store.DispatchSchedule(s.ctx, req)
	s.code(err, "outcome_unknown")
	_, err = s.Peer.(jl.DispatchStore).DispatchSchedule(s.ctx, req)
	s.code(err, "invalid_state_transition")
	fault.Reconnect()
	c := s.oneClaim("default")
	finish := func() error {
		_, err := fault.Writer.Complete(s.ctx, c.Job.ID, c.Attempt.ID, c.Job.FencingToken, nil)
		return err
	}
	if fault.Precommit != nil {
		fault.Precommit("finish")
		s.code(finish(), "backend_unavailable")
		s.want(s.job(c.Job.ID).Status == jl.JobStatusRunning && s.state(r.ID).Status == jl.RunStatusRunning && len(s.finishes(r.ID).Finishes) == 0, "failed finish left a partial settlement")
		s.totals(2, 1)
	}
	fault.Arm("finish")
	s.code(finish(), "outcome_unknown")
	fault.Reconnect()
	rows, err := store.ListScheduleDeliveries(s.ctx, "s", jl.Page{})
	s.check(err)
	s.want(len(rows) == 1 && len(s.deliveries("s")) == 1 && rows[0].ScheduledFor.Equal(*st.NextRunAt) && s.scheduleState("s").NextRunAt.Equal(*req.NextRunAt) &&
		s.job(rows[0].JobID).Status == jl.JobStatusPending, "lost delivery or duplicate admission")
	s.assertFinish(r.ID, 1, jl.RunStatusCompleted, jl.DispatchEnqueued)
	s.totals(3, 1)
	fault.Verify()
}

// The real driver still executes every statement and the physical commit.
// Before-commit failures are injected after the final state update; the
// SDK must roll the transaction back, including its already inserted Job.
type faultDB struct {
	sqlstore.DB
	afterStepWrite                 func()
	pre                            string
	after                          string
	submissions, rolled, committed int
}
type faultTx struct {
	sqlstore.Tx
	owner     *faultDB
	committed bool
}

func (d *faultDB) Begin(ctx context.Context) (sqlstore.Tx, error) {
	d.submissions++
	tx, err := d.DB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &faultTx{Tx: tx, owner: d}, nil
}
func (tx *faultTx) Exec(ctx context.Context, stmt string, args ...any) (int64, error) {
	n, err := tx.Tx.Exec(ctx, stmt, args...)
	if tx.owner.afterStepWrite != nil && err == nil && n == 1 && strings.Contains(stmt, "job_steps") {
		tx.owner.afterStepWrite()
	}
	if marker := tx.owner.pre; err == nil && marker != "" && strings.HasPrefix(stmt, "UPDATE ") && strings.Contains(stmt, marker) {
		tx.owner.pre = ""
		return 0, jl.ErrBackendUnavailable
	}
	return n, err
}
func (tx *faultTx) Commit(ctx context.Context) error {
	if err := tx.Tx.Commit(ctx); err != nil {
		return err
	}
	tx.committed = true
	tx.owner.committed++
	if tx.owner.after != "" {
		tx.owner.after = ""
		return errors.New("acknowledgement deliberately dropped after commit")
	}
	return nil
}
func (tx *faultTx) Rollback(ctx context.Context) error {
	if tx.committed {
		return errors.New("already committed")
	}
	tx.owner.rolled++
	return tx.Tx.Rollback(ctx)
}

// RunSQLDispatchFaults applies C75 to the native driver's transaction adapter.
func RunSQLDispatchFaults(t *testing.T, f Fixture, db sqlstore.DB, cfg sqlstore.Config) {
	t.Helper()
	transport := &faultDB{DB: db}
	writer, err := sqlstore.Open(t.Context(), transport, cfg)
	if err != nil {
		t.Fatal(err)
	}
	RunDispatchFaults(t, f, DispatchFaults{Writer: writer,
		Precommit: func(op string) {
			transport.pre = "last_run_at="
			if op == "finish" {
				transport.pre = "terminal_generation="
			}
		},
		Arm: func(op string) { transport.after = op },
		Reconnect: func() {
			if transport.after != "" {
				t.Fatal("missing commit")
			}
		},
		Verify: func() {
			if transport.submissions != 4 || transport.committed != 2 || transport.rolled != 2 {
				t.Fatal("SQL post-commit write replayed or precommit state not rolled back")
			}
			t.Log("driver submissions=4; rollbacks=2; commits with lost response=2")
		}})
}
