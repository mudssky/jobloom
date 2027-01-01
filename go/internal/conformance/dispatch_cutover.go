package conformance

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/contracts"
)

// SeedPreDispatchSQL builds a genuine 0004 namespace, without downgrading
// a current database or touching the canonical migration sources.
func SeedPreDispatchSQL(pg bool, exec func(string, ...any)) {
	sources := []string{contracts.SQLite, contracts.SQLite0002, contracts.SQLite0003, contracts.SQLite0004}
	stamp := func(ms int64) any {
		if pg {
			return time.UnixMilli(ms).UTC()
		}
		return ms
	}
	if pg {
		sources = []string{contracts.Postgres, contracts.Postgres0002, contracts.Postgres0003, contracts.Postgres0004}
	}
	for i, source := range sources {
		exec(source)
		digest := sha256.Sum256([]byte(source))
		exec("INSERT INTO jobloom_schema_migrations(version,checksum,applied_at) VALUES ($1,$2,$3)", fmt.Sprintf("%04d", i+1), hex.EncodeToString(digest[:]), stamp(1000))
	}
	exec(`INSERT INTO jobloom_schedules(id,name,interval_seconds,paused,revision,next_run_at,updated_at)
		VALUES('cb','callback',60,TRUE,7,$1,$2)`, stamp(60000), stamp(1000))
	for i := range 2 {
		exec(`INSERT INTO jobloom_schedule_runs(id,schedule_id,trigger_source,instance_id,status,started_at,finished_at,duration_ms)
			VALUES($1,'cb','manual','legacy','completed',$2,$2,0)`, fmt.Sprint("old", i), stamp(1000+int64(i)))
	}
	exec(`INSERT INTO jobloom_runs(id,task_type,status,total_items,completed_items,created_at,started_at,finished_at,updated_at)
		VALUES('r','fetch','completed',1,1,$1,$1,$1,$1)`, stamp(1000))
	exec(`INSERT INTO jobloom_jobs(id,run_id,queue,job_type,item_key,status,attempts,fencing_token,run_at,created_at,started_at,finished_at,updated_at)
		VALUES('x','r','default','fetch','x','completed',1,1,$1,$1,$1,$1,$1)`, stamp(1000))
}

// RunDispatchCutover checks a freshly opened reader and both legacy entry
// points. Previously connected writers still need external fencing.
func RunDispatchCutover(t *testing.T, legacy func(operation string) error, open func(readOnly bool) (jl.Backend, error)) {
	t.Helper()
	s := &scenario{t, Fixture{}, t.Context()}
	s.check(legacy("list_schedules"))
	_, err := open(true)
	s.code(err, "invalid_state_transition")
	s.check(legacy("list_schedules"))
	s.Store, err = open(false)
	s.check(err)
	req := declaration("s")
	req.Definition = jl.Every("s", time.Second)
	v, err := dispatcher(s.Store).DeclareSchedule(s.ctx, req)
	s.check(err)
	s.want(v.Revision == 1, "failed first current declaration")
	for _, op := range []string{"list_schedules", "claim"} {
		s.code(legacy(op), "invalid_state_transition")
	}
	s.Peer, err = open(true)
	s.check(err)
	state, err := s.Peer.GetSchedule(s.ctx, "cb")
	s.check(err)
	s.want(state.Kind == jl.ScheduleCallback && state.Paused && state.Revision == 7 && state.NextRunAt != nil && state.NextRunAt.UnixMilli() == 60000 &&
		state.IntervalSeconds == 60 && !state.Deleted && state.Target == nil, "callback cursor or kind changed on upgrade")
	rows, err := s.Peer.ListScheduleRuns(s.ctx, "cb", jl.Page{})
	s.check(err)
	s.want(len(rows) == 2 && rows[0].ID == "old1" && rows[1].ID == "old0" && rows[0].Status == jl.ScheduleRunCompleted, "original executions missing")
	s.want(len(s.deliveries("cb")) == 0 && len(s.deliveries("s")) == 0, "synthetic delivery")
	r, err := s.Peer.GetRun(s.ctx, "r")
	s.check(err)
	x, err := s.Peer.GetJob(s.ctx, "x")
	s.check(err)
	s.want(x.RunID == r.ID && x.Status == jl.JobStatusCompleted && x.ItemKey == "x" && x.FencingToken == 1 && r.Status == jl.RunStatusCompleted &&
		r.TotalItems == 1 && r.CompletedItems == 1 && r.TerminalGeneration == 0 && len(s.finishes(r.ID).Finishes) == 0, "upgrade manufactured a finish or changed prior work")
	s.timeline(x.ID, true, 0)
	_, err = dispatcher(s.Peer).DispatchScheduleNow(s.ctx, "s", 1, intentA)
	s.code(err, "forbidden")
	s.want(len(s.deliveries("s")) == 0, "read-only upgraded handle dispatched")
}
