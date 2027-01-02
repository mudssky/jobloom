package conformance

import (
	"fmt"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/claimstats"
)

// DispatchSeed provides only test-fixture mutations, never production APIs.
// Schedules are declared and Runs are reopened normally before seeding.
type DispatchSeed struct {
	SetTimezone   func(id, zone string)
	SetCron       func(id, expr string)
	SetSchedule   func(id string, due time.Time, revision int64, paused bool)
	SetGeneration func(id string, generation int64, history []jl.RunFinish)
	AddFuture     func(due time.Time)
	ExplainDue    func(claimstats.Due)
	ObserveDue    func() func() claimstats.Counts
}

// SQLDispatchSeed shares preparation of the same physical v1 layout.
func SQLDispatchSeed(n jl.DatabaseNamingConfig, mode jl.BackendMode, exec func(string, ...any), explain func(claimstats.Due)) DispatchSeed {
	schedules, _ := n.Table(mode, "schedules")
	runs, _ := n.Table(mode, "runs")
	finishes, _ := n.Table(mode, "run_finishes")
	stamp := func(t time.Time) any {
		if mode == jl.BackendModeSQLite {
			return t.UnixMilli()
		}
		return t
	}
	return DispatchSeed{
		SetTimezone: func(id, zone string) { exec("UPDATE "+schedules+" SET timezone=$1 WHERE id=$2", zone, id) },
		SetCron: func(id, expr string) {
			exec("UPDATE "+schedules+" SET cron_expr=$1,interval_seconds=NULL WHERE id=$2", expr, id)
		},
		SetSchedule: func(id string, due time.Time, revision int64, paused bool) {
			exec("UPDATE "+schedules+" SET next_run_at=$1,revision=$2,paused=$3 WHERE id=$4", stamp(due), revision, paused, id)
		},
		SetGeneration: func(id string, generation int64, history []jl.RunFinish) {
			exec("DELETE FROM "+finishes+" WHERE run_id=$1", id)
			exec("UPDATE "+runs+" SET terminal_generation=$1 WHERE id=$2", generation, id)
			for _, f := range history {
				exec("INSERT INTO "+finishes+`(run_id,terminal_generation,status,total_items,completed_items,failed_items,cancelled_items,finished_at,job_id)
					VALUES ($1,$2,'failed',1,0,1,0,$3,$4)`, id, f.TerminalGeneration, stamp(f.FinishedAt), f.JobID)
			}
		},
		AddFuture: func(due time.Time) {
			series := "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<4095) "
			exec(series+"INSERT INTO "+schedules+"(id,name,interval_seconds,next_run_at,updated_at) SELECT 'future'||i,'future',10,$1,$1 FROM n", stamp(due))
		},
		ExplainDue: explain,
	}
}

func (s *scenario) seedHistory(id string, generation int64) {
	now := s.now()
	rows := make([]jl.RunFinish, 16)
	for i := range rows {
		g := generation - int64(15-i)
		rows[i] = jl.RunFinish{RunID: id, TerminalGeneration: g, Status: jl.RunStatusFailed, TotalItems: 1, FailedItems: 1,
			FinishedAt: now, Outcome: jl.DispatchEnqueued, JobID: fmt.Sprintf("prior_%d", g)}
	}
	s.SetGeneration(id, generation, rows)
}
