package sqlstore

import (
	"context"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

var _ jl.RetentionStore = (*Store)(nil)

// Cleanup locks Runs before their members. A busy or incomplete group is
// skipped in its entirety. Attempts are owned by Jobs via ON DELETE CASCADE;
// child Runs are independent and retain their parent_run_id provenance.
func (s *Store) Cleanup(ctx context.Context, p jl.RetentionPolicy) (jl.CleanupReport, error) {
	p, err := p.Normalize()
	if err != nil {
		return jl.CleanupReport{}, err
	}
	if s.cfg.ReadOnly {
		return jl.CleanupReport{}, jl.ErrForbidden
	}
	if p.Jobs == 0 && p.Dead == 0 && p.ScheduleRuns == 0 {
		return jl.CleanupReport{}, ctx.Err()
	}
	return atomic(ctx, s, func(q session) (jl.CleanupReport, error) {
		now, err := q.now()
		if err != nil {
			return jl.CleanupReport{}, err
		}
		var report jl.CleanupReport
		if p.Jobs > 0 {
			if err = q.purgeRuns(p, now, &report); err != nil {
				return jl.CleanupReport{}, err
			}
		}
		if p.Jobs > 0 || p.Dead > 0 {
			n, err := q.purgeJobs(p, now)
			if err != nil {
				return jl.CleanupReport{}, err
			}
			report.Jobs += int(n)
		}
		if p.ScheduleRuns > 0 {
			// The definition, current execution and leader proof are untouched.
			n, err := q.exec("DELETE FROM "+q.executions+" WHERE id IN (SELECT e.id FROM "+q.executions+` e
                WHERE e.status<>'running' AND e.locked_until IS NULL AND e.finished_at<=$1
                AND NOT EXISTS (SELECT 1 FROM `+q.schedules+` s WHERE s.id=e.schedule_id AND s.running_run_id=e.id)
                ORDER BY e.finished_at,e.id LIMIT $2`+q.lock(true)+")", q.stamp(now.Add(-p.ScheduleRuns)), p.Limit)
			if err != nil {
				return jl.CleanupReport{}, err
			}
			report.ScheduleRuns = int(n)
		}
		return report, nil
	})
}

func (q session) purgeJobs(p jl.RetentionPolicy, now time.Time) (int64, error) {
	var args params
	var windows []string
	if p.Jobs > 0 {
		windows = append(windows, "(status IN ('completed','cancelled') AND finished_at<="+args.bind(q.stamp(now.Add(-p.Jobs)))+")")
	}
	if p.Dead > 0 {
		windows = append(windows, "(status='dead' AND finished_at<="+args.bind(q.stamp(now.Add(-p.Dead)))+")")
	}
	receipt := "submission_id IS NULL"
	if p.Receipts > 0 {
		receipt += " OR finished_at<=" + args.bind(q.stamp(now.Add(-p.Receipts)))
	}
	// Keep the partial index predicate explicit. Filter protected receipts
	// before LIMIT so an indefinite receipt cannot starve later candidates.
	stmt := "DELETE FROM " + q.jobs + " WHERE id IN (SELECT id FROM " + q.jobs + `
        WHERE run_id IS NULL AND status IN ('completed','dead','cancelled')
        AND (` + strings.Join(windows, " OR ") + ") AND (" + receipt + ") ORDER BY finished_at,id LIMIT " +
		args.bind(p.Limit) + q.lock(true) + ")"
	return q.exec(stmt, args...)
}

type terminalGroup struct {
	id                                  string
	total, completed, failed, cancelled int
	at                                  time.Time
}

func scanGroup(row Row) (terminalGroup, error) {
	var g terminalGroup
	err := row.Scan(&g.id, &g.total, &g.completed, &g.failed, &g.cancelled, required(&g.at))
	return g, err
}

type terminalMember struct {
	status  jl.JobStatus
	at      *time.Time
	receipt bool
}

func scanMember(row Row) (terminalMember, error) {
	var j terminalMember
	err := row.Scan(&j.status, nullable(&j.at), &j.receipt)
	return j, err
}

func (g terminalGroup) eligible(rows []terminalMember, p jl.RetentionPolicy, now time.Time) bool {
	if len(rows) != g.total {
		return false
	}
	for _, j := range rows {
		if j.at == nil {
			return false
		}
		end := g.at
		if j.at.After(end) {
			end = *j.at
		}
		if j.receipt && (p.Receipts == 0 || end.After(now.Add(-p.Receipts))) {
			return false
		}
		window := p.Jobs
		switch j.status {
		case jl.JobStatusCompleted:
			g.completed--
		case jl.JobStatusCancelled:
			g.cancelled--
		case jl.JobStatusDead:
			g.failed--
			window = p.Dead
		default:
			return false
		}
		if window == 0 || end.After(now.Add(-window)) {
			return false
		}
	}
	return g.completed == 0 && g.failed == 0 && g.cancelled == 0
}

func (q session) purgeRuns(p jl.RetentionPolicy, now time.Time, report *jl.CleanupReport) error {
	args := params{q.stamp(now.Add(-p.Jobs))}
	dead := "r.failed_items=0"
	if p.Dead > 0 {
		dead += " OR r.finished_at<=" + args.bind(q.stamp(now.Add(-p.Dead)))
	}
	stmt := "SELECT r.id,r.total_items,r.completed_items,r.failed_items,r.cancelled_items,r.finished_at FROM " + q.runs + ` r
        WHERE r.status IN ('completed','failed','partial_failed','cancelled') AND r.running_items=0
        AND r.total_items BETWEEN 1 AND 1024 AND r.finished_at<=$1 AND (` + dead + `)
        ORDER BY r.created_at,r.id LIMIT ` + args.bind(p.Limit) + q.lock(true)
	groups, err := query(q, scanGroup, stmt, args...)
	if err != nil {
		return err
	}
	budget := 1024
	for _, g := range groups {
		if g.total > budget {
			break
		}
		budget -= g.total
		// Count only the bounded, already locked candidate set. In PostgreSQL
		// SKIP LOCKED must not hide an extra member of a malformed group.
		// The parent lock excludes concurrent admissions to this Run.
		if q.pg {
			var total int
			if err := q.row("SELECT count(*) FROM (SELECT 1 FROM "+q.jobs+" WHERE run_id=$1 LIMIT 1025) AS members", g.id).Scan(&total); err != nil {
				return dbError(err)
			}
			if total != g.total {
				continue
			}
		}
		// No payloads, results or handler errors are transferred for cleanup.
		rows, err := query(q, scanMember, "SELECT status,finished_at,submission_id IS NOT NULL FROM "+q.jobs+
			" WHERE run_id=$1 ORDER BY id LIMIT 1025"+q.lock(true), g.id)
		if err != nil {
			return err
		}
		if !g.eligible(rows, p, now) {
			continue
		}
		n, err := q.exec("DELETE FROM "+q.jobs+" WHERE run_id=$1", g.id)
		if err != nil {
			return err
		}
		if n != int64(g.total) {
			return jl.ErrInvalidTransition
		}
		if err = q.change(jl.ErrInvalidTransition, "DELETE FROM "+q.runs+" WHERE id=$1", g.id); err != nil {
			return err
		}
		report.Runs++
		report.Jobs += int(n)
	}
	return nil
}
