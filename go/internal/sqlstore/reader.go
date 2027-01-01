package sqlstore

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// GetJob returns a private worker record, not an Ops DTO.
func (s *Store) GetJob(ctx context.Context, id string) (jl.Job, error) {
	return scanJob(s.read(ctx).row("SELECT "+jobFields+" FROM "+s.jobs+" WHERE id=$1", id))
}

// GetRun loads a batch snapshot including its retained metadata.
func (s *Store) GetRun(ctx context.Context, id string) (jl.Run, error) {
	return scanRun(s.read(ctx).row("SELECT "+runFields+" FROM "+s.runs+" WHERE id=$1", id))
}

// GetSchedule returns the current definition, control state and cursor.
func (s *Store) GetSchedule(ctx context.Context, id string) (jl.ScheduleState, error) {
	return scanSchedule(s.read(ctx).row("SELECT "+scheduleFields+" FROM "+s.schedules+" WHERE id=$1", id))
}

type filter struct{ column, value string }

// All columns and expressions are fixed by the reader, never by a request.
// The second key always uses byte order, including on a locale-aware PG host.
func page[T any](q session, p jl.Page, scan func(Row) (T, error), fields, table, at string, filters ...filter) ([]T, error) {
	p, err := p.Normalize()
	if err != nil {
		return nil, err
	}
	stmt := "SELECT " + fields + " FROM " + table + " WHERE 1=1"
	var args params
	for _, f := range filters {
		if f.value != "" {
			stmt += " AND " + f.column + "=" + args.bind(f.value)
		}
	}
	return pageQuery(q, p, scan, stmt, args, at)
}

func pageQuery[T any](q session, p jl.Page, scan func(Row) (T, error), stmt string, args params, at string) ([]T, error) {
	if cur := p.Before; cur != nil {
		when := args.bind(q.stamp(cur.Time))
		id := args.bind(cur.ID)
		stmt += " AND (" + at + "<" + when + " OR (" + at + "=" + when + " AND id" + q.collation + "<" + id + "))"
	}
	stmt += " ORDER BY " + at + " DESC,id" + q.collation + " DESC LIMIT " + args.bind(p.Limit)
	return query(q, scan, stmt, args...)
}

// ListJobs applies exact predicates before the exclusive page boundary.
func (s *Store) ListJobs(ctx context.Context, f jl.JobFilter) ([]jl.Job, error) {
	if f.Status != "" && !f.Status.Valid() {
		return nil, jl.ErrInvalidArgument
	}
	return page(s.read(ctx), f.Page, scanJob, jobFields, s.jobs, "created_at",
		filter{"queue", f.Queue}, filter{"status", string(f.Status)}, filter{"job_type", f.JobType}, filter{"run_id", f.RunID})
}

// ListRuns pages retained batches in descending creation order.
func (s *Store) ListRuns(ctx context.Context, f jl.RunFilter) ([]jl.Run, error) {
	if f.Status != "" && !f.Status.Valid() {
		return nil, jl.ErrInvalidArgument
	}
	return page(s.read(ctx), f.Page, scanRun, runFields, s.runs, "created_at", filter{"status", string(f.Status)})
}

// ListSchedules lists registered definitions in bytewise ID order.
func (s *Store) ListSchedules(ctx context.Context) ([]jl.ScheduleState, error) {
	rows, err := query(s.read(ctx), scanSchedule, "SELECT "+scheduleFields+" FROM "+s.schedules+" WHERE NOT deleted ORDER BY id"+s.collation)
	for i := range rows {
		rows[i].Target = nil
	}
	return rows, err
}
func (q session) exists(table, id string) error {
	var n int
	return dbError(q.row("SELECT 1 FROM "+table+" WHERE id=$1", id).Scan(&n))
}

// ListAttempts pages the execution history of an existing job.
func (s *Store) ListAttempts(ctx context.Context, id string, p jl.Page) ([]jl.Attempt, error) {
	q := s.read(ctx)
	if err := q.exists(s.jobs, id); err != nil {
		return nil, err
	}
	return page(q, p, scanAttempt, attemptFields, s.attempts, "started_at", filter{"job_id", id})
}

// ListScheduleRuns pages executions for an existing schedule.
func (s *Store) ListScheduleRuns(ctx context.Context, id string, p jl.Page) ([]jl.ScheduleRun, error) {
	q := s.read(ctx)
	if err := q.exists(s.schedules, id); err != nil {
		return nil, err
	}
	return page(q, p, scanExecution, executionFields, s.executions, "started_at", filter{"schedule_id", id})
}

// QueueStats reports disjoint state counts for each retained queue.
func (s *Store) QueueStats(ctx context.Context) ([]jl.QueueStats, error) {
	stmt := `SELECT queue,count(*) FILTER (WHERE status='pending'),count(*) FILTER (WHERE status='running'),
        count(*) FILTER (WHERE status='retry_wait'),count(*) FILTER (WHERE status='completed'),
        count(*) FILTER (WHERE status='dead'),count(*) FILTER (WHERE status='cancelled')
        FROM ` + s.jobs + " GROUP BY queue ORDER BY queue" + s.collation
	return query(s.read(ctx), func(r Row) (jl.QueueStats, error) {
		var v jl.QueueStats
		err := r.Scan(&v.Queue, &v.Pending, &v.Running, &v.RetryWait, &v.Completed, &v.Dead, &v.Cancelled)
		return v, err
	}, stmt)
}

// CacheGet returns nil only for a miss, never for cached JSON null.
func (s *Store) CacheGet(ctx context.Context, key string) (json.RawMessage, error) {
	if key == "" {
		return nil, jl.ErrInvalidArgument
	}
	q := s.read(ctx)
	now, err := q.now()
	if err != nil {
		return nil, err
	}
	var raw []byte
	err = dbError(q.row("SELECT value_json FROM "+q.cache+" WHERE cache_key=$1 AND (expires_at IS NULL OR expires_at>$2)", key, q.stamp(now)).Scan(&raw))
	if errors.Is(err, jl.ErrNotFound) {
		return nil, nil
	}
	return raw, err
}

// CacheSet upserts a result or removes it if its deadline has already elapsed.
func (s *Store) CacheSet(ctx context.Context, key string, value json.RawMessage, exp *time.Time) error {
	if key == "" || !validDocument(value) || exp != nil && !jl.ValidInstant(*exp) {
		return jl.ErrInvalidArgument
	}
	_, err := atomic(ctx, s, func(q session) (int64, error) {
		now, err := q.now()
		if err != nil {
			return 0, err
		}
		if exp != nil && !instant(*exp).After(now) {
			return q.exec("DELETE FROM "+q.cache+" WHERE cache_key=$1", key)
		}
		return q.exec("INSERT INTO "+q.cache+`(cache_key,value_json,expires_at,created_at) VALUES ($1,$2,$3,$4)
            ON CONFLICT(cache_key) DO UPDATE SET value_json=excluded.value_json,expires_at=excluded.expires_at,created_at=excluded.created_at`,
			key, string(value), q.optionalStamp(exp), q.stamp(now))
	})
	return err
}
