package sqlstore

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/claimstats"
)

type candidate struct {
	id, parent, concurrencyKey string
	priority                   jl.Priority
	at                         time.Time
}

// The ordinary claim index supplies the priority stream. A non-nil key
// selects the narrower resource index (the empty key is the NULL stream).
func (q session) candidates(req jl.ClaimRequest, cutoff time.Time, key *string, exclude []string, pageSize int) ([]candidate, error) {
	stmt := "SELECT j.id,coalesce(j.run_id,''),coalesce(j.concurrency_key,''),j.priority,j.run_at FROM " + q.jobs + ` j
        WHERE j.queue=$1 AND j.status IN ('pending','retry_wait') AND j.run_at<=$2
        AND (j.expires_at IS NULL OR j.expires_at>$2)
        AND NOT EXISTS (SELECT 1 FROM ` + q.pauses + ` p WHERE p.queue=j.queue AND p.job_type=j.job_type)
        AND (j.run_id IS NULL OR EXISTS (SELECT 1 FROM ` + q.runs + ` r
         WHERE r.id=j.run_id AND r.control_status='active' AND r.finished_at IS NULL AND r.running_items<r.run_concurrency))`
	args := params{req.Queue, q.stamp(cutoff)}
	if key != nil {
		if *key == "" {
			stmt += " AND j.concurrency_key IS NULL"
		} else {
			stmt += " AND j.concurrency_key" + q.collation + "=" + args.bind(*key)
		}
	}
	if len(req.AcceptedJobTypes) > 0 {
		types := make([]any, len(req.AcceptedJobTypes))
		for i, t := range req.AcceptedJobTypes {
			types[i] = t
		}
		stmt += " AND j.job_type IN " + args.group(types...)
	}
	if len(exclude) > 0 {
		values := make([]any, len(exclude))
		for i, k := range exclude {
			values[i] = k
		}
		// NULL is the unkeyed stream, not part of the excluded set.
		stmt += " AND (j.concurrency_key IS NULL OR j.concurrency_key" + q.collation + " NOT IN " + args.group(values...) + ")"
	}
	stmt += " ORDER BY j.priority DESC,j.run_at,j.id" + q.collation + " LIMIT " + args.bind(pageSize)
	rows, err := query(q, func(row Row) (candidate, error) {
		var c candidate
		err := row.Scan(&c.id, &c.parent, &c.concurrencyKey, &c.priority, required(&c.at))
		return c, err
	}, stmt, args...)
	claimstats.From(q.ctx).Add(len(rows), 1, 0)
	return rows, err
}

// Discover the distinct streams with bounded seeks before reading any
// alternate heads. A partial set is never sufficient to select a winner.
func (q session) otherHeads(req jl.ClaimRequest, cutoff time.Time, skip []string) ([]candidate, error) {
	const maxStreams = 24
	keys := []string{""}
	col := "concurrency_key" + q.collation
	for range maxStreams {
		var next string
		claimstats.From(q.ctx).Add(0, 1, 0)
		err := dbError(q.row("SELECT concurrency_key FROM "+q.jobs+
			" WHERE queue=$1 AND status IN ('pending','retry_wait') AND "+col+">$2 ORDER BY "+col+" LIMIT 1",
			req.Queue, keys[len(keys)-1]).Scan(&next))
		if errors.Is(err, jl.ErrNotFound) {
			break
		}
		if err != nil {
			return nil, err
		}
		keys = append(keys, next)
	}

	var heads []candidate
	if len(keys) > maxStreams {
		// A high-cardinality queue may hide a second long blocked stream
		// behind the first. Seek from the live priority head twice at most;
		// never reuse an old position across claims. Each query applies all
		// ordinary eligibility filters, including paused types and Runs.
		for range 2 {
			rows, err := q.candidates(req, cutoff, nil, skip, 1)
			if err != nil {
				return nil, err
			}
			if len(rows) == 0 {
				break
			}
			heads = append(heads, rows[0])
			if rows[0].concurrencyKey == "" {
				break
			}
			skip = append(skip, rows[0].concurrencyKey)
		}
		return heads, nil
	}
	for _, key := range keys {
		if slices.Contains(skip, key) {
			continue
		}
		rows, err := q.candidates(req, cutoff, &key, nil, 1)
		if err != nil {
			return nil, err
		}
		heads = append(heads, rows...)
	}
	slices.SortFunc(heads, func(a, b candidate) int {
		if a.priority > b.priority {
			return -1
		}
		if a.priority < b.priority {
			return 1
		}
		if c := a.at.Compare(b.at); c != 0 {
			return c
		}
		return strings.Compare(a.id, b.id)
	})
	return heads, nil
}

type claimPlan struct {
	rows     []candidate
	prefix   int
	excluded []string
}

func (q session) discover(req jl.ClaimRequest, cutoff time.Time) (claimPlan, error) {
	// Half the inspection budget for the ordinary stream leaves room for
	// up to 24 indexed alternate heads (or 2 ordered exclusion probes).
	size := min(2048, max(128, min(req.Limit, 256)*8))
	front, err := q.candidates(req, cutoff, nil, nil, size)
	p := claimPlan{rows: front, prefix: len(front)}
	if err != nil || len(front) < size {
		return p, err
	}
	const maxExcluded = 16
	for _, row := range front {
		key := row.concurrencyKey
		if key == "" {
			return p, nil
		}
		if !slices.Contains(p.excluded, key) {
			if len(p.excluded) == maxExcluded {
				return p, nil
			}
			p.excluded = append(p.excluded, key)
		}
	}
	// This unlocked check only avoids speculative work on open queues.
	// All keys are locked together later, before the first Run or Job.
	bind, args := q.keySet(p.excluded)
	at := args.bind(q.stamp(cutoff))
	var closed int
	claimstats.From(q.ctx).Add(0, 1, 0)
	err = q.row(q.closedStreams(bind, at), args...).Scan(&closed)
	if err != nil || closed != len(p.excluded) {
		return p, dbError(err)
	}
	heads, err := q.otherHeads(req, cutoff, slices.Clip(p.excluded))
	p.rows = append(front, heads...)
	return p, err
}

// Used both as a speculative discovery hint and in the PostgreSQL write
// guard. Count only limits that are still closed, using their live usage;
// the presence of a configured limit alone does not prove a blocked key.
func (q session) closedStreams(bind, at string) string {
	return "SELECT count(*) FROM " + q.resourceLimits + " l WHERE l.resource_key" + bind +
		" AND (l.cooldown_until>" + at + " OR (l.min_interval_ms>0 AND l.next_allowed_at>" + at + ")" +
		" OR (l.max_concurrency IS NOT NULL AND l.max_concurrency<=(SELECT count(*) FROM " + q.jobs +
		" j WHERE j.concurrency_key=l.resource_key AND j.status='running')))"
}

func (p claimPlan) stillBlocked(gates map[string]*reservation, now time.Time) bool {
	for _, key := range p.excluded {
		if !gates[key].blocked(now) {
			return false
		}
	}
	return true
}

type reservation struct {
	limit   *jl.ResourceLimit
	running int
}

func (r reservation) blocked(now time.Time) bool {
	return r.limit != nil && r.limit.Blocked(now, r.running)
}

// Every blocking resource lock, including protection of absent limits, is
// taken before any Run or Job. Priority and queue order cannot invert A/B.
func (q session) reserveKeys(rows []candidate) (map[string]*reservation, error) {
	keys := make(map[string]*reservation)
	var ordered []string
	for _, c := range rows {
		key := c.concurrencyKey
		if key != "" && keys[key] == nil {
			keys[key] = &reservation{}
			ordered = append(ordered, key)
		}
	}
	if len(ordered) == 0 {
		return keys, nil
	}
	slices.Sort(ordered)
	if q.pg {
		// Sort before evaluating the lock function. Batch even missing
		// keys; a fresh 128-key page must not cost 256 round trips.
		_, err := q.exec(`SELECT pg_advisory_xact_lock_shared(hashtextextended(k,to_regclass($2)::oid::bigint))
			FROM (SELECT k FROM unnest($1::text[]) AS u(k) ORDER BY k COLLATE "C" OFFSET 0) AS ordered`, ordered, q.resourceLimits)
		if err != nil {
			return nil, err
		}
	}
	bind, args := q.keySet(ordered)
	limits, err := query(q, scanResourceLimit, "SELECT "+resourceLimitFields+" FROM "+q.resourceLimits+
		" WHERE resource_key"+bind+" ORDER BY resource_key"+q.collation+q.lock(false), args...)
	if err != nil {
		return nil, err
	}
	var capped []string
	for _, rl := range limits {
		keys[rl.ResourceKey].limit = &rl
		if rl.MaxConcurrency != nil {
			capped = append(capped, rl.ResourceKey)
		}
	}
	if len(capped) == 0 {
		return keys, nil
	}
	// A new READ COMMITTED statement observes reservations committed
	// while waiting on the complete, ordered set of resource rows.
	bind, args = q.keySet(capped)
	type usage struct {
		key     string
		running int
	}
	counts, err := query(q, func(row Row) (usage, error) {
		var u usage
		err := row.Scan(&u.key, &u.running)
		return u, err
	}, "SELECT concurrency_key,count(*) FROM "+q.jobs+
		" WHERE status='running' AND concurrency_key"+bind+" GROUP BY concurrency_key", args...)
	if err != nil {
		return nil, err
	}
	for _, u := range counts {
		keys[u.key].running = u.running
	}
	return keys, nil
}

// The claim budget is smaller than SQLite's host-parameter limit. Keep
// PostgreSQL statement shapes stable by binding the complete text array.
func (q session) keySet(keys []string) (string, params) {
	if q.pg {
		return "=ANY($1::text[])", params{keys}
	}
	values := make([]any, len(keys))
	for i, key := range keys {
		values[i] = key
	}
	var args params
	binding := " IN " + args.group(values...)
	return binding, args
}

// Claim discovers without pinning work, rechecks under storage locks and
// commits the entire selection or none. A busy Run/Job is skipped, never a
// contended resource row. Membership is immutable within a Job lifetime.
func (s *Store) Claim(ctx context.Context, req jl.ClaimRequest) ([]jl.ClaimedJob, error) {
	req, err := req.Normalize()
	if err != nil {
		return nil, err
	}
	return atomic(ctx, s, func(q session) ([]jl.ClaimedJob, error) {
		result := make([]jl.ClaimedJob, 0, min(64, req.Limit))
		if req.AcceptedJobTypes != nil && len(req.AcceptedJobTypes) == 0 {
			return result, nil
		}
		limit, err := q.clampGlobalLimit(req.Queue, req.Limit)
		if err != nil || limit <= 0 {
			return result, err
		}
		if err = q.guard(q.pauses, req.Queue, true); err != nil {
			return nil, err
		}
		var paused bool
		if err = q.row("SELECT EXISTS(SELECT 1 FROM "+q.pauses+" WHERE queue=$1 AND job_type IS NULL)", req.Queue).Scan(&paused); err != nil {
			return nil, dbError(err)
		}
		if paused {
			return result, nil
		}
		cutoff, err := q.now()
		if err != nil {
			return nil, err
		}
		plan, err := q.discover(req, cutoff)
		if err != nil {
			return nil, err
		}
		gates, err := q.reserveKeys(plan.rows)
		if err != nil {
			return nil, err
		}
		now, err := q.now()
		if err != nil {
			return nil, err
		}
		for i, row := range plan.rows {
			// Only the first compatible head per alternate key is known.
			// If that head races or is locked, its unseen successor could
			// outrank every remaining key. Yield instead of guessing.
			alternate := i >= plan.prefix
			if alternate {
				now, err = q.now()
				if err != nil {
					return nil, err
				}
				if !plan.stillBlocked(gates, now) {
					break
				}
			}
			gate := gates[row.concurrencyKey]
			if gate != nil && gate.blocked(now) {
				if alternate {
					// Skipping an alternate head hides all its successors.
					// It must remain closed through the eventual reservation.
					plan.excluded = append(plan.excluded, row.concurrencyKey)
				}
				continue
			}
			j, r, err := q.pair(row.id, row.parent, true)
			if errors.Is(err, jl.ErrNotFound) {
				if alternate {
					break
				}
				continue
			}
			if err != nil {
				return nil, err
			}
			now, err = q.now()
			if err != nil {
				return nil, err
			}
			if alternate && !plan.stillBlocked(gates, now) {
				break
			}
			if j.Queue != req.Queue || j.ConcurrencyKey != row.concurrencyKey || j.Priority != row.priority ||
				j.Status != jl.JobStatusPending && j.Status != jl.JobStatusRetryWait || j.RunAt.After(now) || j.Expired(now) ||
				r != nil && (r.ControlStatus != jl.RunControlActive || r.FinishedAt != nil || r.RunningItems >= int64(r.RunConcurrency)) ||
				gate != nil && gate.blocked(now) {
				if alternate {
					break
				}
				continue
			}
			var excluded []string
			if alternate {
				excluded = plan.excluded
			}
			claimed, err := q.assign(j, r, req, now, excluded)
			if errors.Is(err, errStartChanged) {
				if alternate {
					break
				}
				continue
			}
			if err != nil {
				return nil, err
			}
			if gate != nil {
				gate.running++
				if rl := gate.limit; rl != nil && rl.MinInterval != nil && *rl.MinInterval > 0 {
					next := now.Add(*rl.MinInterval)
					if !jl.ValidInstant(next) {
						return nil, jl.ErrInvalidArgument
					}
					rl.NextAllowedAt = &next
					if err = q.change(jl.ErrInvalidTransition, "UPDATE "+q.resourceLimits+" SET next_allowed_at=$1,updated_at=$2 WHERE resource_key=$3", q.stamp(next), q.stamp(now), rl.ResourceKey); err != nil {
						return nil, err
					}
				}
			}
			result = append(result, claimed)
			// Only one head per alternate key was proven. Its successor
			// must compete in the next discovery round.
			if len(result) >= limit || alternate {
				break
			}
		}
		return result, nil
	})
}

var errStartChanged = errors.New("job eligibility changed during reservation")

// A job cannot change membership. Always acquire the Run before its Job,
// including during cancellation, completion and rescue. Claim and start
// expiry can use SKIP LOCKED; owner writes serialize and recheck proof.
func (q session) pair(id, parent string, skip bool) (jl.Job, *jl.Run, error) {
	var r *jl.Run
	if parent != "" {
		locked, err := q.parent(parent, skip)
		if err != nil {
			return jl.Job{}, nil, err
		}
		r = &locked
	}
	j, err := scanJob(q.row("SELECT "+jobFields+" FROM "+q.jobs+" WHERE id=$1"+q.lock(skip), id))
	if err != nil {
		return jl.Job{}, nil, err
	}
	if j.RunID != parent {
		return jl.Job{}, nil, jl.ErrInvalidTransition
	}
	return j, r, nil
}

func (q session) lookup(id string) (jl.Job, *jl.Run, error) {
	var parent string
	if err := q.row("SELECT coalesce(run_id,'') FROM "+q.jobs+" WHERE id=$1", id).Scan(&parent); err != nil {
		return jl.Job{}, nil, dbError(err)
	}
	return q.pair(id, parent, false)
}

func (q session) assign(j jl.Job, r *jl.Run, req jl.ClaimRequest, now time.Time, excluded []string) (jl.ClaimedJob, error) {
	var zero jl.ClaimedJob
	if j.FencingToken == math.MaxInt64 || j.Attempts >= j.MaxAttempts {
		return zero, jl.ErrInvalidTransition
	}
	deadline := now.Add(req.LeaseDuration)
	if !jl.ValidInstant(deadline) {
		return zero, jl.ErrInvalidArgument
	}
	bound, err := j.ExecutionDeadline(now)
	if err != nil {
		return zero, err
	}
	if bound != nil && bound.Before(deadline) {
		deadline = *bound
	}
	old := j.Status
	j.Status, j.LockedUntil, j.UpdatedAt = jl.JobStatusRunning, &deadline, now
	j.ActiveAttemptID, j.LockedBy, j.Phase = newID("att"), req.WorkerID, ""
	j.FencingToken++
	j.Attempts++
	if j.StartedAt == nil {
		j.StartedAt = &now
	}
	stmt := "UPDATE " + q.jobs + ` SET status='running',attempts=$1,fencing_token=$2,
        active_attempt_id=$3,locked_by=$4,locked_until=$5,started_at=$6,updated_at=$7,phase=NULL WHERE id=$8 AND status=$9
        AND (expires_at IS NULL OR expires_at>` + q.live("$7") + ")"
	args := params{j.Attempts, j.FencingToken, j.ActiveAttemptID, j.LockedBy, q.stamp(deadline), q.stamp(*j.StartedAt), q.stamp(now), j.ID, old}
	if q.pg && len(excluded) > 0 {
		// Completions release capacity without locking the resource row.
		// Recheck every excluded stream in this UPDATE's READ COMMITTED
		// snapshot, after locking the alternate Run and Job. A reopened
		// gate makes this reservation yield, never take a lower priority.
		keys := args.bind(excluded) + "::text[]"
		stmt += " AND cardinality(" + keys + ")=(" + q.closedStreams("=ANY("+keys+")", "clock_timestamp()") + ")"
	}
	err = q.change(errStartChanged, stmt, args...)
	if err != nil {
		return zero, err
	}
	a := jl.Attempt{ID: j.ActiveAttemptID, JobID: j.ID, AttemptNo: j.FencingToken, FencingToken: j.FencingToken,
		WorkerID: req.WorkerID, Status: jl.AttemptStatusRunning, StartedAt: now, ExecutionDeadline: bound}
	err = q.change(jl.ErrInvalidTransition, "INSERT INTO "+q.attempts+` (id,job_id,attempt_no,fencing_token,worker_id,started_at,execution_deadline)
        VALUES ($1,$2,$3,$3,$4,$5,$6)`, a.ID, j.ID, a.FencingToken, a.WorkerID, q.stamp(now), q.optionalStamp(bound))
	if err != nil {
		return zero, err
	}
	if err = q.transition(r, old, j.Status, now); err != nil {
		return zero, err
	}
	return jl.ClaimedJob{Job: j, Attempt: a}, nil
}
