package sqlstore

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/claimstats"
)

type candidate struct {
	id, parent, concurrencyKey string
	priority                   jl.Priority
	at                         time.Time
}

// A sparse high-cardinality queue may have more keys than the discovery
// budget. Remember a proven single-key prefix only as a seek hint. The
// ordinary priority head and the gate itself are always read again.
type claimScans struct {
	mu      sync.Mutex
	cursors map[string]claimCursor
}
type claimCursor struct {
	head  string
	after candidate
}

func (s *claimScans) get(id string) claimCursor {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cursors[id]
}
func (s *claimScans) set(id string, c claimCursor) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.head == "" {
		delete(s.cursors, id)
		return
	}
	if s.cursors == nil || len(s.cursors) >= 256 {
		s.cursors = make(map[string]claimCursor)
	}
	s.cursors[id] = c
}

// The ordinary claim index supplies the priority stream. A non-nil key
// selects the narrower resource index (the empty key is the NULL stream).
func (q session) candidates(req jl.ClaimRequest, cutoff time.Time, key *string, after *candidate, pageSize int) ([]candidate, error) {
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
	if after != nil {
		pri, at, id := args.bind(after.priority), args.bind(q.stamp(after.at)), args.bind(after.id)
		stmt += " AND (j.priority<" + pri + " OR (j.priority=" + pri + " AND (j.run_at>" + at + " OR (j.run_at=" + at + " AND j.id" + q.collation + ">" + id + "))))"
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

// Seek over a whole blocked key rather than iterating over its backlog.
// Do not use an incomplete sample of keys: the missing head might win.
func (q session) otherHeads(req jl.ClaimRequest, cutoff time.Time, skip string) ([]candidate, bool, error) {
	var heads []candidate
	key := ""
	for range 24 {
		if key != skip {
			rows, err := q.candidates(req, cutoff, &key, nil, 1)
			if err != nil {
				return nil, false, err
			}
			heads = append(heads, rows...)
		}
		col := "concurrency_key" + q.collation
		claimstats.From(q.ctx).Add(0, 1, 0)
		err := dbError(q.row("SELECT concurrency_key FROM "+q.jobs+
			" WHERE queue=$1 AND status IN ('pending','retry_wait') AND "+col+">$2 ORDER BY "+col+" LIMIT 1",
			req.Queue, key).Scan(&key))
		if errors.Is(err, jl.ErrNotFound) {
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
			return heads, true, nil
		}
		if err != nil {
			return nil, false, err
		}
	}
	return nil, false, nil
}

type claimPlan struct {
	rows     []candidate
	prefix   int
	cursorID string
	heads    bool
}

func (q session) discover(req jl.ClaimRequest, cutoff time.Time) (claimPlan, error) {
	// Half the budget for the ordinary stream, at most 24 alternate heads
	// and 96 continuation rows: <= min(4096,max(256,16*limit)).
	size := min(2048, max(128, min(req.Limit, 256)*8))
	front, err := q.candidates(req, cutoff, nil, nil, size)
	p := claimPlan{rows: front, prefix: len(front)}
	if err != nil || len(front) < size || front[0].concurrencyKey == "" {
		return p, err
	}
	key := front[0].concurrencyKey
	for _, c := range front[1:] {
		if c.concurrencyKey != key {
			return p, nil
		}
	}
	// This hint can only suppress speculative alternate discovery.
	// The real gate (including absence) is locked by reserveKeys.
	var configured bool
	claimstats.From(q.ctx).Add(0, 1, 0)
	err = q.row("SELECT EXISTS(SELECT 1 FROM "+q.resourceLimits+" WHERE resource_key=$1)", key).Scan(&configured)
	if err != nil || !configured {
		return p, dbError(err)
	}
	heads, complete, err := q.otherHeads(req, cutoff, key)
	if err != nil {
		return p, err
	}
	if complete {
		p.rows = append(front, heads...)
		p.heads = true
		return p, nil
	}
	types := slices.Clone(req.AcceptedJobTypes)
	slices.Sort(types)
	raw, _ := json.Marshal(append(types, req.Queue))
	p.cursorID = checksum(string(raw))
	old := q.scans.get(p.cursorID)
	after := front[len(front)-1]
	if old.head == front[0].id && old.after.concurrencyKey == key {
		after = old.after
	}
	tail, err := q.candidates(req, cutoff, nil, &after, 96)
	p.rows = append(front, tail...)
	return p, err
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
			alternate := plan.heads && i >= plan.prefix
			if i == plan.prefix {
				// Seeking beyond the ordinary stream requires that the
				// skipped gate is still closed. Never bypass a reopened A.
				now, err = q.now()
				if err != nil {
					return nil, err
				}
				if !gates[plan.rows[0].concurrencyKey].blocked(now) {
					break
				}
			}
			gate := gates[row.concurrencyKey]
			if gate != nil && gate.blocked(now) {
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
			if i >= plan.prefix && !gates[plan.rows[0].concurrencyKey].blocked(now) {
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
			claimed, err := q.assign(j, r, req, now)
			if errors.Is(err, errStartExpired) {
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
		if plan.cursorID != "" {
			var next claimCursor
			first := plan.rows[0]
			if len(result) == 0 && gates[first.concurrencyKey].blocked(now) && len(plan.rows) > plan.prefix {
				next.head = first.id
				for _, row := range plan.rows[plan.prefix:] {
					if row.concurrencyKey != first.concurrencyKey {
						next = claimCursor{}
						break
					}
					next.after = row
				}
			}
			q.scans.set(plan.cursorID, next)
		}
		return result, nil
	})
}

var errStartExpired = errors.New("job expired during reservation")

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

func (q session) assign(j jl.Job, r *jl.Run, req jl.ClaimRequest, now time.Time) (jl.ClaimedJob, error) {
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
	err = q.change(errStartExpired, "UPDATE "+q.jobs+` SET status='running',attempts=$1,fencing_token=$2,
        active_attempt_id=$3,locked_by=$4,locked_until=$5,started_at=$6,updated_at=$7,phase=NULL WHERE id=$8 AND status=$9
        AND (expires_at IS NULL OR expires_at>`+q.live("$7")+")",
		j.Attempts, j.FencingToken, j.ActiveAttemptID, j.LockedBy, q.stamp(deadline), q.stamp(*j.StartedAt), q.stamp(now), j.ID, old)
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
