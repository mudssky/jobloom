package sqlstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	jl "github.com/mudssky/jobloom/go"
)

func encodeStrings(items []string) (string, error) {
	raw, err := json.Marshal(jl.CloneStrings(items))
	if err != nil {
		return "", jl.ErrInvalidArgument
	}
	return string(raw), nil
}

// UpsertWorker registers or refreshes a worker record while preserving started_at.
func (s *Store) UpsertWorker(ctx context.Context, reg jl.WorkerRegistration) (jl.Worker, error) {
	reg, err := reg.NormalizeUpsert()
	if err != nil {
		return jl.Worker{}, err
	}
	queuesJSON, err := encodeStrings(reg.Queues)
	if err != nil {
		return jl.Worker{}, err
	}
	typesJSON, err := encodeStrings(reg.JobTypes)
	if err != nil {
		return jl.Worker{}, err
	}
	return atomic(ctx, s, func(q session) (jl.Worker, error) {
		now, err := q.now()
		if err != nil {
			return jl.Worker{}, err
		}
		expires := now
		if reg.Status != jl.WorkerStatusOffline {
			expires = now.Add(reg.TTL)
			if !jl.ValidInstant(expires) {
				return jl.Worker{}, jl.ErrInvalidArgument
			}
		}
		_, err = q.exec("INSERT INTO "+q.workers+` (worker_id,service_name,queues_json,job_types_json,concurrency,metadata_json,status,started_at,last_heartbeat_at,expires_at,updated_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8,$9,$8)
            ON CONFLICT(worker_id) DO UPDATE SET
                service_name=excluded.service_name,
                queues_json=excluded.queues_json,
                job_types_json=excluded.job_types_json,
                concurrency=excluded.concurrency,
                metadata_json=excluded.metadata_json,
                status=excluded.status,
                last_heartbeat_at=excluded.last_heartbeat_at,
                expires_at=excluded.expires_at,
                updated_at=excluded.updated_at`,
			reg.WorkerID, reg.ServiceName, queuesJSON, typesJSON, reg.Concurrency, document(reg.Metadata), reg.Status, q.stamp(now), q.stamp(expires))
		if err != nil {
			return jl.Worker{}, err
		}
		return scanWorker(q.row("SELECT "+workerFields+" FROM "+q.workers+" WHERE worker_id=$1", reg.WorkerID))
	})
}

// HeartbeatWorker refreshes an existing worker's TTL and optional fields.
func (s *Store) HeartbeatWorker(ctx context.Context, reg jl.WorkerRegistration) (jl.Worker, error) {
	reg, err := reg.NormalizeHeartbeat()
	if err != nil {
		return jl.Worker{}, err
	}
	return atomic(ctx, s, func(q session) (jl.Worker, error) {
		cur, err := scanWorker(q.row("SELECT "+workerFields+" FROM "+q.workers+" WHERE worker_id=$1"+q.lock(false), reg.WorkerID))
		if err != nil {
			return jl.Worker{}, err
		}
		now, err := q.now()
		if err != nil {
			return jl.Worker{}, err
		}
		status := cur.Status
		if reg.Status != "" {
			status = reg.Status
		}
		expires := now
		if status != jl.WorkerStatusOffline {
			expires = now.Add(reg.TTL)
			if !jl.ValidInstant(expires) {
				return jl.Worker{}, jl.ErrInvalidArgument
			}
		}
		queues := cur.Queues
		if reg.Queues != nil {
			queues = reg.Queues
		}
		jobTypes := cur.JobTypes
		if reg.JobTypes != nil {
			jobTypes = reg.JobTypes
		}
		concurrency := cur.Concurrency
		if reg.Concurrency != 0 {
			concurrency = reg.Concurrency
		}
		metadata := cur.Metadata
		if reg.Metadata != nil {
			metadata = reg.Metadata
			if string(metadata) == "null" {
				metadata = nil
			}
		}
		queuesJSON, err := encodeStrings(queues)
		if err != nil {
			return jl.Worker{}, err
		}
		typesJSON, err := encodeStrings(jobTypes)
		if err != nil {
			return jl.Worker{}, err
		}
		err = q.change(jl.ErrNotFound, "UPDATE "+q.workers+` SET queues_json=$1,job_types_json=$2,concurrency=$3,
            metadata_json=$4,status=$5,last_heartbeat_at=$6,expires_at=$7,updated_at=$6 WHERE worker_id=$8`,
			queuesJSON, typesJSON, concurrency, document(metadata), status, q.stamp(now), q.stamp(expires), reg.WorkerID)
		if err != nil {
			return jl.Worker{}, err
		}
		cur.Queues = jl.CloneStrings(queues)
		cur.JobTypes = jl.CloneStrings(jobTypes)
		cur.Concurrency = concurrency
		cur.Metadata = metadata
		cur.Status = status
		cur.LastHeartbeatAt = now
		cur.ExpiresAt = expires
		cur.UpdatedAt = now
		return cur, nil
	})
}

// DeregisterWorker marks an existing worker offline with an immediate expiry.
func (s *Store) DeregisterWorker(ctx context.Context, workerID string) (bool, error) {
	if !jl.ValidWorkerID(workerID) {
		return false, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (bool, error) {
		if q.pg {
			var id string
			err := dbError(q.row("SELECT worker_id FROM "+q.workers+" WHERE worker_id=$1"+q.lock(false), workerID).Scan(&id))
			if errors.Is(err, jl.ErrNotFound) {
				return false, nil
			}
			if err != nil {
				return false, err
			}
		}
		now, err := q.now()
		if err != nil {
			return false, err
		}
		n, err := q.exec("UPDATE "+q.workers+" SET status='offline',expires_at=$1,updated_at=$1 WHERE worker_id=$2",
			q.stamp(now), workerID)
		if err != nil {
			return false, err
		}
		return n > 0, nil
	})
}

// ListWorkers returns matching workers ordered by worker_id ASC, projecting
// expired online or draining records as offline against the store clock.
func (s *Store) ListWorkers(ctx context.Context, filter jl.WorkerFilter) ([]jl.Worker, error) {
	filter, err := filter.Normalize()
	if err != nil {
		return nil, err
	}
	q := s.read(ctx)
	now, err := q.now()
	if err != nil {
		return nil, err
	}
	rows, err := query(q, scanWorker, "SELECT "+workerFields+" FROM "+s.workers+" ORDER BY worker_id"+s.collation)
	if err != nil {
		return nil, err
	}
	out := []jl.Worker{}
	for _, w := range rows {
		if w.Status != jl.WorkerStatusOffline && !w.ExpiresAt.After(now) {
			w.Status = jl.WorkerStatusOffline
		}
		if filter.Status != "" && w.Status != filter.Status {
			continue
		}
		if filter.Queue != "" && !slices.Contains(w.Queues, filter.Queue) {
			continue
		}
		if filter.JobType != "" && !slices.Contains(w.JobTypes, filter.JobType) {
			continue
		}
		out = append(out, w)
	}
	return out, nil
}

func (q session) lockResourceLimit(resourceKey string) (*jl.ResourceLimit, error) {
	rl, err := scanResourceLimit(q.row("SELECT "+resourceLimitFields+" FROM "+q.resourceLimits+" WHERE resource_key=$1"+q.lock(false), resourceKey))
	if errors.Is(err, jl.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &rl, nil
}

// SetResourceLimit replaces ordinary pacing without clearing an explicit cooldown.
func (s *Store) SetResourceLimit(ctx context.Context, limit jl.ResourceLimit) (jl.ResourceLimit, error) {
	limit, err := limit.Normalize()
	if err != nil {
		return jl.ResourceLimit{}, err
	}
	var minIntervalMs any
	if limit.MinInterval != nil {
		minIntervalMs = limit.MinInterval.Milliseconds()
	}
	var maxConc any
	if limit.MaxConcurrency != nil {
		maxConc = *limit.MaxConcurrency
	}
	return atomic(ctx, s, func(q session) (jl.ResourceLimit, error) {
		if err := q.guard(q.resourceLimits, limit.ResourceKey, false); err != nil {
			return jl.ResourceLimit{}, err
		}
		now, err := q.now()
		if err != nil {
			return jl.ResourceLimit{}, err
		}
		_, err = q.exec("INSERT INTO "+q.resourceLimits+` AS rl (resource_key,max_concurrency,min_interval_ms,updated_at)
            VALUES ($1,$2,$3,$4)
            ON CONFLICT(resource_key) DO UPDATE SET
                max_concurrency=excluded.max_concurrency,
                min_interval_ms=excluded.min_interval_ms,
                next_allowed_at=CASE WHEN excluded.min_interval_ms>0 THEN rl.next_allowed_at ELSE NULL END,
                updated_at=excluded.updated_at`,
			limit.ResourceKey, maxConc, minIntervalMs, q.stamp(now))
		if err != nil {
			return jl.ResourceLimit{}, err
		}
		return scanResourceLimit(q.row("SELECT "+resourceLimitFields+" FROM "+q.resourceLimits+" WHERE resource_key=$1", limit.ResourceKey))
	})
}

// DeleteResourceLimit deletes a shared resource limit if present.
func (s *Store) DeleteResourceLimit(ctx context.Context, resourceKey string) (bool, error) {
	if !jl.ValidResourceKey(resourceKey) {
		return false, jl.ErrInvalidArgument
	}
	return atomic(ctx, s, func(q session) (bool, error) {
		if err := q.guard(q.resourceLimits, resourceKey, false); err != nil {
			return false, err
		}
		rl, err := q.lockResourceLimit(resourceKey)
		if err != nil || rl == nil {
			return false, err
		}
		now, err := q.now()
		if err != nil {
			return false, err
		}
		if rl.CooldownUntil != nil && rl.CooldownUntil.After(now) {
			return false, jl.ErrInvalidTransition
		}
		n, err := q.exec("DELETE FROM "+q.resourceLimits+" WHERE resource_key=$1", resourceKey)
		if err != nil {
			return false, err
		}
		return n > 0, nil
	})
}

// GetResourceLimit looks up a shared resource limit; returns nil if absent.
func (s *Store) GetResourceLimit(ctx context.Context, resourceKey string) (*jl.ResourceLimit, error) {
	if !jl.ValidResourceKey(resourceKey) {
		return nil, jl.ErrInvalidArgument
	}
	rl, err := scanResourceLimit(s.read(ctx).row("SELECT "+resourceLimitFields+" FROM "+s.resourceLimits+" WHERE resource_key=$1", resourceKey))
	if errors.Is(err, jl.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &rl, nil
}

// ListResourceLimits lists all configured shared resource limits ordered by resource_key ASC.
func (s *Store) ListResourceLimits(ctx context.Context) ([]jl.ResourceLimit, error) {
	return query(s.read(ctx), scanResourceLimit, "SELECT "+resourceLimitFields+" FROM "+s.resourceLimits+" ORDER BY resource_key"+s.collation)
}
