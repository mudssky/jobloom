package jobloom

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"time"
)

func (w Worker) snapshot() Worker {
	w.Queues = CloneStrings(w.Queues)
	w.JobTypes = CloneStrings(w.JobTypes)
	w.Metadata = bytes.Clone(w.Metadata)
	return w
}

func (l ResourceLimit) snapshot() ResourceLimit {
	l.MaxConcurrency = clonePtr(l.MaxConcurrency)
	l.MinInterval = clonePtr(l.MinInterval)
	l.NextAllowedAt = clonePtr(l.NextAllowedAt)
	l.CooldownUntil = clonePtr(l.CooldownUntil)
	return l
}

// UpsertWorker registers or refreshes a worker record while preserving started_at.
func (m *MemoryBackend) UpsertWorker(ctx context.Context, reg WorkerRegistration) (Worker, error) {
	reg, err := reg.NormalizeUpsert()
	if err != nil {
		return Worker{}, err
	}
	return locked(m, ctx, func(now time.Time) (Worker, error) {
		expires := now
		if reg.Status != WorkerStatusOffline {
			expires = now.Add(reg.TTL)
			if !ValidInstant(expires) {
				return Worker{}, ErrInvalidArgument
			}
		}
		started := now
		if prev := m.workers[reg.WorkerID]; prev != nil {
			started = prev.StartedAt
		}
		w := &Worker{
			WorkerID:        reg.WorkerID,
			ServiceName:     reg.ServiceName,
			Queues:          CloneStrings(reg.Queues),
			JobTypes:        CloneStrings(reg.JobTypes),
			Concurrency:     reg.Concurrency,
			Metadata:        bytes.Clone(reg.Metadata),
			Status:          reg.Status,
			StartedAt:       started,
			LastHeartbeatAt: now,
			ExpiresAt:       expires,
			UpdatedAt:       now,
		}
		m.workers[w.WorkerID] = w
		m.workerExpiry.set(w.WorkerID, w.ExpiresAt)
		return w.snapshot(), nil
	})
}

// HeartbeatWorker extends a registered worker's TTL and updates optional fields.
func (m *MemoryBackend) HeartbeatWorker(ctx context.Context, reg WorkerRegistration) (Worker, error) {
	reg, err := reg.NormalizeHeartbeat()
	if err != nil {
		return Worker{}, err
	}
	return locked(m, ctx, func(now time.Time) (Worker, error) {
		w := m.workers[reg.WorkerID]
		if w == nil {
			return Worker{}, ErrNotFound
		}
		status := w.Status
		if reg.Status != "" {
			status = reg.Status
		}
		expires := now
		if status != WorkerStatusOffline {
			expires = now.Add(reg.TTL)
			if !ValidInstant(expires) {
				return Worker{}, ErrInvalidArgument
			}
		}
		if reg.Queues != nil {
			w.Queues = CloneStrings(reg.Queues)
		}
		if reg.JobTypes != nil {
			w.JobTypes = CloneStrings(reg.JobTypes)
		}
		if reg.Concurrency != 0 {
			w.Concurrency = reg.Concurrency
		}
		if reg.Metadata != nil {
			w.Metadata = bytes.Clone(reg.Metadata)
			if string(w.Metadata) == "null" {
				w.Metadata = nil
			}
		}
		w.Status = status
		w.LastHeartbeatAt = now
		w.ExpiresAt = expires
		m.workerExpiry.set(w.WorkerID, w.ExpiresAt)
		w.UpdatedAt = now
		return w.snapshot(), nil
	})
}

// DeregisterWorker marks an existing worker offline with an immediate expiry.
func (m *MemoryBackend) DeregisterWorker(ctx context.Context, workerID string) (bool, error) {
	if !validID(workerID) {
		return false, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (bool, error) {
		w := m.workers[workerID]
		if w == nil {
			return false, nil
		}
		w.Status = WorkerStatusOffline
		w.ExpiresAt = now
		m.workerExpiry.set(w.WorkerID, w.ExpiresAt)
		w.UpdatedAt = now
		return true, nil
	})
}

// ListWorkers returns matching workers ordered by worker_id ASC, projecting
// expired online or draining records as offline.
func (m *MemoryBackend) ListWorkers(ctx context.Context, filter WorkerFilter) ([]Worker, error) {
	filter, err := filter.Normalize()
	if err != nil {
		return nil, err
	}
	return locked(m, ctx, func(now time.Time) ([]Worker, error) {
		out := []Worker{}
		for _, raw := range m.workers {
			w := raw.snapshot()
			if w.Status != WorkerStatusOffline && !w.ExpiresAt.After(now) {
				w.Status = WorkerStatusOffline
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
		slices.SortFunc(out, func(a, b Worker) int { return strings.Compare(a.WorkerID, b.WorkerID) })
		return out, nil
	})
}

// SetResourceLimit replaces ordinary pacing without changing a cooldown.
func (m *MemoryBackend) SetResourceLimit(ctx context.Context, limit ResourceLimit) (ResourceLimit, error) {
	limit, err := limit.Normalize()
	if err != nil {
		return ResourceLimit{}, err
	}
	return locked(m, ctx, func(now time.Time) (ResourceLimit, error) {
		if prev := m.resourceLimits[limit.ResourceKey]; prev != nil {
			limit.CooldownUntil = prev.CooldownUntil
			if limit.MinInterval != nil && *limit.MinInterval > 0 {
				limit.NextAllowedAt = prev.NextAllowedAt
			}
		}
		limit.UpdatedAt = now
		m.resourceLimits[limit.ResourceKey] = &limit
		return limit.snapshot(), nil
	})
}

// DeleteResourceLimit deletes a shared resource limit if present.
func (m *MemoryBackend) DeleteResourceLimit(ctx context.Context, resourceKey string) (bool, error) {
	if !validName(resourceKey) {
		return false, ErrInvalidArgument
	}
	return locked(m, ctx, func(now time.Time) (bool, error) {
		rl := m.resourceLimits[resourceKey]
		if rl == nil {
			return false, nil
		}
		if rl.CooldownUntil != nil && rl.CooldownUntil.After(now) {
			return false, ErrInvalidTransition
		}
		delete(m.resourceLimits, resourceKey)
		return true, nil
	})
}

// GetResourceLimit looks up a shared resource limit; returns nil if absent.
func (m *MemoryBackend) GetResourceLimit(ctx context.Context, resourceKey string) (*ResourceLimit, error) {
	if !validName(resourceKey) {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(time.Time) (*ResourceLimit, error) {
		rl := m.resourceLimits[resourceKey]
		if rl == nil {
			return nil, nil
		}
		snap := rl.snapshot()
		return &snap, nil
	})
}

// ListResourceLimits returns all shared resource limits ordered by resource_key ASC.
func (m *MemoryBackend) ListResourceLimits(ctx context.Context) ([]ResourceLimit, error) {
	return locked(m, ctx, func(time.Time) ([]ResourceLimit, error) {
		out := make([]ResourceLimit, 0, len(m.resourceLimits))
		for _, rl := range m.resourceLimits {
			out = append(out, rl.snapshot())
		}
		slices.SortFunc(out, func(a, b ResourceLimit) int { return strings.Compare(a.ResourceKey, b.ResourceKey) })
		return out, nil
	})
}
