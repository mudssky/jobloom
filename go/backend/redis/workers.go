package redis

import (
	"context"

	jl "github.com/mudssky/jobloom/go"
)

// UpsertWorker registers or refreshes a worker record in Redis while preserving started_at.
func (b *Backend) UpsertWorker(ctx context.Context, reg jl.WorkerRegistration) (jl.Worker, error) {
	reg, err := reg.NormalizeUpsert()
	if err != nil {
		return jl.Worker{}, err
	}
	p := args{
		"worker_id":    reg.WorkerID,
		"service_name": reg.ServiceName,
		"queues":       jl.CloneStrings(reg.Queues),
		"job_types":    jl.CloneStrings(reg.JobTypes),
		"concurrency":  reg.Concurrency,
		"status":       reg.Status,
		"ttl_ms":       reg.TTL.Milliseconds(),
	}
	if len(reg.Metadata) > 0 {
		p["metadata_json"] = string(reg.Metadata)
	}
	return one[jl.Worker](ctx, b, "upsert_worker", p)
}

// HeartbeatWorker refreshes an existing worker's TTL and optional fields in Redis.
func (b *Backend) HeartbeatWorker(ctx context.Context, reg jl.WorkerRegistration) (jl.Worker, error) {
	reg, err := reg.NormalizeHeartbeat()
	if err != nil {
		return jl.Worker{}, err
	}
	p := args{
		"worker_id": reg.WorkerID,
		"ttl_ms":    reg.TTL.Milliseconds(),
	}
	if reg.Status != "" {
		p["status"] = reg.Status
	}
	if reg.Queues != nil {
		p["queues"] = jl.CloneStrings(reg.Queues)
	}
	if reg.JobTypes != nil {
		p["job_types"] = jl.CloneStrings(reg.JobTypes)
	}
	if reg.Concurrency != 0 {
		p["concurrency"] = reg.Concurrency
	}
	if len(reg.Metadata) > 0 {
		p["metadata_json"] = string(reg.Metadata)
	}
	return one[jl.Worker](ctx, b, "heartbeat_worker", p)
}

// DeregisterWorker marks an existing worker offline with an immediate expiry in Redis.
func (b *Backend) DeregisterWorker(ctx context.Context, workerID string) (bool, error) {
	if !jl.ValidWorkerID(workerID) {
		return false, jl.ErrInvalidArgument
	}
	var removed bool
	if err := b.dispatch(ctx, "deregister_worker", args{"worker_id": workerID}, &removed); err != nil {
		return false, err
	}
	return removed, nil
}

// ListWorkers returns matching workers ordered by worker_id ASC, projecting
// expired online or draining records as offline against Redis TIME.
func (b *Backend) ListWorkers(ctx context.Context, filter jl.WorkerFilter) ([]jl.Worker, error) {
	filter, err := filter.Normalize()
	if err != nil {
		return nil, err
	}
	p := args{}
	if filter.Status != "" {
		p["status"] = filter.Status
	}
	if filter.Queue != "" {
		p["queue"] = filter.Queue
	}
	if filter.JobType != "" {
		p["job_type"] = filter.JobType
	}
	return many[jl.Worker](ctx, b, "list_workers", p)
}

// SetResourceLimit creates or updates a shared resource limit in Redis while preserving explicit cooldown.
func (b *Backend) SetResourceLimit(ctx context.Context, limit jl.ResourceLimit) (jl.ResourceLimit, error) {
	limit, err := limit.Normalize()
	if err != nil {
		return jl.ResourceLimit{}, err
	}
	p := args{"resource_key": limit.ResourceKey}
	if limit.MaxConcurrency != nil {
		p["max_concurrency"] = *limit.MaxConcurrency
	}
	if limit.MinInterval != nil {
		p["min_interval_ms"] = limit.MinInterval.Milliseconds()
	}
	return one[jl.ResourceLimit](ctx, b, "upsert_resource_limit", p)
}

// DeleteResourceLimit removes a shared resource limit in Redis if present.
func (b *Backend) DeleteResourceLimit(ctx context.Context, resourceKey string) (bool, error) {
	if !jl.ValidResourceKey(resourceKey) {
		return false, jl.ErrInvalidArgument
	}
	var removed bool
	if err := b.dispatch(ctx, "delete_resource_limit", args{"resource_key": resourceKey}, &removed); err != nil {
		return false, err
	}
	return removed, nil
}

// GetResourceLimit looks up a shared resource limit in Redis; returns nil if absent.
func (b *Backend) GetResourceLimit(ctx context.Context, resourceKey string) (*jl.ResourceLimit, error) {
	if !jl.ValidResourceKey(resourceKey) {
		return nil, jl.ErrInvalidArgument
	}
	var r *row[jl.ResourceLimit]
	if err := b.dispatch(ctx, "get_resource_limit", args{"resource_key": resourceKey}, &r); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, nil
	}
	v := r.value
	return &v, nil
}

// ListResourceLimits lists all configured shared resource limits ordered by resource_key ASC.
func (b *Backend) ListResourceLimits(ctx context.Context) ([]jl.ResourceLimit, error) {
	return many[jl.ResourceLimit](ctx, b, "list_resource_limits", args{})
}
