import { exact } from '../dispatch-wire.js'
import { isOrdinal } from '../ordinal.js'
import { MAX_STEPS, validJobSteps } from '../step-wire.js'
import { normalizeTimezone } from '../timezone.js'
import type {
  AttemptView, ConfigSchemaView, ConfigView, DeadJobView, HealthSnapshot, JobSteps as JobStepsView, JobView, QueuePauseView,
  QueueStatsView, RunView, ScheduleRunView, ScheduleView, WorkerView,
} from '../types.js'
import type { Attempt, ConfigEntry, ConfigSchema, DeadJob, Job, QueuePause, QueueStats, Run, ScheduleRun, ScheduleState, Worker } from './domain.js'
import type { JobSteps } from './steps.js'
import { check, instant } from './validation.js'

function stamp(ms: number): string {
  return new Date(instant(ms)).toISOString()
}

function optional(ms?: number) { return ms === undefined ? undefined : stamp(ms) }

function ordinal(value: string) {
  check(isOrdinal(value), 'internal_error')
  return value
}

/** Allowlists rather than omissions: fields added to a storage row are
 * private by default, for mutations and history just as for list calls. */
export function jobView(j: Job, labels: ReadonlySet<string>): JobView {
  return {
    id: j.id, queue: j.queue, job_type: j.jobType, run_id: j.runId, status: j.status,
    priority: j.priority, max_attempts: j.maxAttempts, attempts: j.attempts, fencing_token: ordinal(j.fencingToken),
    created_at: stamp(j.createdAt), run_at: stamp(j.runAt), started_at: optional(j.startedAt),
    finished_at: optional(j.finishedAt), phase: j.phase && labels.has(j.phase) ? j.phase : undefined,
    last_error_code: j.lastErrorCode && labels.has(j.lastErrorCode) ? j.lastErrorCode : undefined,
  }
}

export function pauseView(pause: QueuePause): QueuePauseView {
  return { id: pause.id, queue: pause.queue, job_type: pause.jobType, paused_at: stamp(pause.pausedAt) }
}

export function deadView(job: DeadJob, labels: ReadonlySet<string>): DeadJobView {
  return {
    id: job.id, queue: job.queue, job_type: job.jobType, fencing_token: ordinal(job.fencingToken),
    finished_at: stamp(job.finishedAt),
    last_error_code: job.lastErrorCode && labels.has(job.lastErrorCode) ? job.lastErrorCode : undefined,
  }
}

export function attemptView(a: Attempt, labels: ReadonlySet<string>): AttemptView {
  return {
    id: a.id, job_id: a.jobId, status: a.status, attempt_no: ordinal(a.attemptNo), fencing_token: ordinal(a.fencingToken),
    started_at: stamp(a.startedAt), finished_at: optional(a.finishedAt),
    phase: a.phase && labels.has(a.phase) ? a.phase : undefined,
    error_code: a.errorCode && labels.has(a.errorCode) ? a.errorCode : undefined,
  }
}

const stepFields = ['ordinal', 'label', 'sizeBytes', 'committedAttempt', 'committedAt', 'reusedAttempt', 'reusedAt']

/** Reject mismatched or overexposed adapters before emitting any part of the
 * timeline. Labels require both a valid shape and an explicit host grant. */
export function jobStepsView(value: JobSteps, id: string, labels: ReadonlySet<string>): JobStepsView {
  check(exact(value, ['jobId', 'present', 'steps']) && Array.isArray(value.steps) && value.steps.length <= MAX_STEPS,
    'internal_error')
  const steps = value.steps.map(row => {
    check(exact(row, stepFields), 'internal_error')
    return {
      ordinal: row.ordinal, size_bytes: row.sizeBytes, label: row.label ?? null,
      committed_attempt: row.committedAttempt, committed_at: stamp(row.committedAt),
      reused_attempt: row.reusedAttempt ?? null, reused_at: optional(row.reusedAt) ?? null,
    }
  })
  const view = { job_id: value.jobId, present: value.present, steps }
  check(validJobSteps(view, id), 'internal_error')
  for (const row of steps) if (row.label !== null && !labels.has(row.label)) row.label = null
  return view
}

export function runView(r: Run): RunView {
  return {
    id: r.id, queue: r.queue, task_type: r.taskType, status: r.status, control_status: r.controlStatus,
    parent_run_id: r.parentRunId, rerun_kind: r.rerunKind, run_concurrency: r.runConcurrency,
    total_items: r.totalItems, completed_items: r.completedItems, running_items: r.runningItems,
    failed_items: r.failedItems, cancelled_items: r.cancelledItems, created_at: stamp(r.createdAt),
    started_at: optional(r.startedAt), finished_at: optional(r.finishedAt),
  }
}

export function scheduleView(s: Omit<ScheduleState, 'updatedAt'>): ScheduleView {
  return {
    id: s.id, name: s.name, timezone: normalizeTimezone(s.timezone) ?? s.timezone, mode: s.mode,
    cron_expr: s.cronExpr, interval_seconds: s.intervalSeconds,
    allow_concurrent: s.allowConcurrent, enabled: s.enabled, paused: s.paused, running_run_id: s.runningRunId,
    next_run_at: optional(s.nextRunAt), last_run_at: optional(s.lastRunAt), last_status: s.lastStatus,
    last_duration_ms: s.lastDurationMs, consecutive_failures: s.consecutiveFailures,
  }
}

export function executionView(r: ScheduleRun): ScheduleRunView {
  return {
    id: r.id, schedule_id: r.scheduleId, instance_id: r.instanceId, trigger_source: r.triggerSource,
    status: r.status, scheduled_for: optional(r.scheduledFor), started_at: stamp(r.startedAt),
    finished_at: optional(r.finishedAt), duration_ms: r.durationMs,
  }
}

export function statsView(row: QueueStats): QueueStatsView {
  return {
    queue: row.queue, pending: row.pending, retry_wait: row.retry_wait, running: row.running,
    dead: row.dead, completed: row.completed, cancelled: row.cancelled,
  }
}

export function workerView(w: Worker): WorkerView {
  return {
    worker_id: w.workerId,
    service_name: w.serviceName,
    queues: [...w.queues],
    job_types: [...w.jobTypes],
    concurrency: w.concurrency,
    status: w.status,
    started_at: stamp(w.startedAt),
    last_heartbeat_at: stamp(w.lastHeartbeatAt),
    expires_at: stamp(w.expiresAt),
  }
}

export function configView(c: ConfigEntry): ConfigView {
  return {
    scope_type: c.scopeType,
    scope_id: c.scopeId,
    namespace: c.namespace,
    config: c.config,
    revision: c.revision,
    updated_by: c.updatedBy ?? null,
    updated_at: stamp(c.updatedAt),
  }
}

export function configSchemaView(s: ConfigSchema): ConfigSchemaView {
  return {
    namespace: s.namespace,
    schema: s.schema,
    description: s.description ?? null,
    updated_at: stamp(s.updatedAt),
  }
}

export function healthView(s: HealthSnapshot): HealthSnapshot {
  const fallback = s.backend_mode === 'redis_memory_fallback', degraded = fallback || s.degraded
  return {
    service_name: s.service_name, instance_id: s.instance_id, leadership: s.leadership, degraded,
    degraded_reason: degraded ? (fallback ? 'local memory fallback' : 'backend degraded') : undefined,
    backend_mode: s.backend_mode, spec_version: 'v1', timestamp: stamp(Date.parse(s.timestamp)),
  }
}
