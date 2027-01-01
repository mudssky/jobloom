import type {
  AttemptView,
  DeadJobView,
  HealthSnapshot,
  JobStepView,
  JobView,
  QueueStatsView,
  RunFinish,
  RunView,
  ScheduleDefinition,
  ScheduleDelivery,
  ScheduleRunView,
  ScheduleView,
  WorkerView,
} from 'jobloom'

export const stamp = '2026-03-04T05:06:07.000Z'
export const checkpoint: JobStepView = {
  ordinal: 1,
  label: 'Read input',
  size_bytes: 24,
  committed_attempt: '9007199254740993',
  committed_at: stamp,
  reused_attempt: '9007199254740994',
  reused_at: '2026-03-04T05:07:08.000Z',
}
export const health: HealthSnapshot = {
  service_name: 'Reader',
  instance_id: 'reader-01',
  backend_mode: 'sqlite',
  degraded: false,
  spec_version: 'v1',
  leadership: 'single',
  timestamp: stamp,
}
export const schedule: ScheduleView = {
  id: 'hourly',
  name: 'Hourly',
  interval_seconds: 3600,
  enabled: true,
  paused: false,
  timezone: 'UTC',
  mode: 'cas',
  allow_concurrent: false,
  next_run_at: stamp,
  consecutive_failures: 0,
}
export const event: ScheduleRunView = {
  id: 'fire',
  schedule_id: schedule.id,
  trigger_source: 'manual',
  instance_id: 'reader-01',
  status: 'running',
  started_at: stamp,
}
export const job: JobView = {
  id: 'id-1',
  queue: 'normal',
  job_type: 'fetch',
  priority: 0,
  status: 'dead',
  attempts: 3,
  max_attempts: 3,
  fencing_token: '9007199254740993',
  created_at: stamp,
  run_at: stamp,
  finished_at: stamp,
}
export const death: DeadJobView = {
  id: job.id,
  queue: job.queue,
  job_type: job.job_type,
  finished_at: stamp,
  fencing_token: job.fencing_token,
  last_error_code: 'bad.input',
}
export const attempt: AttemptView = {
  id: 'attempt',
  job_id: job.id,
  attempt_no: '9007199254740993',
  fencing_token: job.fencing_token,
  status: 'failed',
  started_at: stamp,
  finished_at: stamp,
}
export const run: RunView = {
  id: 'batch',
  task_type: 'collect',
  queue: 'normal',
  status: 'running',
  control_status: 'active',
  run_concurrency: 2,
  total_items: 10,
  completed_items: 2,
  failed_items: 1,
  cancelled_items: 1,
  running_items: 1,
  created_at: stamp,
  started_at: stamp,
}
export const queue: QueueStatsView = {
  queue: 'normal',
  pending: 5,
  running: 1,
  retry_wait: 2,
  dead: 2,
  cancelled: 0,
  completed: 8,
}
export const worker: WorkerView = {
  worker_id: 'worker-py-1',
  service_name: 'Reader',
  queues: ['normal'],
  job_types: ['fetch'],
  concurrency: 2,
  status: 'online',
  started_at: stamp,
  last_heartbeat_at: stamp,
  expires_at: stamp,
}

export function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), { status, headers: { 'content-type': 'application/json' } })
}
export const single = {
  source: 'single',
  layout: 'embed',
  permissions: ['ops:read', 'ops:control', 'ops:replay'],
}
export const gateway = { source: 'gateway', layout: 'standalone' }
export const services = ['east', 'west'].map((id) => ({
  id,
  base_path: `/services/${id}`,
  permissions: single.permissions,
}))

export const callback: ScheduleDefinition = {
  id: schedule.id,
  kind: 'callback',
  revision: 1,
  deleted: false,
  schedule,
}
export const definition: ScheduleDefinition = {
  id: schedule.id,
  kind: 'enqueue',
  revision: 3,
  deleted: false,
  schedule,
  queue: job.queue,
  job_type: job.job_type,
}
export const delivery: ScheduleDelivery = {
  id: `srun_${'c'.repeat(32)}`,
  schedule_id: schedule.id,
  revision: definition.revision,
  trigger_source: 'manual',
  started_at: stamp,
  scheduled_for: null,
  outcome: 'enqueued',
  job_id: job.id,
  job_status: job.status,
}
export const finish: RunFinish = {
  run_id: run.id,
  terminal_generation: '1',
  status: 'failed',
  total_items: 2,
  completed_items: 0,
  failed_items: 2,
  cancelled_items: 0,
  finished_at: stamp,
  outcome: 'enqueued',
  job_id: job.id,
  job_status: 'pending',
}
