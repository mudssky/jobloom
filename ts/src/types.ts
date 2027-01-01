/** Public Ops projections only. Never send storage rows to a browser. */
export type BackendMode = 'memory' | 'sqlite' | 'postgres' | 'redis' | 'redis_memory_fallback'
export type LeadershipState = 'single' | 'leader' | 'standby' | 'unavailable'
export type JobStatus = 'pending' | 'running' | 'retry_wait' | 'completed' | 'dead' | 'cancelled'
export type RunStatus = 'pending' | 'running' | 'completed' | 'failed' | 'partial_failed' | 'cancelled'
export type WorkerStatus = 'online' | 'draining' | 'offline'
export type ConfigScopeType = 'global' | 'service' | 'queue' | 'worker'

/** A stable machine code; the HTTP status alone does not establish write safety. */
export const errorCodes = [
  'not_found', 'already_exists', 'fencing_mismatch', 'schedule_already_running',
  'invalid_state_transition', 'rate_limited', 'backend_unavailable',
  'registry_not_configured', 'invalid_argument', 'outcome_unknown',
  'unauthorized', 'forbidden', 'internal_error',
] as const
export type ErrorCode = typeof errorCodes[number]

export interface HealthSnapshot {
  service_name: string
  instance_id: string
  backend_mode: BackendMode
  degraded: boolean
  degraded_reason?: string | null
  leadership: LeadershipState
  spec_version: 'v1'
  timestamp: string
}

export interface ScheduleView {
  id: string
  name: string
  cron_expr?: string | null
  interval_seconds?: number | null
  timezone: string
  mode: 'cas' | 'leader'
  allow_concurrent: boolean
  enabled: boolean
  paused: boolean
  running_run_id?: string | null
  next_run_at?: string | null
  last_run_at?: string | null
  last_status?: 'completed' | 'failed' | 'skipped' | null
  last_duration_ms?: number | null
  consecutive_failures: number
}

export interface ScheduleRunView {
  id: string
  schedule_id: string
  trigger_source: 'schedule' | 'manual' | 'event'
  instance_id: string
  status: 'running' | 'completed' | 'failed' | 'skipped'
  scheduled_for?: string | null
  started_at: string
  finished_at?: string | null
  duration_ms?: number | null
}

export interface RunView {
  id: string
  task_type: string
  queue: string
  status: RunStatus
  control_status: 'active' | 'paused' | 'cancelled'
  parent_run_id?: string | null
  rerun_kind?: 'failed' | 'clone' | null
  run_concurrency: number
  total_items: number
  completed_items: number
  failed_items: number
  cancelled_items: number
  running_items: number
  created_at: string
  started_at?: string | null
  finished_at?: string | null
}

export interface JobView {
  id: string
  run_id?: string | null
  queue: string
  job_type: string
  priority: number
  status: JobStatus
  phase?: string | null
  attempts: number
  max_attempts: number
  /** Exact signed-64-bit magnitude; never round through a JS number. */
  fencing_token: string
  last_error_code?: string | null
  created_at: string
  run_at: string
  started_at?: string | null
  finished_at?: string | null
}

export interface AttemptView {
  id: string
  job_id: string
  attempt_no: string
  fencing_token: string
  status: 'running' | 'completed' | 'retry' | 'failed' | 'lost'
  phase?: string | null
  error_code?: string | null
  started_at: string
  finished_at?: string | null
}

export interface QueueStatsView {
  queue: string
  pending: number
  running: number
  retry_wait: number
  completed: number
  dead: number
  cancelled: number
}

export interface WorkerView {
  worker_id: string
  service_name: string
  queues: string[]
  job_types: string[]
  concurrency: number
  status: WorkerStatus
  started_at: string
  last_heartbeat_at: string
  expires_at: string
}

export interface WorkerList {
  workers: WorkerView[]
}

export interface WorkerQuery {
  status?: WorkerStatus
  queue?: string
  job_type?: string
}

export interface ConfigView {
  scope_type: ConfigScopeType
  scope_id: string
  namespace: string
  config: Record<string, unknown>
  revision: number
  updated_by?: string | null
  updated_at: string
}

export interface ConfigList {
  configs: ConfigView[]
}

export interface ConfigQuery {
  namespace?: string
  scope_type?: ConfigScopeType
  scope_id?: string
}

export interface UpsertConfigRequest {
  scope_type: ConfigScopeType
  scope_id: string
  namespace?: string
  config: Record<string, unknown>
  expected_revision?: number
  updated_by?: string
}

export interface DeleteConfigRequest {
  scope_type: ConfigScopeType
  scope_id: string
  namespace?: string
}

export interface DeleteConfigResponse {
  deleted: boolean
}

export interface ConfigSchemaView {
  namespace: string
  schema: Record<string, unknown>
  description?: string | null
  updated_at: string
}

export interface ConfigSchemaList {
  schemas: ConfigSchemaView[]
}

export type BatchRetryItem =
  | { id: string; ok: true }
  | { id: string; ok: false; error: { code: ErrorCode; message: string } }

/** Reuse a cursor only with the same filters and service. */
export interface PageQuery {
  limit?: number
  cursor?: string
}
export interface RunQuery extends PageQuery {
  status?: RunStatus
}
export interface JobQuery extends PageQuery {
  queue?: string
  status?: JobStatus
  run_id?: string
  job_type?: string
}
export type Page<K extends string, T> = Record<K, T[]> & { next_cursor?: string }

/** Exact pause scope. Omitting job_type targets only the queue. */
export interface QueuePauseTarget {
  queue: string
  job_type?: string
}

/** State of this scope; other restrictions may still block claims. */
export interface QueuePauseState extends QueuePauseTarget {
  paused: boolean
}

/** Active pause with stable identity until it is resumed. */
export interface QueuePauseView extends QueuePauseTarget {
  id: string
  paused_at: string
}

/** Active scopes in descending pause time and ID order. */
export interface QueuePauseQuery extends PageQuery {
  queue?: string
}

/** Standalone dead Jobs filtered before paging; time bounds are UTC RFC3339 ms. */
export interface DeadJobQuery extends QueuePauseQuery {
  job_type?: string
  error_code?: string
  /** Inclusive. */
  finished_from?: string
  /** Exclusive. */
  finished_before?: string
}

/** Proof of the particular death that was reviewed. */
export interface DeadJobTarget {
  id: string
  fencing_token: string
}

/** Public preview contains no payload, raw key, lease or failure text. */
export interface DeadJobView extends DeadJobTarget {
  queue: string
  job_type: string
  finished_at: string
  last_error_code?: string | null
}

/** Confirm 1–100 distinct IDs and their tokens, never a query. */
export interface ReplayDeadJobsRequest {
  targets: readonly DeadJobTarget[]
  max_per_second?: number
}

/** One expiry pass, independent of retention or automatic maintenance. */
export interface ExpireJobsRequest {
  limit?: number
}

/** Full replacement of a public Enqueue definition. Input is write-only. */
export interface DeclareScheduleRequest {
  id: string
  expected_revision: number
  queue: string
  job_type: string
  input: Record<string, unknown>
  name?: string
  interval_seconds?: number
  cron_expr?: string
  /** The Ops client normalizes IANA aliases before sending a declaration. */
  timezone?: string
  mode?: 'cas' | 'leader'
}

/** An exact positive revision; never rebase a stale request automatically. */
export interface UnregisterScheduleRequest {
  id: string
  expected_revision: number
}

/** Conditional pause or resumption of an Enqueue schedule only. */
export interface SetSchedulePausedRequest extends UnregisterScheduleRequest {
  paused: boolean
}

/** The caller supplies one opaque 32-lowercase-hex manual intent. */
export interface DispatchScheduleRequest extends UnregisterScheduleRequest {
  request_id: string
}

/** Exact lookup can include a tombstone; the live inventory never does. */
export interface ScheduleDefinitionQuery { id?: string }

/** The inner calendar retains the original ScheduleView wire shape. */
export interface ScheduleDefinition {
  id: string
  kind: 'callback' | 'enqueue'
  revision: number
  deleted: boolean
  schedule?: ScheduleView
  queue?: string
  job_type?: string
}

/** Confirmed admission, independent of later Job outcome or retention. */
export interface ScheduleDelivery {
  id: string
  schedule_id: string
  revision: number
  trigger_source: 'manual' | 'schedule'
  scheduled_for: string | null
  started_at: string
  outcome: 'enqueued' | 'deduplicated'
  job_id: string
  job_status: JobStatus | null
}

/** An immutable generation with an optional live target status. */
export interface RunFinish {
  run_id: string
  terminal_generation: string
  status: Exclude<RunStatus, 'pending' | 'running'>
  total_items: number
  completed_items: number
  failed_items: number
  cancelled_items: number
  finished_at: string
  outcome: 'enqueued' | 'skipped'
  job_id?: string
  job_status?: JobStatus | null
}

/** Newest 16 generations, ordered numerically without Number conversion. */
export interface RunFinishHistory {
  finishes: RunFinish[]
  truncated: boolean
}

export type ScheduleDefinitions = { definitions: ScheduleDefinition[] }
export type ScheduleDeliveryPage = Page<'deliveries', ScheduleDelivery>
export type ScheduleDefinitionView = ScheduleDefinition
export type ScheduleDeliveryView = ScheduleDelivery
export type RunFinishView = RunFinish

/** Reviewed checkpoint metadata only. A reuse marks a stored hit, not
 * delivery of the reply or successful completion of any external work. */
export interface JobStepView {
  ordinal: number
  label: string | null
  size_bytes: number
  committed_attempt: string
  committed_at: string
  reused_attempt: string | null
  reused_at: string | null
}

/** A missing or cleaned Job differs from a retained Job with no steps. */
export interface JobSteps {
  job_id: string
  present: boolean
  steps: JobStepView[]
}
