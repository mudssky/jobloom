export type BackendMode =
  | 'memory'
  | 'sqlite'
  | 'postgres'
  | 'redis'
  | 'redis_memory_fallback'

export type LeadershipState = 'single' | 'leader' | 'standby' | 'unavailable'

export type JobStatus =
  | 'pending'
  | 'running'
  | 'retry_wait'
  | 'completed'
  | 'dead'
  | 'cancelled'

export type RunStatus =
  | 'pending'
  | 'running'
  | 'completed'
  | 'failed'
  | 'partial_failed'
  | 'cancelled'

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
  enabled: boolean
  paused: boolean
  running_run_id?: string | null
  next_run_at?: string | null
  last_run_at?: string | null
  last_status?: 'running' | 'completed' | 'failed' | 'skipped' | null
  last_duration_ms?: number | null
  last_summary?: string | null
  last_error?: string | null
  consecutive_failures: number
}

export interface ScheduleRunView {
  id: string
  schedule_id: string
  trigger_source: 'schedule' | 'manual' | 'event'
  instance_id: string
  status: 'running' | 'completed' | 'failed' | 'skipped'
  summary?: string | null
  error_message?: string | null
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
  total_items: number
  completed_items: number
  failed_items: number
  cancelled_items: number
  created_at: string
}

export interface JobView {
  id: string
  run_id?: string | null
  queue: string
  job_type: string
  item_key?: string | null
  dedup_key?: string | null
  priority: number
  status: JobStatus
  phase?: string | null
  attempts: number
  max_attempts: number
  fencing_token: number
  last_error_code?: string | null
  last_error_message?: string | null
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

/** Zero-dependency typed client for any service mounting JobLoom Spec v1 Ops API. */
export class JobLoomOpsClient {
  private readonly baseUrl: string
  private readonly headers: Record<string, string>

  constructor(baseUrl: string, token?: string) {
    this.baseUrl = baseUrl.replace(/\/+$/, '')
    this.headers = token ? { Authorization: `Bearer ${token}` } : {}
  }

  private async request<T>(path: string, init?: RequestInit): Promise<T> {
    const resp = await fetch(`${this.baseUrl}${path}`, {
      ...init,
      headers: {
        'Content-Type': 'application/json',
        ...this.headers,
        ...init?.headers,
      },
    })
    if (!resp.ok) {
      const body = await resp.text().catch(() => '')
      throw new Error(`JobLoom API ${resp.status} ${path}: ${body}`)
    }
    return (await resp.json()) as T
  }

  health(): Promise<HealthSnapshot> {
    return this.request('/api/v1/health')
  }

  listSchedules(): Promise<{ schedules: ScheduleView[] }> {
    return this.request('/api/v1/schedules')
  }

  triggerScheduleNow(id: string): Promise<ScheduleRunView> {
    return this.request(`/api/v1/schedules/${encodeURIComponent(id)}/run`, {
      method: 'POST',
    })
  }

  listRuns(): Promise<{ runs: RunView[] }> {
    return this.request('/api/v1/runs')
  }

  rerunFailed(runId: string): Promise<RunView> {
    return this.request(
      `/api/v1/runs/${encodeURIComponent(runId)}/rerun-failed`,
      { method: 'POST' },
    )
  }

  listJobs(query?: {
    queue?: string
    status?: JobStatus
    run_id?: string
  }): Promise<{ jobs: JobView[] }> {
    const params = new URLSearchParams()
    if (query?.queue) params.set('queue', query.queue)
    if (query?.status) params.set('status', query.status)
    if (query?.run_id) params.set('run_id', query.run_id)
    const qs = params.toString()
    return this.request(`/api/v1/jobs${qs ? `?${qs}` : ''}`)
  }

  queueStats(): Promise<{ queues: QueueStatsView[] }> {
    return this.request('/api/v1/queues/stats')
  }
}
