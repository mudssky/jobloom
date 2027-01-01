import type {
  DeadJobQuery,
  HealthSnapshot,
  JobQuery,
  JobView,
  QueueStatsView,
  RunStatus,
  RunView,
  ScheduleView,
  WorkerStatus,
} from 'jobloom'
import type { Service } from './data'
import type { Key } from './i18n'
import type { IconName } from './icons'

export const pages = {
  overview: 'grid',
  schedules: 'clock',
  runs: 'layers',
  jobs: 'list',
  queues: 'pause',
  dlq: 'inbox',
  workers: 'server',
  configs: 'sliders',
} as const satisfies Record<string, IconName>

export type Page = keyof typeof pages
export interface Filters extends Omit<DeadJobQuery, 'cursor'> {
  run_id?: string
  status?: JobQuery['status']
  lifecycle?: RunStatus
  schedule?: 'active' | 'paused' | 'running' | 'disabled'
  worker?: WorkerStatus
  search?: string
}
export interface Route {
  page: Page
  scope: string | null
  filters: Filters
}

export interface Snapshot {
  service: Service
  title: string
  health?: HealthSnapshot
  queues?: QueueStatsView[]
  error?: Error
  at: number
}

export type Entity =
  | { kind: 'job'; item: JobView; service: Service }
  | { kind: 'run'; item: RunView; service: Service }
  | { kind: 'schedule'; item: ScheduleView; service: Service; accepted?: string }

export function entityName(target: Entity) {
  switch (target.kind) {
    case 'job':
      return target.item.job_type
    case 'run':
      return target.item.task_type
    case 'schedule':
      return target.item.name
  }
}

type Label<K> = K extends `status.${infer Code}` ? Code : never
export type Status = Label<Key>
export function tone(status: Status) {
  switch (status) {
    case 'running':
      return 'action'
    case 'active':
    case 'completed':
    case 'normal':
    case 'online':
      return 'good'
    case 'retry':
    case 'retry_wait':
    case 'partial_failed':
    case 'degraded':
    case 'draining':
      return 'warn'
    case 'dead':
    case 'failed':
    case 'lost':
      return 'bad'
    default:
      return 'neutral'
  }
}

export const timeZone = Intl.DateTimeFormat().resolvedOptions().timeZone
export function scheduleState(row: ScheduleView) {
  if (!row.enabled) return 'disabled'
  if (row.running_run_id) return 'running'
  return row.paused ? 'paused' : 'active'
}
export function lag(row: ScheduleView, now: number) {
  return row.enabled && !row.paused && row.next_run_at ? Math.max(0, now - Date.parse(row.next_run_at)) : 0
}
export function runStats(row: RunView, now: number) {
  const done = row.completed_items + row.failed_items + row.cancelled_items
  const elapsed = row.started_at
    ? (row.finished_at ? Date.parse(row.finished_at) : now) - Date.parse(row.started_at)
    : 0
  const rate = elapsed > 0 && done > 0 ? (done * 60000) / elapsed : 0
  const finished = !['pending', 'running'].includes(row.status)
  const estimate =
    row.status === 'running' && row.control_status === 'active' && rate > 0 && row.total_items > done
  return {
    done,
    finished,
    percent: done === row.total_items ? 100 : Math.min(99, Math.round((done / row.total_items) * 100)),
    display: !finished && row.control_status === 'paused' ? ('paused' as const) : row.status,
    rate,
    eta: estimate ? Math.ceil((row.total_items - done) / rate) : null,
  }
}

export const metricNames = ['pending', 'running', 'retry_wait', 'dead', 'completed'] as const
export function totals(services: Snapshot[]) {
  const summary = { pending: 0, running: 0, retry_wait: 0, dead: 0, completed: 0 }
  for (const target of services)
    for (const q of target.queues ?? []) {
      for (const status of metricNames) summary[status] += q[status]
    }
  return summary
}

/** A bounded sample of *current terminal rows*, not a historical counter.
 * Compare times using the target clock; the plot labels use relative offsets. */
export function activity(rows: JobView[], now: number, period: number) {
  const slots = new Map<string, { completed: number; dead: number }[]>()
  const span = period * 60000
  for (const row of rows) {
    if (!row.finished_at || (row.status !== 'completed' && row.status !== 'dead')) continue
    const offset = Date.parse(row.finished_at) - now + span
    if (offset < 0 || offset > span) continue
    const bins = slots.get(row.queue) ?? Array.from({ length: 60 }, () => ({ completed: 0, dead: 0 }))
    const bin = bins[Math.min(59, Math.floor((offset * 60) / span))]
    if (bin) bin[row.status]++
    slots.set(row.queue, bins)
  }
  return slots
}

export function matches(text: string, ...fields: (string | undefined | null)[]) {
  const haystack = fields.join(' ').toLowerCase()
  return text
    .trim()
    .toLowerCase()
    .split(/\s+/)
    .every((word) => haystack.includes(word))
}
