import { JobLoomError } from './domain.js'
import { abortable } from './policy.js'
import type { JobLoom, Observation } from './runtime.js'
import type { ScanProgress } from './scheduler.js'
import { check, instant, integer } from './validation.js'

/** Stop awaiting even an uncooperative third-party reader. Fetch receives
 * the same cancellation signal, so expiry also closes the network request. */
export async function bounded<T>(ms: number, parent: AbortSignal | undefined,
  read: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const timeout = new AbortController()
  const signal = parent ? AbortSignal.any([parent, timeout.signal]) : timeout.signal
  const timer = setTimeout(() => timeout.abort(), ms)
  try { return await abortable(signal, () => read(signal)) }
  finally { clearTimeout(timer) }
}

const bounds = [10, 100, 1000, 10000, 60000, 300000, Infinity]

class Histogram {
  readonly #buckets = bounds.map(() => 0)
  #sum = 0

  record(ms: number) {
    if (!Number.isSafeInteger(ms)) return
    ms = Math.max(0, ms)
    this.#sum += ms
    for (let i = 0; i < bounds.length; i++) {
      if (ms <= bounds[i]!) this.#buckets[i] = this.#buckets[i]! + 1
    }
  }

  format(name: string) {
    return [
      '# TYPE ' + name + ' histogram',
      ...bounds.map((limit, i) =>
        name + '_bucket{le="' + (limit === Infinity ? '+Inf' : limit / 1000) + '"} ' + this.#buckets[i]),
      name + '_sum ' + this.#sum / 1000,
      name + '_count ' + this.#buckets.at(-1),
    ]
  }
}

function scalar(name: string, type: 'counter' | 'gauge', value: number) {
  return ['# TYPE ' + name + ' ' + type, name + ' ' + value]
}

/** Only numbers and the fixed bucket boundaries reach the exposition. */
export class Metrics {
  readonly wait = new Histogram()
  readonly #duration = new Histogram()
  #rescued = 0
  #fencing = 0

  constructor(private readonly scan: () => ScanProgress | undefined) {}

  observe(event: Observation) {
    if (event.kind === 'job_settled') this.#duration.record(event.durationMs)
    if (event.kind === 'rescued') this.#rescued += event.jobs + event.schedules
    if (event.kind === 'error' && event.code === 'fencing_mismatch') this.#fencing++
  }

  async collect(app: JobLoom, signal?: AbortSignal) {
    try {
      const { backend } = app
      const [queues, schedules, clock] = await bounded(5000, signal, () =>
        Promise.all([backend.queueStats(), backend.listSchedules(), backend.now()]))
      const now = instant(clock)
      let depth = 0, lag = 0
      for (const q of queues) {
        depth += integer(q.pending, 0, Number.MAX_SAFE_INTEGER) + integer(q.retry_wait, 0, Number.MAX_SAFE_INTEGER)
        check(Number.isSafeInteger(depth))
      }
      for (const s of schedules) {
        if (s.enabled && !s.paused && s.nextRunAt !== undefined) lag = Math.max(lag, now - instant(s.nextRunAt))
      }
      const degraded = app.health().degraded
      check(typeof degraded === 'boolean')
      const scan = this.scan()
      const elapsed = scan?.startedAt === undefined ? 0 : (performance.now() - scan.startedAt) / 1000
      return [
        ...this.wait.format('jobloom_queue_wait_seconds'),
        ...this.#duration.format('jobloom_job_duration_seconds'),
        ...scalar('jobloom_queue_depth', 'gauge', depth),
        ...scalar('jobloom_schedule_lag_seconds', 'gauge', lag / 1000),
        ...scalar('jobloom_lease_rescued_total', 'counter', this.#rescued),
        ...scalar('jobloom_fencing_mismatch_total', 'counter', this.#fencing),
        ...scalar('jobloom_backend_degraded', 'gauge', degraded ? 1 : 0),
        ...scalar('jobloom_scheduler_scan_in_progress_seconds', 'gauge', elapsed),
        ...scalar('jobloom_scheduler_consecutive_failures', 'gauge', scan?.failures ?? 0),
      ].join('\n') + '\n'
    } catch { throw new JobLoomError('backend_unavailable') }
  }
}
