import { bounded } from './metrics.js'
import { wait } from './policy.js'
import type { JobLoom, Observation } from './runtime.js'
import { check, integer } from './validation.js'

export interface WebhookConfig {
  /** Fixed operator-approved absolute HTTPS URL. HTTP requires a literal loopback IP. */
  target: string
  /** Waiting alerts (1–4096, default 64), in addition to one in flight. */
  capacity?: number
  /** Deadline per POST or inventory read (1–60000 ms, default 5000). */
  timeoutMs?: number
  /** Poll health and schedule failures, default 30000 ms. */
  sampleIntervalMs?: number
  /** Threshold on consecutive failures of any one schedule, default 3. */
  scheduleFailures?: number
  /** Threshold for one combined rescue pass, default 10. */
  rescueSpike?: number
}

export interface WebhookStatus {
  active: boolean
  delivered: number
  failed: number
  dropped: number
  sampleErrors: number
}

type Kind = 'job_dead' | 'lease_rescued_spike' | 'schedule_consecutive_failures' | 'backend_degraded'

function destination(value: string) {
  check(typeof value === 'string' && !/[?#\\\s\p{Cc}\p{Cs}]/u.test(value))
  // WHATWG URL canonicalizes numeric shortcuts and empty userinfo. Inspect
  // the supplied authority as well, before accepting a loopback exception.
  const raw = /^https?:\/\/([^/]+)/i.exec(value)?.[1]
  check(raw && !raw.includes('@') && !raw.endsWith(':'))
  let url: URL
  try { url = new URL(value) } catch { check(false) }
  check(url.hostname && !url.username && !url.password && url.port !== '0')
  if (url.protocol === 'http:') {
    const host = raw.replace(/:\d+$/, '')
    check((/^127\.\d+\.\d+\.\d+$/.test(host) && host === url.hostname) ||
      (host.startsWith('[') && url.hostname === '[::1]'))
  }
  return url.href
}

function validate(input: WebhookConfig): Required<WebhookConfig> {
  check(input && typeof input === 'object')
  return {
    target: destination(input.target),
    capacity: integer(input.capacity ?? 64, 1, 4096),
    timeoutMs: integer(input.timeoutMs ?? 5000, 1, 60000),
    sampleIntervalMs: integer(input.sampleIntervalMs ?? 30000, 1, 86400000),
    scheduleFailures: integer(input.scheduleFailures ?? 3), rescueSpike: integer(input.rescueSpike ?? 10),
  }
}

async function deliver(config: Required<WebhookConfig>, body: string, signal: AbortSignal) {
  try {
    return await bounded(config.timeoutMs, signal, async cancel => {
      const response = await fetch(config.target, {
        method: 'POST', body, signal: cancel, headers: { 'Content-Type': 'application/json' },
        credentials: 'omit', redirect: 'manual', referrerPolicy: 'no-referrer', cache: 'no-store',
      })
      // Do not buffer or inspect an untrusted response, even on an error.
      void response.body?.cancel().catch(() => {})
      return response.status >= 200 && response.status < 300
    })
  } catch { return false }
}

class Sender {
  readonly #queue: string[] = []
  #wake?: () => void

  constructor(private readonly config: Required<WebhookConfig>, private readonly signal: AbortSignal,
    private readonly status: WebhookStatus) {}

  #offer(kind: Kind, count: number) {
    if (this.signal.aborted) return
    if (this.#queue.length >= this.config.capacity) { this.status.dropped++; return }
    this.#queue.push(JSON.stringify({ spec_version: 'v1', kind, count }))
    this.#wake?.()
  }

  observe(event: Observation) {
    if (event.kind === 'job_settled' && event.status === 'dead') this.#offer('job_dead', 1)
    if (event.kind === 'rescued') {
      const count = event.jobs + event.schedules
      if (count >= this.config.rescueSpike) this.#offer('lease_rescued_spike', count)
    }
  }

  async drain() {
    while (!this.signal.aborted) {
      const payload = this.#queue.shift()
      if (payload === undefined) {
        await new Promise<void>(resolve => {
          this.#wake = () => {
            this.signal.removeEventListener('abort', this.#wake!)
            this.#wake = undefined
            resolve()
          }
          this.signal.addEventListener('abort', this.#wake, { once: true })
        })
      } else if (await deliver(this.config, payload, this.signal)) this.status.delivered++
      else this.status.failed++
    }
    this.status.dropped += this.#queue.length
    this.#queue.length = 0
  }

  async sample(app: JobLoom) {
    let degraded = false, failing = false, pending = false
    while (!this.signal.aborted) {
      try {
        const unhealthy = app.health().degraded
        // A disconnected authority can prevent the inventory read itself.
        if (unhealthy && !degraded) {
          this.#offer('backend_degraded', 1)
          degraded = true
        }
        // A timed-out third-party reader cannot accumulate concurrent calls.
        check(!pending, 'backend_unavailable')
        const rows = await bounded(this.config.timeoutMs, this.signal, async () => {
          pending = true
          try { return await app.backend.listSchedules() } finally { pending = false }
        })
        let count = 0
        for (const row of rows) count = Math.max(count, integer(row.consecutiveFailures, 0, Number.MAX_SAFE_INTEGER))
        const above = count >= this.config.scheduleFailures
        if (above && !failing) this.#offer('schedule_consecutive_failures', count)
        failing = above
        degraded = unhealthy
      } catch {
        // Never rearm on an incomplete sample.
        if (!this.signal.aborted) this.status.sampleErrors++
      }
      await wait(this.config.sampleIntervalMs, this.signal)
    }
  }
}

/** One explicitly supervised sender per runtime. No automatic retry or replay. */
export class Webhook {
  readonly #status: WebhookStatus = { active: false, delivered: 0, failed: 0, dropped: 0, sampleErrors: 0 }
  #sender?: Sender

  status() { return { ...this.#status } }
  observe(event: Observation) { this.#sender?.observe(event) }

  async run(app: JobLoom, config: WebhookConfig, signal: AbortSignal) {
    const options = validate(config)
    check(signal instanceof AbortSignal)
    if (signal.aborted) return
    check(!this.#sender, 'already_exists')
    const sender = this.#sender = new Sender(options, signal, this.#status)
    this.#status.active = true
    try { await Promise.all([sender.drain(), sender.sample(app)]) }
    finally {
      this.#sender = undefined
      this.#status.active = false
    }
  }
}
