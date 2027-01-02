import type { Job, JsonValue } from './domain.js'
import { Events } from './events.js'
import { errorResponse, opsPrefix, requireGrant } from './fetch.js'
import type { FetchHandler, FetchOptions } from './fetch.js'
import { Metrics } from './metrics.js'
import type { Awaitable } from './policy.js'
import type { JobLoom, Observation } from './runtime.js'
import type { ScanProgress } from './scheduler.js'
import { check, json } from './validation.js'
import { Webhook } from './webhook.js'
import type { WebhookConfig, WebhookStatus } from './webhook.js'

export type MonitorFetchOptions = Pick<FetchOptions, 'mount' | 'authorize'>
export type PayloadRedactor = (payload: JsonValue) => Awaitable<JsonValue | undefined>

/** Optional per-runtime monitor. No transport, sampling or timer on import. */
export interface Monitor {
  /** Live Prometheus 0.0.4 scrape. A failed required read rejects the scrape. */
  metrics(signal?: AbortSignal): Promise<string>
  /** Serve only authenticated GET /api/v1/metrics and /api/v1/events. */
  createFetchHandler(options?: MonitorFetchOptions): FetchHandler
  /** Explicit local diagnostic only. Never invoked by public telemetry. */
  privatePayload(job: Job, redactor?: PayloadRedactor): Promise<JsonValue | undefined>
  /** Supervise a single bounded sender and polling loop until host cancellation. */
  runWebhook(config: WebhookConfig, signal: AbortSignal): Promise<void>
  /** Detached process-local counts, never destinations or driver messages. */
  webhookStatus(): WebhookStatus
}

async function privatePayload(job: Job, redactor?: PayloadRedactor) {
  if (!redactor) return undefined
  try {
    const result = await redactor(json(job.payload))
    return result === undefined ? undefined : json(result)
  } catch { return undefined }
}

function handler(app: JobLoom, metrics: Metrics, events: Events, options: MonitorFetchOptions): FetchHandler {
  const prefix = opsPrefix(options.mount), authorize = options.authorize
  return async request => {
    try {
      const url = new URL(request.url)
      const stream = url.pathname === prefix + 'events'
      check(request.method === 'GET' && (stream || url.pathname === prefix + 'metrics'), 'not_found')
      await requireGrant(request, 'ops:read', authorize)
      check(!url.href.includes('?') && !url.hash && !url.username && !url.password)
      const headers = {
        'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff',
        'Content-Type': stream ? 'text/event-stream; charset=utf-8' : 'text/plain; version=0.0.4; charset=utf-8',
      }
      const body = stream ? events.subscribe(request.signal) : await metrics.collect(app, request.signal)
      return new Response(body, { headers })
    } catch (error) { return errorResponse(error) }
  }
}

/** Keep all write-side hooks private to JobLoom. A public monitor cannot
 * inject arbitrary observations or webhook content. */
export function registry(app: JobLoom, scan: () => ScanProgress | undefined) {
  const metrics = new Metrics(scan), events = new Events(), webhook = new Webhook()
  const monitor: Monitor = {
    metrics: signal => metrics.collect(app, signal),
    createFetchHandler: (options = {}) => handler(app, metrics, events, options),
    privatePayload,
    runWebhook: (config, signal) => webhook.run(app, config, signal),
    webhookStatus: () => webhook.status(),
  }
  return {
    monitor: Object.freeze(monitor),
    claimed(waitMs: number) { metrics.wait.record(waitMs) },
    observe(event: Observation) {
      metrics.observe(event)
      events.publish(event.kind)
      webhook.observe(event)
    },
  }
}
