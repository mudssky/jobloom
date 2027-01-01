import type { CacheStore, Job, JsonValue, ScheduleRun } from './domain.js'
import type { StepOptions } from './steps.js'
import { check, customErrorCode, integer, text } from './validation.js'

export type Awaitable<T> = T | PromiseLike<T>

export interface JobContext {
  readonly signal: AbortSignal
  /** Report progress on the original attempt. Automatic renewal is independent. */
  heartbeat(phase?: string): Promise<void>
  /** Update the active attempt phase via a fenced heartbeat (safe label <= 64 chars). */
  setPhase(phase: string): Promise<void>
  /** Reuse a confirmed result or lazily compute and fence a new one.
   * Change the @vN suffix when the meaning or result type changes. */
  step<T extends JsonValue>(key: string, fn: () => T | Promise<T>, options?: StepOptions): Promise<T>
}

export interface ScheduleContext {
  readonly signal: AbortSignal
  readonly run: ScheduleRun
}

/** Return JSON (including null), or no result. Throw RetryAfter or
 * PermanentFailure to override the registration's normal retry policy. */
export type JobHandler = (job: Job, context: JobContext) => Awaitable<JsonValue | void>
export type ScheduleHandler = (context: ScheduleContext) => Awaitable<string | void>

export interface RetryPolicy {
  maxAttempts?: number
  backoff?: 'fixed' | 'exponential'
  baseDelayMs?: number
  maxDelayMs?: number
  jitterMs?: number
}

export interface RateLimitPolicy {
  resource: string
  maxConcurrency?: number
  minStartIntervalMs?: number
}

export interface CachePolicy {
  /** Only jobs with an explicit versioned cacheKey participate. */
  ttlMs: number
  /** Serialize fills for this key and cache authority within one runtime. */
  coalesce?: boolean
}

export interface JobOptions {
  retry?: RetryPolicy
  rateLimit?: RateLimitPolicy
  cache?: CachePolicy
}

/** Throw to request a fixed delay without jitter. The remaining budget still applies. */
export class RetryAfter extends Error {
  constructor(readonly delayMs: number, message = 'retry requested') {
    super(message)
    integer(delayMs, 0, Number.MAX_SAFE_INTEGER)
    this.name = 'RetryAfter'
  }
}

export interface PermanentErrorOptions {
  /** Low-cardinality ASCII machine code matching ^[a-z][a-z0-9_.-]{0,63}$. */
  code?: string
}

/** Throw to send a failed attempt directly to the DLQ. */
export class PermanentFailure extends Error {
  readonly code?: string
  constructor(message = 'permanent failure', options?: PermanentErrorOptions) {
    super(message)
    if (options?.code !== undefined) this.code = customErrorCode(options.code)
    this.name = 'PermanentFailure'
  }
}

export { PermanentFailure as PermanentError, RetryAfter as RetryAfterError }

export function normalizeRetry(policy: RetryPolicy = {}): Required<RetryPolicy> {
  const backoff = policy.backoff ?? 'exponential'
  check(backoff === 'fixed' || backoff === 'exponential')
  return {
    maxAttempts: integer(policy.maxAttempts ?? 3), backoff,
    baseDelayMs: integer(policy.baseDelayMs ?? 1000), maxDelayMs: integer(policy.maxDelayMs ?? 60000),
    jitterMs: integer(policy.jitterMs ?? 250, 0),
  }
}

export function retryDelay(policy: Required<RetryPolicy>, attempt: number, error: unknown) {
  if (error instanceof PermanentFailure) return undefined
  if (error instanceof RetryAfter) return error.delayMs
  const exponent = policy.backoff === 'fixed' ? 0 : Math.min(31, attempt - 1)
  const base = Math.min(policy.maxDelayMs, policy.baseDelayMs * 2 ** exponent)
  return Math.min(policy.maxDelayMs, base + Math.floor(Math.random() * (policy.jitterMs + 1)))
}

/** A cancelled wait wakes immediately. The caller checks the signal before acting. */
export function wait(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.resolve()
  return new Promise(resolve => {
    function done() {
      clearTimeout(timer)
      signal?.removeEventListener('abort', done)
      resolve()
    }
    const timer = setTimeout(done, ms)
    signal?.addEventListener('abort', done, { once: true })
  })
}

/** Bound a read or a wait, never an admission or settlement: an unresolved
 * write is not proof of rollback. The underlying producer owns cancellation. */
export async function abortable<T>(signal: AbortSignal, read: () => Promise<T>): Promise<T> {
  signal.throwIfAborted()
  let abort!: () => void
  const cancelled = new Promise<never>((_, reject) => { abort = () => reject(signal.reason) })
  signal.addEventListener('abort', abort, { once: true })
  try {
    const pending = Promise.resolve().then(() => {
      signal.throwIfAborted()
      return read()
    })
    return await Promise.race([pending, cancelled])
  } finally { signal.removeEventListener('abort', abort) }
}

type Release = () => void

/** FIFO admission. Removing a cancelled waiter must not consume a permit. */
class Semaphore {
  readonly #waiting = new Set<() => void>()

  constructor(private available: number) {}

  readonly #release = () => {
    const next = this.#waiting.values().next().value
    if (!next) this.available++
    else {
      this.#waiting.delete(next)
      next()
    }
  }

  async enter(signal: AbortSignal): Promise<Release> {
    signal.throwIfAborted()
    if (this.available > 0) {
      this.available--
      return this.#release
    }
    return new Promise((resolve, reject) => {
      const admit = () => {
        signal.removeEventListener('abort', abort)
        resolve(this.#release)
      }
      const abort = () => {
        this.#waiting.delete(admit)
        reject(signal.reason)
      }
      this.#waiting.add(admit)
      signal.addEventListener('abort', abort, { once: true })
    })
  }
}

/** Serialize only access to the fill, not the Jobs or their leases. Each
 * admitted waiter must read the cache again and settle its own Attempt. */
export class CacheFills {
  readonly #stores = new WeakMap<CacheStore, Map<string, { gate: Semaphore; users: number }>>()

  async enter(store: CacheStore, key: string, signal: AbortSignal): Promise<Release> {
    let keys = this.#stores.get(store)
    if (!keys) this.#stores.set(store, keys = new Map())
    let entry = keys.get(key)
    if (!entry) keys.set(key, entry = { gate: new Semaphore(1), users: 0 })
    entry.users++
    const leave = () => {
      if (!--entry.users) keys.delete(key)
      if (!keys.size) this.#stores.delete(store)
    }
    let permit: Release | undefined
    try { permit = await entry.gate.enter(signal) } catch (error) {
      // A cancelled waiter owns only its reference, not the current permit.
      leave()
      throw error
    }
    const release = () => {
      if (!permit) return
      signal.removeEventListener('abort', release)
      permit()
      permit = undefined
      leave()
    }
    signal.addEventListener('abort', release, { once: true })
    if (signal.aborted) release()
    return release
  }
}

/** Gates are scoped to a Loom and a resource name, never advertised as cluster quotas. */
export class ResourceGate {
  readonly resource: string
  readonly capacity: number
  readonly interval: number
  readonly #slots: Semaphore
  readonly #starts = new Semaphore(1)
  #next = 0

  constructor(options: RateLimitPolicy) {
    this.resource = text(options.resource)
    this.capacity = integer(options.maxConcurrency ?? 0, 0)
    this.interval = integer(options.minStartIntervalMs ?? 0, 0)
    check(this.capacity || this.interval)
    this.#slots = new Semaphore(this.capacity || Infinity)
  }

  enter(signal: AbortSignal) { return this.#slots.enter(signal) }

  async invoke(signal: AbortSignal, handler: () => Awaitable<JsonValue | void>) {
    if (!this.interval) {
      signal.throwIfAborted()
      return handler()
    }
    const release = await this.#starts.enter(signal)
    try {
      while (this.#next > performance.now() && !signal.aborted) {
        await wait(Math.ceil(this.#next - performance.now()), signal)
      }
      signal.throwIfAborted()
      // Serialize the actual start only, not the handler's asynchronous work.
      try { return handler() } finally { this.#next = performance.now() + this.interval }
    } finally {
      release()
    }
  }
}
