import { JobLoomError } from './domain.js'
import type { Backend, Job, JobOwner, JsonValue } from './domain.js'
import { abortable } from './policy.js'
import type { JobContext, JobHandler } from './policy.js'
import { stepIdentity, stepOutput, stepValue } from './steps.js'
import type { StepOptions } from './steps.js'
import { check } from './validation.js'

/** Preserve the owner operation: only a definite commit refusal is permanent. */
export class StepStorageError extends JobLoomError {
  constructor(error?: unknown, readonly operation: 'load' | 'commit' = 'load') {
    super(error instanceof JobLoomError ? error.code : 'backend_unavailable')
  }
}

/** Allocate bookkeeping only on first use. No locks or I/O span the lazy
 * callback, and the guard belongs to a single Attempt rather than its Worker. */
class Steps {
  readonly #closed = new AbortController()
  readonly #signal: AbortSignal
  readonly #busy = new Set<string>()

  constructor(private readonly store: Backend, private readonly owner: JobOwner, signal: AbortSignal) {
    this.#signal = AbortSignal.any([signal, this.#closed.signal])
  }

  close() {
    this.#closed.abort(new JobLoomError('fencing_mismatch'))
    this.#busy.clear()
  }

  async step<T extends JsonValue>(key: string, fn: () => T | Promise<T>, options: StepOptions = {}) {
    this.#signal.throwIfAborted()
    check(typeof fn === 'function' && options && typeof options === 'object' && !Array.isArray(options) &&
      Object.keys(options).every(k => k === 'label'))
    const label = options.label
    stepIdentity(key, label)
    check(!this.#busy.has(key), 'invalid_state_transition')
    const { store, owner } = this
    const { loadStep, commitStep } = store
    if (typeof loadStep !== 'function' || typeof commitStep !== 'function' || store.readOnly ||
      store.degraded || store.mode === 'redis_memory_fallback') throw new StepStorageError()
    this.#busy.add(key)
    try {
      try {
        const saved = await loadStep.call(store, owner, key)
        this.#signal.throwIfAborted()
        if (saved !== undefined) return stepValue(saved, true).value as T
      } catch (error) {
        this.#signal.throwIfAborted()
        throw new StepStorageError(error)
      }
      // Cancellation may abandon user work, but never race an in-flight
      // storage write against a timer and assume it failed.
      const result = await abortable(this.#signal, async () => fn())
      this.#signal.throwIfAborted()
      const output = stepOutput(result)
      this.#signal.throwIfAborted()
      try { await commitStep.call(store, owner, key, output.raw, label) }
      catch (error) { throw new StepStorageError(error, 'commit') }
      return output.value as T
    } finally { this.#busy.delete(key) }
  }
}

/** End step admission at handler return, not at later Job settlement. */
export async function invokeHandler(store: Backend, owner: JobOwner, lease: Omit<JobContext, 'step'>,
  handler: JobHandler, job: Job) {
  let steps: Steps | undefined, active = true
  const context: JobContext = {
    ...lease,
    async step(key, fn, options) {
      check(active, 'fencing_mismatch')
      steps ??= new Steps(store, owner, lease.signal)
      return steps.step(key, fn, options)
    },
  }
  try {
    const result = handler(job, context)
    if (result && typeof result === 'object' && 'then' in result && typeof result.then === 'function') return await result
    return result
  } finally {
    active = false
    steps?.close()
  }
}
