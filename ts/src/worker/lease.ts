import { JobLoomError } from './domain.js'
import type { JobContext } from './policy.js'
import { check, phaseLabel } from './validation.js'
import type { Wakeup } from './wakeup.js'

interface ContextStore<T> {
  getStore(): T | undefined
  run<R>(value: T, fn: () => R): R
}

function createContextStore<T>(): ContextStore<T> {
  const builtin = (globalThis as { process?: { getBuiltinModule?: (id: string) => unknown } })
    .process?.getBuiltinModule?.('node:async_hooks') as
    | { AsyncLocalStorage?: new () => ContextStore<T> }
    | undefined
  if (builtin?.AsyncLocalStorage) return new builtin.AsyncLocalStorage()
  let current: T | undefined
  return {
    getStore: () => current,
    run<R>(value: T, fn: () => R): R {
      const previous = current
      current = value
      try {
        return fn()
      } finally {
        current = previous
      }
    },
  }
}

type LeaseContext = Omit<JobContext, 'step'>
const activeContext = createContextStore<LeaseContext>()

/** Update the active attempt phase from anywhere inside an executing job handler. */
export async function setPhase(phase: string): Promise<void> {
  const ctx = activeContext.getStore()
  check(ctx, 'invalid_state_transition')
  return ctx.setPhase(phase)
}

/** Stop accepting progress and join every in-flight beat before the final
 * fenced write. A timeout is ownership loss, never permission to acknowledge. */
export async function leased<T>(
  parent: AbortSignal,
  leaseMs: number,
  renew: (phase?: string) => Promise<void>,
  work: (context: LeaseContext) => Promise<T>,
  remainingMs?: number,
  hints?: Wakeup,
): Promise<T> {
  const loss = new AbortController()
  const signal = AbortSignal.any([parent, loss.signal])
  const period = Math.floor(leaseMs / 3)
  let accepting = true, pending = 0, tail = Promise.resolve()
  let lastPhase: string | undefined, lastPhaseAt = 0
  const heartbeat = (phase?: string) => {
    if (!accepting) return Promise.reject(new JobLoomError('fencing_mismatch'))
    pending++
    const next = tail.then(async () => {
      signal.throwIfAborted()
      let timer: ReturnType<typeof setTimeout> | undefined
      const timeout = new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new JobLoomError('backend_unavailable')), period)
      })
      try {
        await Promise.race([renew(phase), timeout])
      } finally {
        clearTimeout(timer)
        pending--
      }
    })
    tail = next.catch(error => loss.abort(error instanceof JobLoomError ? error : new JobLoomError('backend_unavailable')))
    return next
  }
  const updatePhase = async (phase: string) => {
    check(accepting, 'fencing_mismatch')
    signal.throwIfAborted()
    const label = phaseLabel(phase)
    const now = Date.now()
    if (lastPhase === label && now - lastPhaseAt < 100) return
    lastPhase = label
    lastPhaseAt = now
    await heartbeat(label)
  }
  const beat = () => {
    if (accepting && !pending && !signal.aborted) void heartbeat()
  }
  const interval = setInterval(beat, period)
  // Notifications are anonymous. Coalesce bursts before checking the original
  // proof; losing the listener cannot disable the independent periodic beat.
  let hint: ReturnType<typeof setTimeout> | undefined
  const unsubscribe = hints?.subscribe(() => {
    hint ??= setTimeout(() => { hint = undefined; beat() }, Math.min(200, period))
  })
  const cutoff = remainingMs === undefined ? undefined :
    setTimeout(() => loss.abort(new JobLoomError('fencing_mismatch')), remainingMs)
  // A host callback may never resume after cancellation. It must not leave
  // a timer behind that keeps an otherwise drained Node/Bun process alive.
  const stop = () => {
    clearInterval(interval)
    clearTimeout(cutoff)
    clearTimeout(hint)
    unsubscribe?.()
  }
  signal.addEventListener('abort', stop, { once: true })
  const context: LeaseContext = {
    signal,
    heartbeat: async phase => heartbeat(phase === undefined ? undefined : phaseLabel(phase)),
    setPhase: updatePhase,
  }
  try {
    signal.throwIfAborted()
    check(remainingMs === undefined || remainingMs > 0, 'fencing_mismatch')
    return await activeContext.run(context, () => work(context))
  } finally {
    accepting = false
    stop()
    signal.removeEventListener('abort', stop)
    await tail
    signal.throwIfAborted()
  }
}
