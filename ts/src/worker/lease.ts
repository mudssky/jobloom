import { JobLoomError } from './domain.js'
import type { JobContext } from './policy.js'

/** Stop accepting progress and join every in-flight beat before the final
 * fenced write. A timeout is ownership loss, never permission to acknowledge. */
export async function leased<T>(
  parent: AbortSignal,
  leaseMs: number,
  renew: (phase?: string) => Promise<void>,
  work: (context: JobContext) => Promise<T>,
): Promise<T> {
  const loss = new AbortController()
  const signal = AbortSignal.any([parent, loss.signal])
  const period = Math.floor(leaseMs / 3)
  let accepting = true, pending = 0, tail = Promise.resolve()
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
  const interval = setInterval(() => {
    if (!pending && !signal.aborted) void heartbeat()
  }, period)
  // A host callback may never resume after cancellation. It must not leave
  // a timer behind that keeps an otherwise drained Node/Bun process alive.
  const stop = () => clearInterval(interval)
  signal.addEventListener('abort', stop, { once: true })
  try {
    signal.throwIfAborted()
    return await work({ signal, heartbeat })
  } finally {
    accepting = false
    stop()
    signal.removeEventListener('abort', stop)
    await tail
    signal.throwIfAborted()
  }
}
