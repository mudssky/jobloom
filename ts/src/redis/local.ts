import type { EnqueueRequest, Job } from '../worker/domain.js'
import { MemoryBackend } from '../worker/memory.js'
import { check } from '../worker/validation.js'
import type { Remote } from './transport.js'

/** One process-local generation per handle, retained even across repeated
 * outages. Never copy a record to the other authority or discard terminal
 * membership: a late ACK, history read or DLQ replay must stay local. */
export class Local {
  readonly #store = new MemoryBackend()
  readonly #jobs = new Map<string, boolean>()
  #active = 0
  #tail = Promise.resolve()

  constructor(private readonly remote: Remote) {}

  get backlog() { return this.#active }
  owns(id: string) { return this.#jobs.has(id) }

  #record(job: Job) {
    const active = job.status === 'pending' || job.status === 'retry_wait' || job.status === 'running'
    const wasActive = this.#jobs.get(job.id) ?? false
    if (active !== wasActive) this.#active += active ? 1 : -1
    this.#jobs.set(job.id, active)
  }

  /** Serialize delegate transitions with ledger updates. A second operation
   * must not observe a just-admitted Job before its origin is recorded. */
  run<T>(fn: (store: MemoryBackend) => Promise<T>): Promise<T> {
    const task = this.#tail.then(() => {
      this.remote.assertOpen()
      return fn(this.#store)
    })
    this.#tail = task.then(() => {}, () => {})
    return task
  }

  admit(request: EnqueueRequest) {
    return this.run(async store => {
      check(request.disposable && !request.submissionId)
      if (!this.remote.offline) return undefined
      const outcome = await store.enqueue(request)
      this.#record(outcome.job)
      return outcome
    })
  }

  change(fn: (store: MemoryBackend) => Promise<Job>) {
    return this.run(async store => {
      const job = await fn(store)
      this.#record(job)
      return job
    })
  }

  rescue() {
    return this.run(async store => {
      const ids = await store.rescueExpiredLeases()
      for (const id of ids) this.#record(await store.getJob(id))
      return ids
    })
  }
}
