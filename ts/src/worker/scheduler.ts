import type { LeadershipState } from '../types.js'
import { nextAfter, normalizeSchedule } from './calendar.js'
import { JobLoomError, scheduleOwner } from './domain.js'
import type { Backend, LeaderGuard, ScheduleDef, ScheduleResult, ScheduleRun } from './domain.js'
import { leased } from './lease.js'
import type { ScheduleHandler } from './policy.js'
import { check } from './validation.js'

/** Routing only: every occurrence and leader proof is checked in the store. */
export function scheduleAvailable(backend: Backend) {
  return backend.scheduleAvailable ?? backend.mode !== 'redis_memory_fallback'
}

export class Scheduler {
  readonly #handlers = new Map<string, ScheduleHandler>()
  #registration = Promise.resolve()
  #guard?: LeaderGuard
  #role: LeadershipState = 'single'

  constructor(
    private readonly backend: Backend,
    private readonly instanceId: string,
    private readonly leaseMs: number,
    private readonly ttlMs: number,
    private readonly onRole: (role: LeadershipState) => void,
    private readonly onSettled: (run: ScheduleRun) => void,
    private readonly onError: (error: unknown) => void,
  ) {}

  get leadership(): LeadershipState {
    return this.#guard?.lost.aborted ? 'unavailable' : this.#role
  }

  #setRole(role: LeadershipState) {
    if (this.#role !== role) {
      this.#role = role
      this.onRole(role)
    }
  }

  /** Serialize definition + callback publication, never handler execution. */
  async register(input: ScheduleDef, handler: ScheduleHandler) {
    const def = normalizeSchedule(input)
    check(typeof handler === 'function')
    const pending = this.#registration.then(async () => {
      const now = await this.backend.now()
      const state = await this.backend.upsertSchedule(def, nextAfter(def, now))
      this.#handlers.set(def.id, handler)
      return state
    })
    this.#registration = pending.then(() => {}, () => {})
    return pending
  }

  async manual(id: string) {
    const handler = this.#handlers.get(id)
    check(handler, 'registry_not_configured')
    check(scheduleAvailable(this.backend), 'backend_unavailable')
    const run = await this.backend.claimScheduleRun({
      scheduleId: id, triggerSource: 'manual', instanceId: this.instanceId, leaseMs: this.leaseMs,
    })
    return { run, handler }
  }

  async execute(run: ScheduleRun, handler: ScheduleHandler, parent: AbortSignal): Promise<ScheduleRun> {
    const owner = scheduleOwner(run)
    const result = await leased<ScheduleResult>(parent, this.leaseMs,
      () => this.backend.heartbeatScheduleRun(owner, this.leaseMs),
      async ({ signal }) => {
        try {
          const summary = await handler({ signal, run: structuredClone(run) })
          check(summary === undefined || typeof summary === 'string')
          return { status: 'completed', summary: summary ?? undefined }
        } catch {
          return { status: 'failed', errorMessage: 'schedule handler failed' }
        }
      })
    parent.throwIfAborted()
    const settled = await this.backend.finishScheduleRun(owner, result)
    this.onSettled(settled)
    return settled
  }

  async release() {
    const proof = this.#guard
    this.#guard = undefined
    this.#setRole('single')
    if (proof && this.backend.leader) {
      try { await this.backend.leader.release(proof) } catch (error) { this.onError(error) }
    }
  }

  async #elect() {
    const leader = this.backend.leader
    try {
      check(leader, 'backend_unavailable')
      const current = this.#guard
      this.#guard = current && !current.lost.aborted
        ? await leader.renew(current, this.ttlMs)
        : await leader.tryAcquire('scheduler', this.instanceId, this.ttlMs)
      this.#setRole(this.#guard ? 'leader' : 'standby')
    } catch (error) {
      this.#guard = undefined
      this.#setRole('unavailable')
      this.onError(error)
    }
  }

  async tick(admission: AbortSignal, work: AbortSignal, launch: (task: Promise<ScheduleRun>) => void) {
    if (!this.#handlers.size || admission.aborted) return 0
    if (!scheduleAvailable(this.backend)) {
      this.#guard = undefined
      this.#setRole('unavailable')
      return 0
    }
    const rows = await this.backend.listSchedules()
    if (admission.aborted) return 0
    if (rows.some(s => s.mode === 'leader' && this.#handlers.has(s.id))) await this.#elect()
    else await this.release()
    const now = await this.backend.now()
    let admitted = 0
    for (const s of rows) {
      if (admission.aborted || !scheduleAvailable(this.backend)) break
      const handler = this.#handlers.get(s.id)
      if (!handler || !s.enabled || s.paused || s.nextRunAt === undefined || s.nextRunAt > now) continue
      const leader = s.mode === 'leader' ? this.#guard : undefined
      if (s.mode === 'leader' && (!leader || leader.lost.aborted)) continue
      try {
        const run = await this.backend.claimScheduleRun({
          scheduleId: s.id, triggerSource: 'schedule', instanceId: this.instanceId,
          expectedRevision: s.revision, scheduledFor: s.nextRunAt, nextRunAt: nextAfter(s, s.nextRunAt, now),
          leaseMs: this.leaseMs, leader,
        })
        launch(this.execute(run, handler, work))
        admitted++
      } catch (error) {
        if (error instanceof JobLoomError) {
          if (error.code === 'invalid_state_transition' || error.code === 'schedule_already_running') continue
          if (leader && error.code === 'fencing_mismatch') {
            this.#guard = undefined
            this.#setRole('unavailable')
          }
        }
        this.onError(error)
      }
    }
    return admitted
  }
}
