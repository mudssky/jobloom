import type { LeadershipState } from '../types.js'
import { normalizeTimezone } from '../timezone.js'
import { nextAfter, normalizeSchedule } from './calendar.js'
import { JobLoomError, scheduleOwner } from './domain.js'
import type { Backend, LeaderGuard, ScheduleDef, ScheduleOutcome, ScheduleResult, ScheduleRun } from './domain.js'
import type { Dispatcher } from './dispatcher.js'
import type { StoredSchedule } from './dispatch.js'
import { leased } from './lease.js'
import type { ScheduleHandler } from './policy.js'
import { check, integer } from './validation.js'

/** Routing only: every occurrence and leader proof is checked in the store. */
export function scheduleAvailable(backend: Backend) {
  return backend.scheduleAvailable ?? backend.mode !== 'redis_memory_fallback'
}

export class Scheduler {
  readonly #handlers = new Map<string, { handler: ScheduleHandler; revision: number; leader: boolean }>()
  #cutoff?: number
  #after?: { ms: number; id: string }
  #electing?: Promise<void>
  #registration = Promise.resolve()
  #guard?: LeaderGuard
  #role: LeadershipState = 'single'

  constructor(
    private readonly backend: Backend,
    private readonly instanceId: string,
    private readonly leaseMs: number,
    private readonly ttlMs: number,
    private readonly dispatcher: Dispatcher,
    private readonly onRole: (role: LeadershipState) => void,
    private readonly onSettled: (status: ScheduleOutcome) => void,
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
  async register(input: ScheduleDef, handler: ScheduleHandler, expectedRevision?: number) {
    const def = normalizeSchedule(input)
    check(typeof handler === 'function')
    if (expectedRevision !== undefined) {
      check(this.backend.unregisterSchedule, 'backend_unavailable')
      integer(expectedRevision, 0)
    }
    const pending = this.#registration.then(async () => {
      const now = await this.backend.now()
      const state = await this.backend.upsertSchedule(def, nextAfter(def, now), expectedRevision)
      this.#handlers.set(def.id, { handler, revision: state.revision, leader: state.mode === 'leader' })
      return state
    })
    this.#registration = pending.then(() => {}, () => {})
    return pending
  }

  #participates() {
    return this.dispatcher.leader || [...this.#handlers.values()].some(binding => binding.leader)
  }

  async unbind(id: string, revision: number) {
    if (this.#handlers.get(id)?.revision !== revision) return
    this.#handlers.delete(id)
    // Do not renew a departed callback's term forever on an idle runtime.
    if (!this.#participates()) await this.release()
  }

  async manual(id: string) {
    const binding = this.#handlers.get(id)
    check(scheduleAvailable(this.backend), 'backend_unavailable')
    if (!binding && this.backend.getDispatchState) {
      const row = await this.backend.getDispatchState(id)
      check(!row || (!row.deleted && row.targetKind === 'callback' && normalizeTimezone(row.timezone)),
        'invalid_state_transition')
    }
    check(binding, 'registry_not_configured')
    const run = await this.backend.claimScheduleRun({
      scheduleId: id, expectedRevision: binding.revision, triggerSource: 'manual', instanceId: this.instanceId, leaseMs: this.leaseMs,
    })
    return { run, handler: binding.handler }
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
    if (settled.status !== 'running') this.onSettled(settled.status)
    return settled
  }

  async release() {
    await this.#electing?.catch(() => {})
    const proof = this.#guard
    this.#guard = undefined
    this.#setRole('single')
    if (proof && this.backend.leader) {
      try { await this.backend.leader.release(proof) } catch (error) { this.onError(error) }
    }
  }

  async #elect() {
    if (this.#electing) return this.#electing
    this.#electing = this.#refresh().finally(() => { this.#electing = undefined })
    return this.#electing
  }

  async #refresh() {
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
      throw error
    }
  }

  /** Renewal runs independently while the page or a callback is waiting.
   * Keep explicit ticks inert between calls: the host owns the cadence. */
  keepAlive(signal: AbortSignal, cadence: () => number) {
    let closed = false, timer: ReturnType<typeof setTimeout>
    const arm = () => {
      if (closed || signal.aborted) return
      timer = setTimeout(async () => {
        if (!closed && !signal.aborted && this.#guard && !this.#guard.lost.aborted) {
          try { await this.#elect() } catch (error) { this.onError(error) }
        }
        arm()
      }, cadence())
    }
    arm()
    return async () => {
      closed = true
      clearTimeout(timer)
      await this.#electing?.catch(() => {})
    }
  }

  async tick(admission: AbortSignal, work: AbortSignal, launch: (task: Promise<ScheduleRun>) => void) {
    if ((!this.#handlers.size && !this.dispatcher.enabled) || admission.aborted) return 0
    if (!scheduleAvailable(this.backend)) {
      this.#guard = undefined
      this.#setRole('unavailable')
      return 0
    }
    if (this.#participates()) await this.#elect()
    else if (this.#guard) await this.release()
    if (admission.aborted) return 0

    const indexed = !!this.backend.listDueSchedules
    this.#cutoff ??= await this.backend.now()
    if (admission.aborted) return 0
    const rows = indexed
      ? await this.backend.listDueSchedules!({ cutoff: this.#cutoff, after: this.#after, limit: this.dispatcher.pageSize })
      : await this.backend.listSchedules() // compatibility only: pre-dispatch callback stores
    let admitted = 0
    for (const s of rows) {
      if (admission.aborted || !scheduleAvailable(this.backend)) return admitted
      if (!s.enabled || s.deleted || s.paused || s.nextRunAt === undefined || s.nextRunAt > this.#cutoff) continue
      // An error/stop after inspection must not skip the rest of an unread page.
      if (indexed) this.#after = { ms: s.nextRunAt, id: s.id }
      // Inspect first, so a retired alias on an old row cannot block the
      // next tuple. Only this calendar error is row-local, never a read error.
      check(typeof s.timezone === 'string', 'internal_error')
      if (!normalizeTimezone(s.timezone)) {
        this.onError(new JobLoomError('invalid_state_transition'))
        continue
      }
      const binding = this.#handlers.get(s.id), enqueue = s.targetKind === 'enqueue'
      if (enqueue) {
        if (!this.dispatcher.enabled || (s.mode === 'leader' && !this.dispatcher.leader) ||
          !await this.dispatcher.approve(s as StoredSchedule, 'schedule')) continue
      } else if (!binding || binding.revision !== s.revision || (!s.allowConcurrent && s.runningRunId)) continue
      if (admission.aborted || !scheduleAvailable(this.backend)) return admitted
      const leader = s.mode === 'leader' ? this.#guard : undefined
      if (s.mode === 'leader' && (!leader || leader.lost.aborted)) continue
      const now = await this.backend.now()
      if (admission.aborted || !scheduleAvailable(this.backend)) return admitted
      if (now < s.nextRunAt || leader?.lost.aborted) continue
      const request = {
        scheduleId: s.id, triggerSource: 'schedule' as const, instanceId: this.instanceId,
        expectedRevision: s.revision, scheduledFor: s.nextRunAt, nextRunAt: nextAfter(s, s.nextRunAt, now), leader,
      }
      try {
        if (enqueue) {
          check(this.backend.dispatchSchedule, 'backend_unavailable')
          await this.backend.dispatchSchedule(request)
          this.onSettled('completed')
        } else {
          const run = await this.backend.claimScheduleRun({ ...request, leaseMs: this.leaseMs })
          launch(this.execute(run, binding!.handler, work))
        }
        admitted++
      } catch (error) {
        if (error instanceof JobLoomError) {
          if (['invalid_state_transition', 'schedule_already_running', 'already_exists'].includes(error.code)) continue
          if (leader && error.code === 'fencing_mismatch') {
            this.#guard = undefined
            this.#setRole('unavailable')
            this.onError(error)
            continue
          }
        }
        throw error
      }
    }
    if (!indexed || rows.length < this.dispatcher.pageSize) this.resetSweep()
    return admitted
  }

  resetSweep() {
    this.#cutoff = undefined
    this.#after = undefined
  }
}
