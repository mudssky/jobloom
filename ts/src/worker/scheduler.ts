import type { LeadershipState } from '../types.js'
import { nextAfter, normalizeSchedule, supportedCalendar } from './calendar.js'
import { JobLoomError, scheduleOwner } from './domain.js'
import type { Backend, LeaderGuard, ScheduleDef, ScheduleOutcome, ScheduleResult, ScheduleRun, ScheduleState } from './domain.js'
import type { Dispatcher } from './dispatcher.js'
import { leased } from './lease.js'
import { abortable } from './policy.js'
import type { ScheduleHandler } from './policy.js'
import { check, integer } from './validation.js'

/** Routing only: every occurrence and leader proof is checked in the store. */
export function scheduleAvailable(backend: Backend) {
  return backend.scheduleAvailable ?? backend.mode !== 'redis_memory_fallback'
}

// Only local exceptions carry binding details. Observers and Ops expose the stable code.
function conflict(stage: 'register' | 'start' | 'manual' | 'tick', id: string, bound: number, row?: ScheduleState) {
  const error = new JobLoomError('invalid_state_transition')
  error.message += `: ${stage} schedule=${id} bound=${bound} observed=${row?.revision ?? 'missing'}`
  return error
}

function matches(row: ScheduleState | undefined, id: string, revision: number) {
  return row?.id === id && !row.deleted && (row.targetKind ?? 'callback') === 'callback' && row.revision === revision
}

/** Owned by one managed start, never shared with explicit ticks. */
export interface ScanProgress {
  startedAt?: number
  failures: number
  partial: boolean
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

  get enabled() { return this.#handlers.size > 0 || this.dispatcher.enabled }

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
    if (typeof this.backend.listDueSchedules !== 'function') {
      const error = new JobLoomError('backend_unavailable')
      error.message += `: register schedule=${def.id} requires listDueSchedules`
      throw error
    }
    if (expectedRevision !== undefined) {
      check(this.backend.unregisterSchedule, 'backend_unavailable')
      integer(expectedRevision, 0)
    }
    const pending = this.#registration.then(async () => {
      const next = nextAfter(def, await this.backend.now())
      const state = await this.#guarded('register', def.id, expectedRevision,
        () => this.backend.upsertSchedule(def, next, expectedRevision))
      this.#handlers.set(def.id, { handler, revision: state.revision, leader: state.mode === 'leader' })
      return state
    })
    this.#registration = pending.then(() => {}, () => {})
    return pending
  }

  async #read(id: string) {
    try { return await this.backend.getSchedule(id) }
    catch (error) {
      if (error instanceof JobLoomError && error.code === 'not_found') return undefined
      throw error
    }
  }

  // Diagnose only definitive storage rejections. Never retry the write or
  // let a failed diagnostic read replace its original error.
  async #guarded<T>(stage: 'register' | 'manual', id: string, revision: number | undefined, write: () => Promise<T>) {
    try { return await write() }
    catch (error) {
      if (revision === undefined || !(error instanceof JobLoomError) ||
        (error.code !== 'invalid_state_transition' && error.code !== 'not_found')) throw error
      let row: ScheduleState | undefined
      try { row = await this.#read(id) } catch { throw error }
      if (!matches(row, id, revision)) throw conflict(stage, id, revision, row)
      throw error
    }
  }

  /** start() blocks new registrations. Drain earlier publications, then check
   * one local binding at a time; a concurrent unregister can still remove it. */
  async preflight(signal: AbortSignal) {
    await abortable(signal, () => this.#registration)
    for (const [id, binding] of this.#handlers) {
      const row = await abortable(signal, () => this.#read(id))
      if (this.#handlers.get(id) === binding && !matches(row, id, binding.revision)) {
        throw conflict('start', id, binding.revision, row)
      }
    }
    signal.throwIfAborted()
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
      check(!row || (!row.deleted && row.targetKind === 'callback' && supportedCalendar(row)),
        'invalid_state_transition')
    }
    check(binding, 'registry_not_configured')
    const run = await this.#guarded('manual', id, binding.revision, () => this.backend.claimScheduleRun({
      scheduleId: id, expectedRevision: binding.revision, triggerSource: 'manual', instanceId: this.instanceId, leaseMs: this.leaseMs,
    }))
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

  async tick(admission: AbortSignal, work: AbortSignal, launch: (task: Promise<ScheduleRun>) => void,
    progress?: ScanProgress) {
    if (!this.enabled || admission.aborted) return 0
    if (!scheduleAvailable(this.backend)) {
      this.#guard = undefined
      this.#setRole('unavailable')
      return 0
    }
    if (this.#participates()) await this.#elect()
    else if (this.#guard) await this.release()
    if (admission.aborted) return 0

    if (!progress) return this.#scan(admission, work, launch)
    progress.startedAt = performance.now()
    try {
      const admitted = await this.#scan(admission, work, launch)
      if (this.#cutoff === undefined) {
        if (!progress.partial) progress.failures = 0
        progress.partial = false
      }
      return admitted
    } catch (error) {
      if (!admission.aborted) {
        progress.failures++
        // A continuation skips inspected tuples, so its tail cannot prove recovery.
        progress.partial = this.#after !== undefined
      }
      throw error
    } finally {
      progress.startedAt = undefined
    }
  }

  async #scan(admission: AbortSignal, work: AbortSignal, launch: (task: Promise<ScheduleRun>) => void) {
    check(typeof this.backend.listDueSchedules === 'function', 'backend_unavailable')
    this.#cutoff ??= await this.backend.now()
    if (admission.aborted) return 0
    const rows = await this.backend.listDueSchedules({
      cutoff: this.#cutoff, after: this.#after, limit: this.dispatcher.pageSize,
    })
    check(rows.length <= this.dispatcher.pageSize, 'internal_error')
    let admitted = 0
    for (const s of rows) {
      if (admission.aborted || !scheduleAvailable(this.backend)) return admitted
      if (!s.enabled || s.deleted || s.paused || s.nextRunAt === undefined || s.nextRunAt > this.#cutoff) continue
      // An error/stop after inspection must not skip the rest of an unread page.
      this.#after = { ms: s.nextRunAt, id: s.id }
      const binding = this.#handlers.get(s.id), enqueue = s.targetKind === 'enqueue'
      // A page fetched before a local replacement cannot invalidate its newer binding.
      if (binding && !matches(s, s.id, binding.revision)) {
        if (s.revision >= binding.revision) this.onError(conflict('tick', s.id, binding.revision, s))
        continue
      }
      // A retired zone or Cron dialect cannot block the next tuple.
      // Only this calendar error is row-local, never a read error.
      check(typeof s.timezone === 'string', 'internal_error')
      if (!supportedCalendar(s)) {
        this.onError(new JobLoomError('invalid_state_transition'))
        continue
      }
      if (enqueue) {
        if (!this.dispatcher.enabled || (s.mode === 'leader' && !this.dispatcher.leader) ||
          !await this.dispatcher.approve(s, 'schedule')) continue
      } else if (!binding || (!s.allowConcurrent && s.runningRunId)) continue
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
    if (rows.length < this.dispatcher.pageSize) this.resetSweep()
    return admitted
  }

  resetSweep() {
    this.#cutoff = undefined
    this.#after = undefined
  }
}
