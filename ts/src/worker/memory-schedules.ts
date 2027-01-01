import { nextAfter, normalizeSchedule } from './calendar.js'
import { calendarView, normalizeTimezone } from '../timezone.js'
import type {
  LeaderGuard, LeaderLock, ScheduleClaim, ScheduleDef, ScheduleOwner, ScheduleResult, ScheduleRun,
  ScheduleStore, StorePage,
} from './domain.js'
import { declaration, definitionOf, dispatchRequest, observed, publicState } from './dispatch.js'
import type {
  DispatchRequest, DueQuery, ScheduleDeclaration, ScheduleDelivery, StoredSchedule, StoredTarget,
} from './dispatch.js'
import { DueIndex } from './due-index.js'
import type { JobStatus } from '../types.js'
import { elapsed, TerminalIndex } from './retention.js'
import type { Plan } from './retention.js'
import { check, compare, deadline, instant, integer, INT_MAX, newId, paginate, resource, text, TOKEN_MAX } from './validation.js'

interface Term {
  guard: LeaderGuard
  loss: AbortController
  active: boolean
  timer?: ReturnType<typeof setTimeout>
}

export abstract class MemorySchedules implements ScheduleStore, LeaderLock {
  readonly leader: LeaderLock = this
  readonly #schedules = new Map<string, StoredSchedule>()
  readonly #due = new DueIndex()
  readonly #known = new Set<string>()
  readonly #deliveries = new Map<string, ScheduleDelivery>()
  readonly #live = new Map<string, ScheduleRun>()
  readonly #history = new Map<string, ScheduleRun[]>()
  readonly #finished = new TerminalIndex<ScheduleRun>()
  readonly #ticks = new Map<string, Set<number>>()
  readonly #terms = new Map<string, Term>()

  protected constructor(
    private readonly clock: () => number,
    private readonly historyLimit: number,
  ) {}

  protected time() { return instant(this.clock()) }

  async now() { return this.time() }

  #definition(id: string): StoredSchedule {
    const state = this.#schedules.get(id)
    check(state, 'not_found')
    return state
  }

  #save(s: StoredSchedule) {
    if (!this.#schedules.has(s.id)) {
      this.#ticks.set(s.id, new Set())
      this.#history.set(s.id, [])
    }
    this.#schedules.set(s.id, s)
    this.#due.update(s)
  }

  async upsertSchedule(input: ScheduleDef, initialNext?: number, expectedRevision?: number) {
    const def = normalizeSchedule(input)
    if (initialNext !== undefined) instant(initialNext)
    const now = this.time(), saved = this.#schedules.get(def.id)
    const prev = saved && calendarView(saved)
    check(!prev || prev.targetKind === 'callback', 'invalid_state_transition')
    if (expectedRevision !== undefined) integer(expectedRevision, 0)
    if (prev?.retiredOnce || expectedRevision !== undefined) {
      check(expectedRevision === (prev?.revision ?? 0), 'invalid_state_transition')
    }
    const keys = Object.keys(def) as (keyof typeof def)[]
    if (prev && !prev.deleted && keys.every(key => def[key] === prev[key])) return structuredClone(publicState(prev))
    check(prev?.revision !== INT_MAX, 'invalid_state_transition')
    const row: StoredSchedule = {
      consecutiveFailures: 0, ...prev, ...def, targetKind: 'callback', deleted: false,
      retiredOnce: prev?.retiredOnce ?? false, enabled: !prev || prev.deleted || prev.enabled,
      paused: !!prev && !prev.deleted && prev.paused,
      revision: (prev?.revision ?? 0) + 1, nextRunAt: initialNext, updatedAt: now,
    }
    this.#save(row)
    return structuredClone(publicState(row))
  }

  async getSchedule(id: string) { return structuredClone(publicState(this.#definition(id))) }

  async listSchedules() {
    return [...this.#schedules.values()].filter(s => !s.deleted).sort((a, b) => compare(a.id, b.id)).map(publicState)
  }

  /** Private detached state for host authorization. */
  async getDispatchState(id: string) {
    const row = this.#schedules.get(resource(id))
    return row && structuredClone(calendarView(row))
  }

  /** Seek a single bounded page of private records. */
  async listDueSchedules(query: DueQuery) {
    return this.#due.page(query, this.time()).map(id => structuredClone(calendarView(this.#definition(id))))
  }

  /** Tombstones appear only on an exact lookup. */
  async listScheduleDefinitions(id?: string) {
    const rows = id === undefined ? [...this.#schedules.values()].filter(s => !s.deleted) :
      [this.#schedules.get(resource(id))].filter((s): s is StoredSchedule => !!s)
    return rows.sort((a, b) => compare(a.id, b.id)).map(definitionOf)
  }

  /** Full revision-guarded replacement, never a startup upsert. */
  async declareSchedule(input: ScheduleDeclaration, initialNext?: number) {
    const { calendar, expectedRevision, target } = declaration(input)
    const prev = this.#schedules.get(calendar.id), now = this.time()
    check((!prev || prev.targetKind === 'enqueue') && (prev?.revision ?? 0) === expectedRevision &&
      expectedRevision < INT_MAX, 'invalid_state_transition')
    const boundary = Math.max(now, prev?.lastScheduledFor ?? 0)
    const next = initialNext === undefined ? nextAfter(calendar, boundary) : instant(initialNext)
    check(next > boundary, 'invalid_state_transition')
    const row: StoredSchedule = {
      consecutiveFailures: 0, ...prev, ...calendar, targetKind: 'enqueue', target, allowConcurrent: false,
      deleted: false, retiredOnce: prev?.retiredOnce ?? false,
      enabled: !prev || prev.deleted || prev.enabled, paused: !!prev && !prev.deleted && prev.paused,
      revision: expectedRevision + 1, nextRunAt: next, updatedAt: now,
    }
    this.#save(row)
    return definitionOf(row)
  }

  #pause(id: string, paused: boolean) {
    const now = this.time(), s = this.#definition(id)
    check(!s.deleted && s.targetKind === 'callback', 'invalid_state_transition')
    s.updatedAt = now
    s.paused = paused
    this.#save(s)
    return structuredClone(publicState(s))
  }

  async pauseSchedule(id: string) { return this.#pause(id, true) }
  async resumeSchedule(id: string) { return this.#pause(id, false) }

  /** Change an Enqueue pause only at the requested revision. */
  async setSchedulePaused(id: string, expectedRevision: number, paused: boolean) {
    check(typeof paused === 'boolean')
    const row = this.#definition(resource(id))
    observed(row, integer(expectedRevision), 'enqueue')
    if (row.paused !== paused) {
      check(row.revision < INT_MAX, 'invalid_state_transition')
      this.#save({ ...row, paused, revision: row.revision + 1, updatedAt: this.time() })
    }
    return definitionOf(this.#definition(id))
  }

  /** Retire without cancelling an existing Job or losing history. */
  async unregisterSchedule(id: string, expectedRevision: number) {
    const row = this.#definition(resource(id))
    observed(row, integer(expectedRevision))
    check(row.revision < INT_MAX, 'invalid_state_transition')
    for (const active of this.#live.values()) check(active.scheduleId !== id, 'schedule_already_running')
    const tombstone = {
      ...row, deleted: true, retiredOnce: true, enabled: false, paused: false, target: undefined,
      revision: row.revision + 1, updatedAt: this.time(), nextRunAt: undefined, runningRunId: undefined,
    }
    this.#save(tombstone)
    return definitionOf(tombstone)
  }

  protected abstract admitDelivery(target: StoredTarget, now: number): Pick<ScheduleDelivery, 'jobId' | 'outcome'>
  protected abstract jobStatus(id: string): JobStatus | null

  #delivery(receipt: ScheduleDelivery) {
    return { ...receipt, jobStatus: this.jobStatus(receipt.jobId) }
  }

  /** A retained intent and the admitted Job are published in one synchronous turn. */
  async dispatchSchedule(request: DispatchRequest): Promise<ScheduleDelivery> {
    const r = dispatchRequest(request), row = this.#definition(r.scheduleId), now = this.time()
    observed(row, r.expectedRevision, 'enqueue')
    check(row.enabled && row.target && normalizeTimezone(row.timezone), 'invalid_state_transition')
    const manual = r.triggerSource === 'manual'
    const id = manual ? 'srun_' + r.requestId : newId('srun')
    if (!manual) {
      check(!row.paused && row.nextRunAt === r.scheduledFor && r.scheduledFor! <= now && r.nextRunAt! > now &&
        (row.lastScheduledFor === undefined || row.lastScheduledFor < r.scheduledFor!), 'invalid_state_transition')
      if (row.mode === 'leader') {
        const proof = r.leader
        check(proof && proof.lockName === 'scheduler' && proof.holderId === r.instanceId &&
          !proof.lost.aborted && this.#owns(proof, now), 'fencing_mismatch')
      }
    }
    if (this.#known.has(id)) {
      const old = this.#deliveries.get(id)
      check(manual && old && old.triggerSource === 'manual' && old.scheduleId === row.id &&
        old.revision === row.revision, 'already_exists')
      return this.#delivery(old)
    }
    const decision = this.admitDelivery(row.target, now)
    const receipt: ScheduleDelivery = {
      ...decision, id, scheduleId: row.id, revision: row.revision, startedAt: now, jobStatus: null,
      triggerSource: r.triggerSource, scheduledFor: r.scheduledFor,
    }
    const run: ScheduleRun = {
      id, scheduleId: row.id, instanceId: r.instanceId, status: 'running', triggerSource: r.triggerSource,
      startedAt: now, scheduledFor: r.scheduledFor,
    }
    if (!manual) {
      row.lastScheduledFor = r.scheduledFor
      row.nextRunAt = r.nextRunAt
      this.#due.update(row)
    }
    this.#known.add(id)
    this.#deliveries.set(id, receipt)
    this.#history.get(row.id)!.push(run)
    this.#finish(run, { status: 'completed' }, now)
    return this.#delivery(receipt)
  }

  /** Page only Enqueue receipts, projecting current Job status. */
  async listScheduleDeliveries(id: string, p: StorePage = {}) {
    this.#definition(id)
    const rows = this.#history.get(id)!.flatMap(r => {
      const receipt = this.#deliveries.get(r.id)
      return receipt ? [receipt] : []
    })
    return paginate(rows, p, r => r.startedAt).map(r => this.#delivery(r))
  }

  async claimScheduleRun(req: ScheduleClaim): Promise<ScheduleRun> {
    const now = this.time(), s = this.#definition(req.scheduleId)
    const until = deadline(now, req.leaseMs)
    text(req.instanceId)
    check(s.enabled && !s.deleted && s.targetKind === 'callback' && normalizeTimezone(s.timezone), 'invalid_state_transition')
    if (s.retiredOnce || req.expectedRevision !== undefined) observed(s, req.expectedRevision!)
    const ticks = this.#ticks.get(s.id)!
    if (req.triggerSource === 'schedule') {
      check(req.scheduledFor !== undefined && req.nextRunAt !== undefined && req.expectedRevision !== undefined)
      const tick = instant(req.scheduledFor), next = instant(req.nextRunAt)
      integer(req.expectedRevision)
      check(!s.paused && s.revision === req.expectedRevision && s.nextRunAt === tick &&
        tick <= now && next > now && !ticks.has(tick), 'invalid_state_transition')
      if (s.mode === 'leader') {
        const proof = req.leader
        check(proof && proof.lockName === 'scheduler' && proof.holderId === req.instanceId &&
          this.#owns(proof, now), 'fencing_mismatch')
      }
    } else {
      check((req.triggerSource === 'manual' || req.triggerSource === 'event') &&
        req.scheduledFor === undefined && req.nextRunAt === undefined)
    }
    // Existing concurrent runs can outlive an edit to exclusive mode.
    if (!s.allowConcurrent) {
      for (const active of this.#live.values()) check(active.scheduleId !== s.id, 'schedule_already_running')
    }
    const run: ScheduleRun = {
      id: newId('srun'), scheduleId: s.id, triggerSource: req.triggerSource, instanceId: req.instanceId,
      status: 'running', lockedUntil: until, scheduledFor: req.scheduledFor, startedAt: now,
    }
    if (req.scheduledFor !== undefined) {
      ticks.add(req.scheduledFor)
      s.nextRunAt = req.nextRunAt
      this.#due.update(s)
    }
    if (!s.allowConcurrent) s.runningRunId = run.id
    this.#history.get(s.id)!.push(run)
    this.#known.add(run.id)
    this.#live.set(run.id, run)
    s.updatedAt = now
    return structuredClone(run)
  }

  #execution(owner: ScheduleOwner, now: number) {
    this.#definition(owner.scheduleId)
    const run = this.#live.get(owner.runId)
    check(run && run.scheduleId === owner.scheduleId && run.instanceId === owner.instanceId &&
      run.lockedUntil! > now, 'fencing_mismatch')
    return run
  }

  async heartbeatScheduleRun(owner: ScheduleOwner, leaseMs?: number) {
    const now = this.time(), run = this.#execution(owner, now)
    run.lockedUntil = Math.max(run.lockedUntil!, deadline(now, leaseMs))
  }

  #finish(r: ScheduleRun, result: ScheduleResult, now: number) {
    const s = this.#definition(r.scheduleId)
    this.#live.delete(r.id)
    r.status = result.status
    r.finishedAt = now
    r.durationMs = Math.max(0, now - r.startedAt)
    r.lockedUntil = undefined
    r.summary = result.summary
    r.errorMessage = result.errorMessage
    if (s.runningRunId === r.id) s.runningRunId = undefined
    s.lastRunAt = s.updatedAt = now
    s.lastDurationMs = r.durationMs
    s.lastStatus = r.status
    s.lastSummary = r.summary
    s.lastError = r.errorMessage
    if (r.status === 'completed') s.consecutiveFailures = 0
    else if (r.status === 'failed') s.consecutiveFailures++

    // Do not prune live execution leases or the independent occurrence ledger.
    this.#finished.add(r)
    const rows = this.#history.get(s.id)!
    if (rows.length > this.historyLimit) {
      const finished = rows.filter(row => row.status !== 'running')
        .sort((a, b) => b.startedAt - a.startedAt || compare(b.id, a.id))
      for (const old of finished.slice(this.historyLimit)) this.#forgetExecution(old)
      this.#history.set(s.id, [...rows.filter(row => row.status === 'running'), ...finished.slice(0, this.historyLimit)])
    }
  }

  #forgetExecution(run: ScheduleRun) {
    this.#finished.delete(run)
    this.#deliveries.delete(run.id)
    this.#known.delete(run.id)
  }

  protected pruneHistory(now: number, plan: Plan) {
    if (!plan.scheduleRunsMs) return 0
    let removed = 0
    for (const run of this.#finished.page()) {
      if (run.status === 'running' || !elapsed(run.finishedAt, now, plan.scheduleRunsMs) ||
        this.#live.has(run.id) || this.#definition(run.scheduleId).runningRunId === run.id) continue
      const history = this.#history.get(run.scheduleId)!
      history.splice(history.indexOf(run), 1)
      this.#forgetExecution(run)
      if (++removed === plan.limit) break
    }
    return removed
  }

  async finishScheduleRun(owner: ScheduleOwner, result: ScheduleResult) {
    const now = this.time(), run = this.#execution(owner, now)
    check(result && ['completed', 'failed', 'skipped'].includes(result.status))
    check(result.summary === undefined || typeof result.summary === 'string')
    check(result.errorMessage === undefined || typeof result.errorMessage === 'string')
    this.#finish(run, result, now)
    return structuredClone(run)
  }

  async rescueScheduleLeases() {
    const now = this.time(), ids: string[] = []
    for (const run of this.#live.values()) {
      if (run.lockedUntil! <= now) {
        this.#finish(run, { status: 'failed', errorMessage: 'lease_expired' }, now)
        ids.push(run.id)
      }
    }
    return ids.sort(compare)
  }

  async listScheduleRuns(id: string, p: StorePage = {}) {
    this.#definition(id)
    return paginate(this.#history.get(id)!, p, r => r.startedAt)
  }

  #lose(term: Term) {
    if (!term.active) return
    term.active = false
    clearTimeout(term.timer)
    // Abort listeners are arbitrary user code; never run them inside a transition.
    queueMicrotask(() => term.loss.abort())
  }

  #expires(term: Term) {
    if (this.clock !== Date.now) return // deterministic clocks advance at store calls
    clearTimeout(term.timer)
    const remaining = term.guard.expiresAt - this.time()
    if (remaining <= 0) { this.#lose(term); return }
    term.timer = setTimeout(() => this.#expires(term), Math.min(remaining, INT_MAX))
    const timer = term.timer as unknown as { unref?: () => void }
    timer.unref?.()
  }

  #owns(g: LeaderGuard, now: number) {
    const term = this.#terms.get(g.lockName)
    if (!term || !term.active) return false
    if (term.guard.expiresAt <= now) { this.#lose(term); return false }
    return g.holderId === term.guard.holderId && g.generation === term.guard.generation
  }

  /** This check and the complete synchronous deletion pass share one turn. */
  protected checkMaintenance(proof: LeaderGuard | undefined, now: number) {
    const active = this.#terms.get('maintenance')
    check(proof === undefined ? !active || !this.#owns(active.guard, now) :
      proof.lockName === 'maintenance' && this.#owns(proof, now), 'fencing_mismatch')
  }

  async tryAcquire(name: string, holder: string, ttlMs: number): Promise<LeaderGuard | undefined> {
    const now = this.time(), expiresAt = deadline(now, integer(ttlMs))
    text(name)
    text(holder)
    const old = this.#terms.get(name)
    if (old && this.#owns(old.guard, now)) return undefined
    const generation = BigInt(old?.guard.generation ?? '0') + 1n
    check(generation <= TOKEN_MAX, 'invalid_state_transition')
    const loss = new AbortController()
    const guard = { lockName: name, holderId: holder, expiresAt, generation: generation.toString(), lost: loss.signal }
    const term = { guard, loss, active: true }
    this.#terms.set(name, term)
    this.#expires(term)
    return { ...guard }
  }

  async renew(guard: LeaderGuard, ttlMs: number) {
    const now = this.time(), expiresAt = deadline(now, integer(ttlMs))
    if (!this.#owns(guard, now)) return undefined
    const term = this.#terms.get(guard.lockName)!
    term.guard = { ...term.guard, expiresAt: Math.max(term.guard.expiresAt, expiresAt) }
    this.#expires(term)
    return { ...term.guard }
  }

  async release(guard: LeaderGuard) {
    if (!this.#owns(guard, this.time())) return false
    this.#lose(this.#terms.get(guard.lockName)!)
    return true
  }
}
