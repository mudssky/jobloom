import { normalizeSchedule } from '../worker/calendar.js'
import type {
  LeaderGuard, LeaderLock, ScheduleClaim, ScheduleDef, ScheduleOwner, ScheduleResult, ScheduleStore, StorePage,
} from '../worker/domain.js'
import { check, DEFAULT_LEASE, instant, integer, newId, optional, text } from '../worker/validation.js'
import type { Remote } from './transport.js'
import * as wire from './wire.js'

interface Term {
  guard: LeaderGuard
  lost: AbortController
  timer?: ReturnType<typeof setTimeout>
}

export function proof(g: LeaderGuard) {
  return { lock_name: g.lockName, holder_id: g.holderId, generation: g.generation }
}

/** The local timer is an early cancellation hint. Even a seemingly live
 * term must present its precise generation to Redis for every dispatch. */
abstract class RedisLeader implements LeaderLock {
  readonly #remote: Remote
  readonly #terms = new Map<string, Term>()

  protected constructor(remote: Remote) {
    this.#remote = remote
    remote.onLoss(() => {
      for (const term of this.#terms.values()) this.#lose(term)
    })
  }

  protected get remote() { return this.#remote }
  get leader(): LeaderLock { return this }

  #lose(term: Term) {
    if (this.#terms.get(term.guard.lockName) !== term) return
    this.#terms.delete(term.guard.lockName)
    clearTimeout(term.timer)
    term.lost.abort()
  }

  #local(g: LeaderGuard) {
    const term = this.#terms.get(g.lockName)
    if (term && term.guard.holderId === g.holderId && term.guard.generation === g.generation &&
      term.guard.lost === g.lost && !g.lost.aborted) return term
  }

  async #grant(name: string, holder: string, ttlMs: number, previous?: Term) {
    const ttl = integer(ttlMs), until = performance.now() + ttl, epoch = this.remote.epoch
    const raw = await this.remote.call(previous ? 'renew' : 'try_acquire', {
      lock_name: text(name), holder_id: text(holder), ttl_ms: ttl, generation: previous?.guard.generation,
    }, wire.guard)
    if (!raw) {
      if (previous) this.#lose(previous)
      return undefined
    }
    const remaining = Math.floor(until - performance.now())
    const existing = this.#terms.get(name)
    check(this.remote.online && this.remote.epoch === epoch && remaining > 0 && raw.lockName === name &&
      raw.holderId === holder, 'fencing_mismatch')
    if (previous) {
      check(existing === previous && raw.generation === previous.guard.generation, 'fencing_mismatch')
      clearTimeout(previous.timer)
    } else if (existing) {
      check(BigInt(raw.generation) > BigInt(existing.guard.generation), 'fencing_mismatch')
      this.#lose(existing)
    }
    const lost = previous?.lost ?? new AbortController()
    const term: Term = { lost, guard: { ...raw, lost: lost.signal } }
    term.timer = setTimeout(() => this.#lose(term), remaining)
    term.timer.unref?.()
    this.#terms.set(name, term)
    return { ...term.guard }
  }

  tryAcquire(name: string, holder: string, ttlMs: number) {
    return this.#grant(name, holder, ttlMs)
  }

  async renew(guard: LeaderGuard, ttlMs: number) {
    this.remote.assertOpen(true)
    const term = this.#local(guard)
    if (!term) return undefined
    try {
      return await this.#grant(term.guard.lockName, term.guard.holderId, ttlMs, term)
    } catch (error) {
      this.#lose(term)
      throw error
    }
  }

  async release(guard: LeaderGuard) {
    this.remote.assertOpen(true)
    const term = this.#local(guard)
    if (!term) return false
    try { return await this.remote.call('release', proof(term.guard), wire.boolean) }
    finally { this.#lose(term) }
  }
}

export const lease = (ms = DEFAULT_LEASE) => integer(ms, 1, Number.MAX_SAFE_INTEGER)

export abstract class RedisSchedules extends RedisLeader implements ScheduleStore {
  get scheduleAvailable() { return this.remote.online && !this.remote.readOnly }

  async upsertSchedule(input: ScheduleDef, initialNext?: number) {
    const def = normalizeSchedule(input)
    return this.remote.call('upsert_schedule', {
      id: def.id, name: def.name, description: def.description, mode: def.mode, timezone: def.timezone,
      allow_concurrent: def.allowConcurrent, cron_expr: def.cronExpr, interval_seconds: def.intervalSeconds,
      initial_next_run_at: initialNext === undefined ? undefined : instant(initialNext),
    }, wire.schedule)
  }

  getSchedule(id: string) { return this.remote.call('get_schedule', { schedule_id: id }, wire.schedule) }
  pauseSchedule(id: string) { return this.remote.call('pause_schedule', { schedule_id: id }, wire.schedule) }
  resumeSchedule(id: string) { return this.remote.call('resume_schedule', { schedule_id: id }, wire.schedule) }
  listSchedules() { return this.remote.call('list_schedules', {}, wire.list(wire.schedule)) }

  async listScheduleRuns(id: string, p: StorePage = {}) {
    return this.remote.call('list_schedule_runs', { schedule_id: id, ...wire.cursor(p) }, wire.list(wire.execution))
  }

  async claimScheduleRun(r: ScheduleClaim) {
    const data = {
      run_id: newId('srun'), schedule_id: r.scheduleId, trigger_source: r.triggerSource,
      instance_id: text(r.instanceId), lease_duration_ms: lease(r.leaseMs),
    }
    if (r.triggerSource === 'schedule') {
      check(r.expectedRevision !== undefined && r.scheduledFor !== undefined && r.nextRunAt !== undefined)
      const g = r.leader
      if (g) check(g.holderId === r.instanceId && g.lockName === 'scheduler' && !g.lost.aborted, 'fencing_mismatch')
      // No leader can hold generation zero. For CAS schedules it is ignored.
      return this.remote.call('claim_schedule_run', {
        ...data, expected_revision: integer(r.expectedRevision), scheduled_for: instant(r.scheduledFor),
        next_run_at: instant(r.nextRunAt), generation: g?.generation ?? '0',
      }, wire.execution)
    }
    check((r.triggerSource === 'manual' || r.triggerSource === 'event') &&
      r.scheduledFor === undefined && r.nextRunAt === undefined)
    return this.remote.call('claim_schedule_run', data, wire.execution)
  }

  async heartbeatScheduleRun(owner: ScheduleOwner, leaseMs?: number) {
    await this.remote.call('heartbeat_schedule_run', {
      ...wire.scheduleOwner(owner), lease_duration_ms: lease(leaseMs),
    }, wire.ack)
  }

  async finishScheduleRun(owner: ScheduleOwner, result: ScheduleResult) {
    check(['completed', 'failed', 'skipped'].includes(result.status))
    return this.remote.call('finish_schedule_run', {
      ...wire.scheduleOwner(owner), status: result.status, summary: optional(result.summary),
      error_message: optional(result.errorMessage), history_limit: this.remote.historyLimit,
    }, wire.execution)
  }

  protected async rescue(op: 'rescue_expired_leases' | 'rescue_schedule_leases') {
    const rescued: string[] = []
    for (let page = 0; page < 16; page++) {
      const ids = await this.remote.call(op, { limit: 256, history_limit: this.remote.historyLimit }, wire.list(wire.id))
      rescued.push(...ids)
      if (ids.length < 256) break
    }
    return rescued
  }

  rescueScheduleLeases() { return this.rescue('rescue_schedule_leases') }
}
