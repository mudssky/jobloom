import { JobLoomError } from '../worker/domain.js'
import type { LeaderGuard, LeaderLock } from '../worker/domain.js'
import { check, deadline, integer, text, TOKEN_MAX } from '../worker/validation.js'
import type { Driver, Session } from './driver.js'
import { SqlReader } from './reader.js'
import * as records from './records.js'

type Authority = Omit<LeaderGuard, 'lost'>
interface Term {
  guard: LeaderGuard
  signal: AbortController
  timer?: ReturnType<typeof setTimeout>
}

async function current(q: Session, name: string) {
  const row = await q.first('SELECT ' + records.leaders + ' FROM ' + q.t.leader_leases +
    ' WHERE lock_name=?' + q.lock(), [name])
  return row && records.leader(row)
}

/** The same namespace guard excludes explicit cleanup during an automatic
 * term and protects a missing lease row from concurrent first acquisition. */
export async function lockMaintenance(q: Session, proof?: LeaderGuard) {
  await q.advisory('leader_leases', 'maintenance')
  const row = await current(q, 'maintenance')
  const now = await q.now()
  if (!proof) {
    check(!row || row.expiresAt <= now, 'fencing_mismatch')
    return
  }
  check(row && proof.lockName === 'maintenance' && proof.holderId === row.holderId &&
    proof.generation === row.generation && row.expiresAt > now && !proof.lost.aborted, 'fencing_mismatch')
  return row.expiresAt
}

/** Lock before sampling the authority clock. The schedule UPDATE additionally
 * tests the live generation using the database clock in its own predicate. */
export async function lockLeader(q: Session, proof: LeaderGuard | undefined, instance: string) {
  check(proof && !proof.lost.aborted && proof.lockName === 'scheduler' && proof.holderId === instance,
    'fencing_mismatch')
  const row = await current(q, 'scheduler')
  check(row && row.holderId === instance && row.generation === proof.generation && !proof.lost.aborted, 'fencing_mismatch')
  return row
}

/** Durable expiring generations use the same row as other SDKs. No advisory
 * session or pool affinity is required; a cached local term is never proof. */
export abstract class SqlLeader extends SqlReader implements LeaderLock {
  readonly #terms = new Map<string, Term>()

  protected constructor(driver: Driver) {
    super(driver)
    driver.onDisconnect(() => {
      for (const term of this.#terms.values()) this.#lose(term)
    })
  }

  get leader(): LeaderLock { return this }

  #lose(term: Term) {
    if (this.#terms.get(term.guard.lockName) !== term) return
    this.#terms.delete(term.guard.lockName)
    clearTimeout(term.timer)
    term.signal.abort()
  }

  #match(g: LeaderGuard) {
    const term = this.#terms.get(g.lockName)
    if (term && term.guard.holderId === g.holderId && term.guard.generation === g.generation &&
      term.guard.lost === g.lost && !g.lost.aborted) return term
  }

  #observe(g: Authority, epoch: number, deadline: number, previous?: Term): LeaderGuard {
    const current = this.#terms.get(g.lockName)
    const remaining = Math.floor(deadline - performance.now())
    if (epoch !== this.driver.epoch || this.driver.closed || remaining <= 0 ||
      (previous && previous !== current) ||
      (!previous && current && BigInt(current.guard.generation) >= BigInt(g.generation))) {
      if (previous) this.#lose(previous)
      throw new JobLoomError('fencing_mismatch')
    }
    if (!previous && current) this.#lose(current)
    const signal = previous?.signal ?? new AbortController()
    const guard: LeaderGuard = { ...g, lost: signal.signal }
    const term = { guard, signal } as Term
    clearTimeout(previous?.timer)
    term.timer = setTimeout(() => this.#lose(term), remaining)
    term.timer.unref?.()
    this.#terms.set(g.lockName, term)
    return { ...guard }
  }

  async tryAcquire(name: string, holder: string, ttlMs: number) {
    text(name)
    text(holder)
    const expires = performance.now() + integer(ttlMs), epoch = this.driver.epoch
    const guard = await this.driver.run(true, async q => {
      if (name === 'maintenance') await q.advisory('leader_leases', name)
      const start = q.stamp(await q.now())
      const inserted = await q.exec('INSERT INTO ' + q.t.leader_leases +
        ' (lock_name,holder_id,generation,expires_at,updated_at) VALUES (?,?,1,?,?) ON CONFLICT(lock_name) DO NOTHING',
      [name, holder, start, start])
      const old = await current(q, name)
      check(old, 'invalid_state_transition')
      const now = await q.now()
      if (!inserted && old.expiresAt > now) return undefined
      const n = BigInt(old.generation) + (inserted ? 0n : 1n)
      check(n <= TOKEN_MAX, 'invalid_state_transition')
      const generation = n.toString(), expiresAt = deadline(now, ttlMs)
      await q.change('UPDATE ' + q.t.leader_leases +
        ' SET holder_id=?,generation=?,expires_at=?,updated_at=? WHERE lock_name=?',
      [holder, generation, q.stamp(expiresAt), q.stamp(now), name])
      return { lockName: name, holderId: holder, generation, expiresAt }
    })
    return guard && this.#observe(guard, epoch, expires)
  }

  async #update(guard: LeaderGuard, ttlMs: number) {
    return this.driver.run(true, async q => {
      if (guard.lockName === 'maintenance') await q.advisory('leader_leases', guard.lockName)
      const row = await current(q, guard.lockName)
      if (!row || row.holderId !== guard.holderId || row.generation !== guard.generation || guard.lost.aborted) return undefined
      const now = await q.now()
      if (row.expiresAt <= now) return undefined
      const until = ttlMs === 0 ? now : Math.max(row.expiresAt, deadline(now, ttlMs))
      const n = await q.exec('UPDATE ' + q.t.leader_leases + ' SET expires_at=?,updated_at=? ' +
        'WHERE lock_name=? AND holder_id=? AND generation=? AND expires_at>' + q.live,
      [q.stamp(until), q.stamp(now), guard.lockName, guard.holderId, guard.generation])
      return n === 1 ? { lockName: row.lockName, holderId: row.holderId, generation: row.generation, expiresAt: until } : undefined
    })
  }

  async renew(guard: LeaderGuard, ttlMs: number) {
    this.driver.assertOpen(true)
    const expires = performance.now() + integer(ttlMs), epoch = this.driver.epoch
    const previous = this.#match(guard)
    if (!previous) return undefined
    try {
      const renewed = await this.#update(previous.guard, ttlMs)
      if (renewed) return this.#observe(renewed, epoch, expires, previous)
      this.#lose(previous)
    } catch (error) {
      this.#lose(previous)
      throw error
    }
  }

  async release(guard: LeaderGuard) {
    this.driver.assertOpen(true)
    const term = this.#match(guard)
    if (!term) return false
    try { return !!await this.#update(term.guard, 0) } finally { this.#lose(term) }
  }
}
