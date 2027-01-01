import { isOrdinal } from '../ordinal.js'
import { errorCodes } from '../types.js'
import type { BatchRetryItem } from '../types.js'
import { JobLoomError } from './domain.js'
import { wait } from './policy.js'
import type {
  DeadJob, DeadJobFilter, Failure, Job, PauseFilter, ReplayRequest, ReplayTarget, ResourceLimit, TimeBounds,
} from './domain.js'
import { check, customErrorCode, deadline, instant, integer, page, resource, text } from './validation.js'

/** Receipt resolution comes first; an existing receipt is not a fresh admission. */
export function validStart(input: TimeBounds & { runAt?: number }, now: number, copy = false) {
  check(input.expiresAt === undefined || input.expiresAt > Math.max(now, input.runAt ?? now),
    copy ? 'invalid_state_transition' : 'invalid_argument')
}

export function expired(job: TimeBounds, now: number) {
  return job.expiresAt !== undefined && job.expiresAt <= now
}

export function executionDeadline(job: TimeBounds, now: number) {
  return job.executionTimeoutMs === undefined ? undefined : deadline(now, job.executionTimeoutMs)
}

/** A late sweep must classify the effective cutoff, not merely compare now to the hard deadline. */
export function lostAttempt(job: Job, cutoff: number | undefined, now: number): Failure {
  return job.lockedUntil === cutoff
    ? { code: 'execution_timeout', message: 'execution timed out', retryAt: now }
    : { code: 'lease_expired', message: 'worker lease expired', retryAt: now }
}

export function claimBudget(limit: number) {
  return Math.min(4096, Math.max(256, 16 * limit))
}

export function gateOpen(limit: ResourceLimit, running: number, now: number, reservedUntil?: number) {
  return (limit.maxConcurrency === undefined || running < limit.maxConcurrency) &&
    now >= (reservedUntil ?? limit.nextAllowedAt ?? 0) && now >= (limit.cooldownUntil ?? 0)
}

export function pauseFilter(filter: PauseFilter) {
  return { ...page(filter), queue: filter.queue === undefined ? undefined : text(filter.queue) }
}

export function deadFilter(filter: DeadJobFilter) {
  const p = pauseFilter(filter)
  // Allow one lookahead row for a maximum-size public page.
  integer(p.limit, 1, 101)
  const { finishedFrom, finishedBefore, jobType, errorCode } = filter
  if (finishedFrom !== undefined) instant(finishedFrom)
  if (finishedBefore !== undefined) instant(finishedBefore)
  check(finishedFrom === undefined || finishedBefore === undefined || finishedFrom < finishedBefore)
  if (jobType !== undefined) text(jobType)
  if (errorCode !== undefined) customErrorCode(errorCode)
  return { ...p, finishedFrom, finishedBefore, jobType, errorCode }
}

export function death({ id, queue, jobType, finishedAt, fencingToken, lastErrorCode }: Job): DeadJob {
  check(finishedAt !== undefined, 'invalid_state_transition')
  return { id, queue, jobType, finishedAt, fencingToken, lastErrorCode }
}

export function validateProof(id: string, token: string) {
  check([...resource(id)].length <= 255 && isOrdinal(token))
}

/** Snapshot the whole selection before starting even the first write. */
export function selection(request: ReplayRequest) {
  check(request && Array.isArray(request.targets) && Object.keys(request).every(
    k => k === 'targets' || k === 'maxPerSecond' || k === 'signal'))
  integer(request.targets.length, 1, 100)
  const rate = integer(request.maxPerSecond === undefined ? 10 : request.maxPerSecond, 1, 100)
  const seen = new Set<string>()
  const targets = Array.from(request.targets, target => {
    check(target && typeof target === 'object' && Object.keys(target).every(k => k === 'id' || k === 'fencingToken'))
    const { id, fencingToken } = target
    validateProof(id, fencingToken)
    check(!seen.has(id))
    seen.add(id)
    return { id, fencingToken }
  })
  return { targets, gap: Math.ceil(1000 / rate), signal: request.signal }
}

async function waitUntil(until: number, signal?: AbortSignal) {
  let remaining: number
  while ((remaining = until - performance.now()) > 0) {
    signal?.throwIfAborted()
    await wait(Math.ceil(remaining), signal)
  }
  signal?.throwIfAborted()
}

/** Each target gets its own authoritative write. Sleep outside the transaction,
 * measure from the actual previous start, and never repeat an uncertain write. */
export async function replay(request: ReplayRequest, retry: (target: ReplayTarget) => Promise<Job>) {
  const { targets, gap, signal } = selection(request)
  const results: BatchRetryItem[] = []
  let next = 0
  for (const target of targets) {
    await waitUntil(next, signal)
    signal?.throwIfAborted()
    next = performance.now() + gap
    try {
      await retry(target)
      results.push({ id: target.id, ok: true })
    } catch (error) {
      const code = error instanceof JobLoomError && errorCodes.includes(error.code) ? error.code : 'internal_error'
      results.push({ id: target.id, ok: false, error: { code, message: code.replaceAll('_', ' ') } })
    }
  }
  return results
}
