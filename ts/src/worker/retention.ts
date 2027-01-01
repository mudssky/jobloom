import type { Job, LeaderGuard, Run } from './domain.js'
import { check, integer } from './validation.js'

/** Disabled windows (zero or absent) retain that class indefinitely. */
export interface RetentionPolicy {
  /** Completed/cancelled Jobs and the minimum replay window of a terminal Run. */
  jobsMs?: number
  deadMs?: number
  /** Additional window for any Job with a submission receipt. */
  receiptsMs?: number
  scheduleRunsMs?: number
  /** Offline horizon measured from expiresAt, including graceful deregistration. */
  workersMs?: number
  /** Maximum per class (standalone Jobs, whole Runs, history). Default 16. */
  limit?: number
}

export interface CleanupReport {
  /** Includes the members of every removed Run. */
  jobs: number
  runs: number
  scheduleRuns: number
  /** Offline registrations removed independently of any Job lease. */
  workers: number
}

/** Optional maintenance capability. Reads never start cleanup. */
export interface RetentionStore {
  cleanup(policy?: RetentionPolicy, guard?: LeaderGuard): Promise<CleanupReport>
}

export type Plan = Required<RetentionPolicy>
export const memberBudget = 1024

/** Explicitly opt in to one guarded cleanup pass per cadence, never an exhaustion loop. */
export interface MaintenanceOptions {
  intervalMs: number
  policy: RetentionPolicy
  /** Defaults to at least three intervals; independent of scheduler leadership. */
  ttlMs?: number
}

export function retention(policy: RetentionPolicy): Plan {
  check(policy && typeof policy === 'object' && !Array.isArray(policy))
  const window = (value = 0) => integer(value, 0, 315_360_000_000)
  return {
    jobsMs: window(policy.jobsMs), deadMs: window(policy.deadMs),
    receiptsMs: window(policy.receiptsMs), scheduleRunsMs: window(policy.scheduleRunsMs),
    workersMs: window(policy.workersMs),
    limit: integer(policy.limit === undefined ? 16 : policy.limit, 1, 64),
  }
}

export function elapsed(finished: number | undefined, now: number, window: number) {
  return window > 0 && finished !== undefined && finished <= now - window
}

type TerminalJob = Pick<Job, 'status' | 'finishedAt' | 'submissionId'>
type TerminalRun = Pick<Run, 'status' | 'finishedAt' | 'totalItems' | 'runningItems' |
  'completedItems' | 'failedItems' | 'cancelledItems'>

export function removable(job: TerminalJob, now: number, plan: Plan, groupFinished = 0) {
  const duration = job.status === 'dead' ? plan.deadMs :
    job.status === 'completed' || job.status === 'cancelled' ? plan.jobsMs : 0
  if (job.finishedAt === undefined) return false
  const end = Math.max(job.finishedAt, groupFinished)
  return elapsed(end, now, duration) && (!job.submissionId || elapsed(end, now, plan.receiptsMs))
}

/** Check the entire locked group, never just the Run's summary. */
export function removableGroup(run: TerminalRun, jobs: TerminalJob[], now: number, plan: Plan) {
  if (!['completed', 'cancelled', 'failed', 'partial_failed'].includes(run.status) ||
    !elapsed(run.finishedAt, now, plan.jobsMs) || run.runningItems !== 0 ||
    !jobs.length || jobs.length > memberBudget || jobs.length !== run.totalItems) return false
  let completed = 0, failed = 0, cancelled = 0
  for (const job of jobs) {
    if (!removable(job, now, plan, run.finishedAt)) return false
    if (job.status === 'completed') completed++
    else if (job.status === 'dead') failed++
    else cancelled++
  }
  return completed === run.completedItems && failed === run.failedItems && cancelled === run.cancelledItems
}

/** Rotate a bounded page of Memory candidates so a permanently protected
 * prefix cannot starve later records. The primary storage order never changes. */
export class TerminalIndex<T> extends Set<T> {
  *page() {
    let remaining = Math.min(this.size, 64)
    for (const item of this) {
      if (remaining-- === 0) break
      this.delete(item)
      this.add(item)
      yield item
    }
  }
}
