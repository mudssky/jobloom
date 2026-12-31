import type { JobStatus } from '../types.js'
import type { Run } from './domain.js'

/** Apply one member change in place: claims in a batch share this parent.
 * A manual retry removes a dead member from the terminal count, reopening
 * the Run without losing the time of its first claim. */
export function applyRunTransition(run: Run, from: JobStatus, to: JobStatus, now: number) {
  if (from === 'running') run.runningItems--
  if (from === 'dead') run.failedItems--
  switch (to) {
    case 'running': run.runningItems++; run.startedAt ??= now; break
    case 'completed': run.completedItems++; break
    case 'dead': run.failedItems++; break
    case 'cancelled': run.cancelledItems++; break
  }

  if (run.completedItems + run.failedItems + run.cancelledItems !== run.totalItems) {
    run.finishedAt = undefined
    run.status = run.startedAt === undefined ? 'pending' : 'running'
    return
  }
  run.finishedAt = now
  if (run.controlStatus === 'cancelled') run.status = 'cancelled'
  else if (run.completedItems === run.totalItems) run.status = 'completed'
  else run.status = run.completedItems ? 'partial_failed' : 'failed'
}
