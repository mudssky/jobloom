import type { Run } from './domain.js'
import { finishPlan } from './dispatch.js'
import type { RunFinish, StoredTarget } from './dispatch.js'

/** Reserved finish IDs cannot collide with normal job_ IDs. Targets have
 * already been validated, cannot deduplicate and never execute host code. */
export class MemoryFinishes {
  readonly rows: RunFinish[] = []

  constructor(readonly target: StoredTarget) {}

  seal(run: Run) {
    const { summary, payload } = finishPlan(run, this.target)
    if (summary.outcome === 'enqueued') summary.jobId = 'fin_' + run.id + '_' + summary.terminalGeneration
    run.terminalGeneration = summary.terminalGeneration
    this.rows.unshift(summary)
    if (this.rows.length > 16) this.rows.pop()
    return { id: summary.jobId, payload }
  }
}
