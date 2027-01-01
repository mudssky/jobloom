import {
  type BatchRetryItem,
  type DeadJobQuery,
  type DeadJobTarget,
  JobLoomApiError,
  type QueuePauseQuery,
  type QueuePauseTarget,
  type RunView,
} from 'jobloom'
import { permitted, problem, type Service } from './data'
import type { Entity } from './domain'
import type { IconName } from './icons'

export const actions = {
  pauseRun: 'pause',
  resumeRun: 'play',
  cancelRun: 'stop',
  rerunFailed: 'retry',
  cloneRun: 'copy',
  triggerScheduleNow: 'play',
  pauseSchedule: 'pause',
  resumeSchedule: 'play',
  retryJob: 'retry',
  cancelJob: 'stop',
  pauseClaims: 'pause',
  resumeClaims: 'play',
  replayDeadJobs: 'retry',
  expireJobs: 'clock',
} as const satisfies Record<string, IconName>

export type Action = keyof typeof actions
export type GovernanceChange =
  | {
      action: 'pauseClaims' | 'resumeClaims'
      service: Service
      source: QueuePauseQuery
      scope: QueuePauseTarget
    }
  | { action: 'expireJobs'; service: Service; source: QueuePauseQuery; limit: number }
  | {
      action: 'replayDeadJobs'
      service: Service
      source: DeadJobQuery
      targets: readonly DeadJobTarget[]
      rate: number
    }
export type Change =
  { action: Exclude<Action, GovernanceChange['action']>; target: Entity } | GovernanceChange
export type Outcome =
  | { type: 'receipt'; service: Service; items: BatchRetryItem[] }
  | { type: 'detail'; target: Entity }
  | { type: 'governed'; change: GovernanceChange; expired?: number }
export const authority = (change: Change) => ('service' in change ? change.service : change.target.service)
export const destructive = (act: Action) =>
  act === 'cancelJob' || act === 'cancelRun' || act === 'expireJobs'

/** Only an explicit per-ID acknowledgement means requeued, never completed. */
export function disposition(item: BatchRetryItem) {
  if (item.ok) return 'requeued'
  switch (item.error.code) {
    case 'outcome_unknown':
      return 'unknown'
    case 'invalid_state_transition':
    case 'not_found':
    case 'already_exists':
    case 'fencing_mismatch':
      return 'changed'
    default:
      return 'failed'
  }
}

const expectedControl = {
  cancelRun: 'cancelled',
  pauseRun: 'paused',
  resumeRun: 'active',
} as const satisfies Record<string, RunView['control_status']>

function checkAck(ok: boolean): asserts ok {
  if (!ok) throw new JobLoomApiError('outcome_unknown', 0)
}
function invalid(): never {
  throw new JobLoomApiError('invalid_argument', 0)
}

/** A confirmation holds its original authority, not the latest selected tab.
 * Never replay a mutation, including a malformed or partially missing receipt. */
export async function commit(change: Change): Promise<Outcome> {
  const service = authority(change)
  if (!permitted(service, change.action)) throw new JobLoomApiError('forbidden', 403)
  if (change.action === 'replayDeadJobs') {
    const { targets, rate } = change
    try {
      // The browser SDK rejects reordered or incomplete receipts and strips messages.
      const { results } = await service.call(undefined, 'replayDeadJobs', { targets, max_per_second: rate })
      return { type: 'receipt', service, items: results }
    } catch (error) {
      if (problem(error) !== 'outcome_unknown') throw error
      return {
        type: 'receipt',
        service,
        items: targets.map(({ id }) => ({
          id,
          ok: false,
          error: { code: 'outcome_unknown', message: '' },
        })),
      }
    }
  }
  if (change.action === 'expireJobs') {
    const { expired } = await service.call(undefined, change.action, { limit: change.limit })
    return { type: 'governed', change, expired }
  }
  if ('scope' in change) {
    await service.call(undefined, change.action, change.scope)
    return { type: 'governed', change }
  }
  const { target, action } = change
  const id = target.item.id
  switch (action) {
    case 'cancelJob':
    case 'retryJob': {
      if (target.kind !== 'job') return invalid()
      const item = await service.call(undefined, action, id)
      checkAck(item.id === id && item.status === (action === 'retryJob' ? 'pending' : 'cancelled'))
      return { type: 'detail', target: { kind: 'job', service, item } }
    }
    case 'pauseSchedule':
    case 'resumeSchedule': {
      if (target.kind !== 'schedule') return invalid()
      const item = await service.call(undefined, action, id)
      checkAck(item.id === id && item.paused === (action === 'pauseSchedule'))
      return { type: 'detail', target: { kind: 'schedule', service, item } }
    }
    case 'triggerScheduleNow': {
      if (target.kind !== 'schedule') return invalid()
      const accepted = await service.call(undefined, action, id)
      checkAck(
        !!accepted.id &&
          accepted.schedule_id === id &&
          accepted.status === 'running' &&
          accepted.trigger_source === 'manual',
      )
      return { type: 'detail', target: { ...target, accepted: accepted.id } }
    }
    case 'cancelRun':
    case 'pauseRun':
    case 'resumeRun':
    case 'rerunFailed':
    case 'cloneRun': {
      if (target.kind !== 'run') return invalid()
      const item = await service.call(undefined, action, id)
      if (action === 'cloneRun' || action === 'rerunFailed') {
        checkAck(!!item.id && item.parent_run_id === id && item.id !== id)
      } else {
        checkAck(item.id === id && item.control_status === expectedControl[action])
      }
      return { type: 'detail', target: { kind: 'run', service, item } }
    }
  }
}
