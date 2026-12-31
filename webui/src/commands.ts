import { type BatchRetryItem, JobLoomApiError, type RunView } from 'jobloom'
import { permitted, type Service } from './data'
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
  retryJobs: 'retry',
} as const satisfies Record<string, IconName>

export type Action = keyof typeof actions
export type Change =
  | { action: Exclude<Action, 'retryJobs'>; target: Entity }
  | { action: 'retryJobs'; service: Service; ids: readonly string[] }
export type Outcome =
  { type: 'receipt'; service: Service; items: BatchRetryItem[] } | { type: 'detail'; target: Entity }
export const authority = (change: Change) =>
  change.action === 'retryJobs' ? change.service : change.target.service
export const destructive = (act: Action) => act === 'cancelJob' || act === 'cancelRun'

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
  if (change.action === 'retryJobs') {
    const { ids } = change
    if (!ids.length || ids.length > 100 || new Set(ids).size !== ids.length) return invalid()
    const { results } = await service.call(undefined, 'retryJobs', ids)
    checkAck(results.length === ids.length && results.every((row, i) => row.id === ids[i]))
    // Keep only the stable machine code, never an upstream error message.
    return {
      type: 'receipt',
      service,
      items: results.map((row) =>
        row.ok ? row : { id: row.id, ok: false, error: { code: row.error.code, message: '' } },
      ),
    }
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
