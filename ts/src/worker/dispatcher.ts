import { nextAfter, supportedCalendar } from './calendar.js'
import { normalizeTimezone } from '../timezone.js'
import { declaration, intent, observed, policyTarget, targetInput } from './dispatch.js'
import type {
  DispatchAuthorization, DispatchOptions, ScheduleDeclaration, ScheduleDelivery, StoredSchedule, StoredTarget,
} from './dispatch.js'
import { JobLoomError } from './domain.js'
import type { Backend, ScheduleDef, SubmitRunRequest } from './domain.js'
import { check, integer, normalizeRun, resource, text } from './validation.js'

/** Host policy is evaluated against detached snapshots without holding a
 * storage lock. Every subsequent write still carries the observed revision. */
export class Dispatcher {
  readonly namespace: string
  readonly leader: boolean
  readonly pageSize: number
  readonly #authorize: DispatchOptions['authorizeDispatch']
  readonly #finish: DispatchOptions['authorizeFinish']

  constructor(
    private readonly backend: Backend,
    private readonly serviceName: string,
    private readonly instanceId: string,
    options: DispatchOptions,
  ) {
    this.namespace = text(options.dispatchNamespace ?? backend.dispatchNamespace ?? serviceName)
    this.leader = options.dispatchLeader ?? false
    this.pageSize = integer(options.schedulePageSize === undefined ? 64 : options.schedulePageSize, 1, 64)
    this.#authorize = options.authorizeDispatch
    this.#finish = options.authorizeFinish
    check(typeof this.leader === 'boolean' && (!this.leader || this.#authorize))
    check(this.#authorize === undefined || typeof this.#authorize === 'function')
    check(this.#finish === undefined || typeof this.#finish === 'function')
    if (this.#authorize || options.schedulePageSize !== undefined) {
      check(backend.listDueSchedules && (!this.#authorize || (backend.dispatchSchedule && backend.getDispatchState)),
        'backend_unavailable')
    }
  }

  get enabled() { return !!this.#authorize && this.backend.governanceEnabled !== false }

  async #allowed(action: DispatchAuthorization['action'], subject: DispatchAuthorization['subject'],
    def: ScheduleDef & { timezone: string }, target: StoredTarget, revision: number, paused: boolean) {
    if (!this.#authorize) return false
    const { id, name, mode, intervalSeconds, cronExpr, description } = def
    const timezone = normalizeTimezone(def.timezone)
    // Explicit repair still authorizes the original text and proposed
    // replacement separately. Execution only admits portable calendars.
    if (subject !== 'current' || action === 'manual' || action === 'schedule') {
      check(supportedCalendar(def), 'invalid_state_transition')
    }
    const input: DispatchAuthorization = {
      serviceName: this.serviceName, namespace: this.namespace, action, subject, revision, paused,
      id, name, mode, timezone: timezone ?? def.timezone, intervalSeconds, cronExpr, description, target: policyTarget(target),
    }
    try { return await this.#authorize(input) === true } catch { return false }
  }

  async #current(id: string) {
    check(this.backend.getDispatchState, 'backend_unavailable')
    const state = await this.backend.getDispatchState(resource(id))
    check(state, 'not_found')
    return state
  }

  async approve(row: StoredSchedule, action: DispatchAuthorization['action'], paused = row.paused) {
    return !!row.target && await this.#allowed(action, 'current', row, row.target, row.revision, paused)
  }

  async declare(input: ScheduleDeclaration, fromOps: boolean) {
    check(this.backend.declareSchedule, 'backend_unavailable')
    check(this.#authorize, 'forbidden')
    const { calendar, target, expectedRevision } = declaration(input)
    const old = expectedRevision > 0 ? await this.#current(calendar.id) : undefined
    if (old) {
      check(old.targetKind === 'enqueue' && old.revision === expectedRevision, 'invalid_state_transition')
      if (!old.deleted) {
        check(await this.approve(old, 'declare'), 'forbidden')
        if (fromOps) check(!old.target?.dedup_key && !old.target?.concurrency_key, 'invalid_state_transition')
      }
    }
    check(await this.#allowed('declare', 'proposed', calendar, target, expectedRevision, old?.paused ?? false), 'forbidden')
    const now = await this.backend.now()
    const first = nextAfter(calendar, Math.max(now, old?.lastScheduledFor ?? 0))
    return this.backend.declareSchedule({ ...calendar, expectedRevision, target: targetInput(target) }, first)
  }

  async pause(id: string, expectedRevision: number, paused: boolean) {
    check(this.backend.setSchedulePaused, 'backend_unavailable')
    check(this.#authorize, 'forbidden')
    check(typeof paused === 'boolean')
    const row = await this.#current(id)
    observed(row, integer(expectedRevision), 'enqueue')
    check(await this.approve(row, 'set_paused', paused), 'forbidden')
    return this.backend.setSchedulePaused(id, expectedRevision, paused)
  }

  async unregister(id: string, expectedRevision: number, enqueueOnly: boolean) {
    check(this.backend.unregisterSchedule, 'backend_unavailable')
    if (enqueueOnly) check(this.#authorize, 'forbidden')
    const row = await this.#current(id)
    observed(row, integer(expectedRevision), enqueueOnly ? 'enqueue' : undefined)
    if (row.targetKind === 'enqueue') check(await this.approve(row, 'unregister'), 'forbidden')
    return this.backend.unregisterSchedule(id, expectedRevision)
  }

  async manual(id: string, expectedRevision: number, requestId: string): Promise<ScheduleDelivery> {
    check(this.backend.dispatchSchedule, 'backend_unavailable')
    check(this.#authorize, 'forbidden')
    intent(requestId)
    const row = await this.#current(id)
    observed(row, integer(expectedRevision), 'enqueue')
    check(await this.approve(row, 'manual'), 'forbidden')
    return this.backend.dispatchSchedule({
      scheduleId: id, expectedRevision, instanceId: this.instanceId, triggerSource: 'manual', requestId,
    })
  }

  async submit(request: SubmitRunRequest) {
    check(this.backend.supportsRunFinish === true, 'backend_unavailable')
    check(this.#finish, 'forbidden')
    const detached = normalizeRun(request)
    const { onFinish, ...run } = detached
    check(onFinish)
    try {
      check(await this.#finish({
        namespace: this.namespace, serviceName: this.serviceName, queue: run.queue, taskType: run.taskType,
        target: policyTarget(onFinish),
      }) === true, 'forbidden')
    } catch { throw new JobLoomError('forbidden') }
    return this.backend.submitRun({ ...run, onFinish: targetInput(onFinish) })
  }
}
