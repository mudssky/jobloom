import type { JobStep } from './steps.js'
import { recordReuse, stepCapacity, stepValue } from './steps.js'
import { check } from './validation.js'

interface Entry {
  metadata: JobStep
  resultJson: string
}

/** Private results have exactly the lifetime of their Job. All access is
 * synchronous in the same event-loop turn as the owner's lease check. */
export class MemorySteps {
  readonly #jobs = new Map<string, Map<string, Entry>>()

  load(id: string, attempt: string, key: string, now: number) {
    const entry = this.#jobs.get(id)?.get(key)
    if (!entry) return undefined
    const { metadata, resultJson } = entry
    check(stepValue(resultJson, true).sizeBytes === metadata.sizeBytes, 'invalid_state_transition')
    if (recordReuse(attempt, metadata.reusedAttempt ?? metadata.committedAttempt)) {
      metadata.reusedAttempt = attempt
      metadata.reusedAt = now
    }
    return resultJson
  }

  commit(id: string, attempt: string, key: string, now: number, resultJson: string, sizeBytes: number, label?: string) {
    const entries = this.#jobs.get(id) ?? new Map<string, Entry>()
    const existing = entries.get(key)
    if (existing) {
      check(existing.resultJson === resultJson && existing.metadata.label === label, 'invalid_state_transition')
      return
    }
    let used = 0
    for (const row of entries.values()) used += row.metadata.sizeBytes
    const ordinal = stepCapacity(entries.size, used, sizeBytes)
    entries.set(key, {
      resultJson, metadata: { ordinal, sizeBytes, committedAttempt: attempt, committedAt: now, ...(label && { label }) },
    })
    this.#jobs.set(id, entries)
  }

  list(id: string) {
    return Array.from(this.#jobs.get(id)?.values() ?? [], row => ({ ...row.metadata }))
  }

  remove(id: string) { this.#jobs.delete(id) }
}
