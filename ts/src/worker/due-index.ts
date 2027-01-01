import type { DueQuery, StoredSchedule } from './dispatch.js'
import { dueQuery } from './dispatch.js'
import { compare } from './validation.js'

interface Entry { id: string; ms: number }

/** Ordered at mutation time. A sweep seeks by tuple in logarithmic time and
 * reads at most one bounded slice, even when all definitions are future-only. */
export class DueIndex {
  readonly #rows: Entry[] = []
  readonly #registered = new Map<string, Entry>()

  #seek({ id, ms }: Entry, exclusive: boolean) {
    let left = 0, right = this.#rows.length
    while (left < right) {
      const mid = Math.floor((left + right) / 2), row = this.#rows[mid]!
      const order = row.ms - ms || compare(row.id, id)
      if (order < 0 || (exclusive && !order)) left = mid + 1
      else right = mid
    }
    return left
  }

  update(row: StoredSchedule) {
    const existing = this.#registered.get(row.id)
    if (existing) {
      this.#rows.splice(this.#seek(existing, false), 1)
      this.#registered.delete(row.id)
    }
    if (row.deleted || !row.enabled || row.paused || row.nextRunAt === undefined) return
    const entry = { id: row.id, ms: row.nextRunAt }
    this.#rows.splice(this.#seek(entry, false), 0, entry)
    this.#registered.set(entry.id, entry)
  }

  page(query: DueQuery, now: number) {
    const { cutoff, limit, after } = dueQuery(query)
    const ids: string[] = [], through = Math.min(now, cutoff)
    for (let i = after ? this.#seek(after, true) : 0; i < this.#rows.length && ids.length < limit; i++) {
      const row = this.#rows[i]!
      if (row.ms > through) break
      ids.push(row.id)
    }
    return ids
  }
}
