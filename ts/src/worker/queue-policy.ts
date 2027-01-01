import { check, integer, text } from './validation.js'

/** Local start tickets do not affect routing, completion order or other Workers. */
export interface QueuePolicy {
  strategy: 'strict' | 'round_robin' | 'weighted'
  queues: readonly string[]
  /** Required only for weighted: one integer in 1–64 for each distinct queue. */
  weights?: readonly number[]
}

/** Reserve synchronously before any storage I/O. Comparing the reservation
 * object, rather than its wrapped ticket, protects a newer slot's position. */
export class QueueSelector {
  readonly queues: readonly string[]
  readonly #ends: number[]
  readonly #rotate: boolean
  #next = 0
  #latest?: object

  constructor(policy: QueuePolicy) {
    check(policy && typeof policy === 'object' && Array.isArray(policy.queues))
    const { strategy, weights } = policy
    check(strategy === 'strict' || strategy === 'round_robin' || strategy === 'weighted')
    integer(policy.queues.length, 1, 64)
    this.queues = Object.freeze(Array.from(policy.queues, text))
    check(new Set(this.queues).size === this.queues.length)
    if (strategy === 'weighted') check(Array.isArray(weights) && weights.length === this.queues.length)
    else check(weights === undefined)
    this.#rotate = strategy !== 'strict'
    let end = 0
    this.#ends = this.queues.map((_, i) => end += weights ? integer(weights[i]!, 1, 64) : 1)
  }

  reserve(override?: string) {
    if (override !== undefined || !this.#rotate) {
      return { queues: override === undefined ? this.queues : [override], start: 0, won: () => {} }
    }
    const turn = this.#latest = {}, total = this.#ends.at(-1)!
    const start = this.#ends.findIndex(end => end > this.#next)
    this.#next = (this.#next + 1) % total
    return {
      queues: this.queues, start,
      won: (index: number) => {
        // A hit in the original block spends just its reserved ticket.
        // A later hit skips holes and consumes the winning block's first ticket.
        if (turn !== this.#latest || index === start) return
        this.#next = ((this.#ends[index - 1] ?? 0) + 1) % total
      },
    }
  }
}
