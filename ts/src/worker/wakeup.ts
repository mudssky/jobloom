/** Interrupt only idle waits; never abort a claim or an admitted job. */
export class Wakeup {
  #current = new AbortController()
  readonly #listeners = new Set<() => void>()

  get signal() { return this.#current.signal }

  notify() {
    const previous = this.#current
    this.#current = new AbortController()
    previous.abort()
    for (const listener of this.#listeners) listener()
  }

  /** Register an internal reconciliation hint for the lifetime of one lease. */
  subscribe(listener: () => void) {
    this.#listeners.add(listener)
    return () => this.#listeners.delete(listener)
  }
}

// Internal optional capability. The worker core does not import a SQL driver
// and the lifetime of a local hint never outlives the handle that owns it.
export const localWakeups = new WeakMap<object, Wakeup>()
