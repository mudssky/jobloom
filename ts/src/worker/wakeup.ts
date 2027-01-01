/** Interrupt only idle waits; never abort a claim or an admitted job. */
export class Wakeup {
  #current = new AbortController()

  get signal() { return this.#current.signal }

  notify() {
    const previous = this.#current
    this.#current = new AbortController()
    previous.abort()
  }
}

// Internal optional capability. The worker core does not import a SQL driver
// and the lifetime of a local hint never outlives the handle that owns it.
export const localWakeups = new WeakMap<object, Wakeup>()
