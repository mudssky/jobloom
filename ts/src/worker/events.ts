import type { Observation } from './runtime.js'
import { check } from './validation.js'

const encoder = new TextEncoder()
const maxSubscribers = 32, readerCapacity = 64
const kinds = new Set(['job_settled', 'schedule_settled', 'rescued', 'leadership', 'error'])

type Controller = ReadableStreamDefaultController<Uint8Array>

/** The broadcast registry must not keep an abandoned Response body alive.
 * Explicit request abort and body cancellation unregister immediately. */
class Subscriber {
  controller?: WeakRef<Controller>

  constructor(private readonly signal: AbortSignal, private readonly readers: Set<Subscriber>) {}

  readonly release = () => {
    if (!this.readers.delete(this)) return
    this.signal.removeEventListener('abort', this.release)
    abandoned.unregister(this)
    const controller = this.controller?.deref()
    if (controller?.desiredSize !== null) {
      try { controller?.close() } catch { /* body was already cancelled */ }
    }
  }

  open() {
    const body = new ReadableStream<Uint8Array>({
      start: controller => {
        this.controller = new WeakRef(controller)
        controller.enqueue(encoder.encode(': ready\n\n'))
      },
      cancel: this.release,
    }, { highWaterMark: readerCapacity })
    this.readers.add(this)
    abandoned.register(body, this, this)
    this.signal.addEventListener('abort', this.release, { once: true })
    return body
  }

  offer(frame: string) {
    const controller = this.controller?.deref()
    if (!controller || controller.desiredSize === null) { this.release(); return }
    // A slow reader drops hints, never work. Each reader gets its own bytes.
    if (controller.desiredSize > 0) {
      try { controller.enqueue(encoder.encode(frame)) } catch { this.release() }
    }
  }
}

const abandoned = new FinalizationRegistry<Subscriber>(reader => reader.release())

export class Events {
  readonly #readers = new Set<Subscriber>()

  subscribe(signal: AbortSignal) {
    check(!signal.aborted, 'backend_unavailable')
    for (const reader of this.#readers) if (!reader.controller?.deref()) reader.release()
    check(this.#readers.size < maxSubscribers, 'rate_limited')
    return new Subscriber(signal, this.#readers).open()
  }

  publish(kind: Observation['kind']) {
    if (!this.#readers.size || !kinds.has(kind)) return
    const data = JSON.stringify({ spec_version: 'v1', kind })
    for (const reader of this.#readers) reader.offer('event: jobloom\ndata: ' + data + '\n\n')
  }
}
