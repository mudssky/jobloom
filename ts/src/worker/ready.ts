import type { Job, Run } from './domain.js'
import { check, compare, TOKEN_MAX } from './validation.js'

function precedes(a: Job, b: Job, delayed = false): boolean {
  if (!delayed && a.priority !== b.priority) return a.priority > b.priority
  return a.runAt !== b.runAt ? a.runAt < b.runAt : compare(a.id, b.id) < 0
}

/** Indexed heaps support cancellation and priority bumps without tombstones. */
class Heap {
  readonly #items: Job[] = []
  readonly #positions = new Map<string, number>()

  constructor(readonly delayed = false) {}

  get head() { return this.#items[0] }

  add(job: Job) {
    this.#sift(job, this.#items.length)
  }

  remove(job: Job): boolean {
    const index = this.#positions.get(job.id)
    if (index === undefined) return false
    this.#positions.delete(job.id)
    const tail = this.#items.pop()!
    if (index !== this.#items.length) this.#sift(tail, index)
    return true
  }

  #set(index: number, job: Job) {
    this.#items[index] = job
    this.#positions.set(job.id, index)
  }

  #sift(job: Job, at: number) {
    while (at > 0) {
      const parent = Math.floor((at - 1) / 2)
      if (!precedes(job, this.#items[parent]!, this.delayed)) break
      this.#set(at, this.#items[parent]!)
      at = parent
    }
    while (at * 2 + 1 < this.#items.length) {
      let child = at * 2 + 1
      if (this.#items[child + 1] && precedes(this.#items[child + 1]!, this.#items[child]!, this.delayed)) child++
      if (!precedes(this.#items[child]!, job, this.delayed)) break
      this.#set(at, this.#items[child]!)
      at = child
    }
    this.#set(at, job)
  }
}

class Stream {
  readonly ready = new Heap()
  readonly delayed = new Heap(true)

  constructor(readonly jobType: string, readonly runId?: string) {}

  peek(now: number) {
    while (this.delayed.head && this.delayed.head.runAt <= now) {
      const job = this.delayed.head
      this.delayed.remove(job)
      this.ready.add(job)
    }
    // A host clock step backwards cannot make a future job eligible.
    while (this.ready.head && this.ready.head.runAt > now) {
      const job = this.ready.head
      this.ready.remove(job)
      this.delayed.add(job)
    }
    return this.ready.head
  }
}

const streamId = (j: Job) => j.runId ? 'run:' + j.runId : 'type:' + j.jobType

/** Merge at most one head per eligible Run or standalone task type. A paused,
 * unsupported or saturated stream cannot block work in another stream. */
export class ReadyQueues {
  readonly #queues = new Map<string, Map<string, Stream>>()

  push(job: Job, now: number) {
    let streams = this.#queues.get(job.queue)
    if (!streams) this.#queues.set(job.queue, streams = new Map())
    const key = streamId(job)
    let stream = streams.get(key)
    if (!stream) streams.set(key, stream = new Stream(job.jobType, job.runId))
    const heap = job.runAt > now ? stream.delayed : stream.ready
    heap.add(job)
  }

  remove(job: Job) {
    const streams = this.#queues.get(job.queue)!
    const key = streamId(job), stream = streams.get(key)!
    if (!stream.ready.remove(job)) stream.delayed.remove(job)
    if (!stream.ready.head && !stream.delayed.head) streams.delete(key)
    if (!streams.size) this.#queues.delete(job.queue)
  }

  take(queue: string, limit: number, types: string[] | undefined, now: number, runs: Map<string, Run>): Job[] {
    const streams = this.#queues.get(queue)
    if (!streams) return []
    const accepted = types && new Set(types), reserved = new Map<string, number>()
    const chosen: Job[] = []
    try {
      while (chosen.length < limit) {
        let best: Job | undefined
        for (const stream of streams.values()) {
          if (accepted && !accepted.has(stream.jobType)) continue
          if (stream.runId) {
            const r = runs.get(stream.runId)!
            if (r.controlStatus !== 'active' || r.runningItems + (reserved.get(r.id) ?? 0) >= r.runConcurrency) continue
          }
          const candidate = stream.peek(now)
          if (candidate && (!best || precedes(candidate, best))) best = candidate
        }
        if (!best) break
        check(BigInt(best.fencingToken) < TOKEN_MAX, 'invalid_state_transition')
        if (best.runId) reserved.set(best.runId, (reserved.get(best.runId) ?? 0) + 1)
        this.remove(best)
        chosen.push(best)
      }
      return chosen
    } catch (error) {
      for (const job of chosen) this.push(job, now)
      throw error
    }
  }
}
