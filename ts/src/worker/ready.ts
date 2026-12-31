import type { Job, ResourceLimit, Run } from './domain.js'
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

  constructor(readonly jobType: string, readonly runId?: string, readonly concurrencyKey?: string) {}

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

const streamId = (j: Job) =>
  j.runId ? 'run:' + j.runId : j.concurrencyKey ? 'type:' + j.jobType + '\0ck:' + j.concurrencyKey : 'type:' + j.jobType

/** Merge at most one head per eligible Run or standalone task type. A paused,
 * unsupported or saturated stream cannot block work in another stream. */
export class ReadyQueues {
  readonly #queues = new Map<string, Map<string, Stream>>()

  push(job: Job, now: number) {
    let streams = this.#queues.get(job.queue)
    if (!streams) this.#queues.set(job.queue, streams = new Map())
    const key = streamId(job)
    let stream = streams.get(key)
    if (!stream) streams.set(key, stream = new Stream(job.jobType, job.runId, job.runId ? undefined : job.concurrencyKey))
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

  take(
    queue: string,
    limit: number,
    types: string[] | undefined,
    now: number,
    runs: Map<string, Run>,
    limits: Map<string, ResourceLimit>,
    concRunning: Map<string, number>,
  ): { chosen: Job[]; keyNext: Map<string, number> } {
    const keyNext = new Map<string, number>()
    const streams = this.#queues.get(queue)
    if (!streams) return { chosen: [], keyNext }
    const accepted = types && new Set(types), reserved = new Map<string, number>()
    const keyPicked = new Map<string, number>()
    const chosen: Job[] = [], skipped: Job[] = []
    const scanCap = Math.max(limit * 16, 64)
    const keyAllowed = (ck?: string): boolean => {
      if (!ck) return true
      const rl = limits.get(ck)
      if (!rl) return true
      if (rl.maxConcurrency !== undefined) {
        if ((concRunning.get(ck) ?? 0) + (keyPicked.get(ck) ?? 0) >= rl.maxConcurrency) return false
      }
      if (rl.minIntervalMs !== undefined) {
        const gate = keyNext.get(ck) ?? rl.nextAllowedAt ?? 0
        if (gate > now) return false
      }
      return true
    }
    try {
      while (chosen.length < limit) {
        let best: Job | undefined
        for (const stream of streams.values()) {
          if (accepted && !accepted.has(stream.jobType)) continue
          if (stream.concurrencyKey && !keyAllowed(stream.concurrencyKey)) continue
          if (stream.runId) {
            const r = runs.get(stream.runId)!
            if (r.controlStatus !== 'active' || r.runningItems + (reserved.get(r.id) ?? 0) >= r.runConcurrency) continue
          }
          const candidate = stream.peek(now)
          if (candidate && (!best || precedes(candidate, best))) best = candidate
        }
        if (!best) break
        if (!keyAllowed(best.concurrencyKey)) {
          if (skipped.length >= scanCap) break
          this.remove(best)
          skipped.push(best)
          continue
        }
        check(BigInt(best.fencingToken) < TOKEN_MAX, 'invalid_state_transition')
        if (best.runId) reserved.set(best.runId, (reserved.get(best.runId) ?? 0) + 1)
        if (best.concurrencyKey) {
          const rl = limits.get(best.concurrencyKey)
          if (rl) {
            keyPicked.set(best.concurrencyKey, (keyPicked.get(best.concurrencyKey) ?? 0) + 1)
            if (rl.minIntervalMs !== undefined) keyNext.set(best.concurrencyKey, now + rl.minIntervalMs)
          }
        }
        this.remove(best)
        chosen.push(best)
      }
      return { chosen, keyNext }
    } catch (error) {
      for (const job of chosen) this.push(job, now)
      throw error
    } finally {
      for (const job of skipped) this.push(job, now)
    }
  }
}
