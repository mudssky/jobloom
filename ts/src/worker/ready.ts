import type { Job, ResourceLimit, Run } from './domain.js'
import { claimBudget, executionDeadline, expired, gateOpen } from './governance.js'
import { check, compare, deadline, TOKEN_MAX } from './validation.js'

function precedes(a: Job, b: Job): boolean {
  if (a.priority !== b.priority) return a.priority > b.priority
  return a.runAt !== b.runAt ? a.runAt < b.runAt : compare(a.id, b.id) < 0
}

/** Indexed heaps support removal and priority changes without tombstones. */
export class Heap<T> {
  readonly #items: T[] = []
  readonly #positions = new Map<T, number>()

  constructor(private readonly before: (a: T, b: T) => boolean) {}

  get head() { return this.#items[0] }
  get size() { return this.#items.length }

  add(item: T) {
    this.#sift(item, this.#items.length)
  }

  remove(item: T): boolean {
    const index = this.#positions.get(item)
    if (index === undefined) return false
    this.#positions.delete(item)
    const tail = this.#items.pop()!
    if (index !== this.#items.length) this.#sift(tail, index)
    return true
  }

  #set(index: number, item: T) {
    this.#items[index] = item
    this.#positions.set(item, index)
  }

  #sift(item: T, at: number) {
    while (at > 0) {
      const parent = Math.floor((at - 1) / 2)
      if (!this.before(item, this.#items[parent]!)) break
      this.#set(at, this.#items[parent]!)
      at = parent
    }
    while (at * 2 + 1 < this.#items.length) {
      let child = at * 2 + 1
      if (this.#items[child + 1] && this.before(this.#items[child + 1]!, this.#items[child]!)) child++
      if (!this.before(this.#items[child]!, item)) break
      this.#set(at, this.#items[child]!)
      at = child
    }
    this.#set(at, item)
  }
}

const streamId = (j: Job) => [j.jobType, j.runId, j.concurrencyKey].join('\0')

/** Each resource contributes only its best stream. A single saturated key
 * must not fill the budget even when split across many Runs and job types. */
class HeadIndex {
  readonly #top = new Heap<Job>(precedes)
  readonly #keys = new Map<string, Heap<Job>>()

  get head() { return this.#top.head }
  get empty() { return !this.#keys.size && !this.#top.size }

  change(job: Job, add: boolean) {
    const key = job.concurrencyKey
    if (!key) {
      if (add) this.#top.add(job)
      else this.#top.remove(job)
      return
    }
    let streams = this.#keys.get(key)
    if (!streams) this.#keys.set(key, streams = new Heap(precedes))
    const old = streams.head
    if (add) streams.add(job)
    else streams.remove(job)
    if (old === streams.head) return
    if (old) this.#top.remove(old)
    if (streams.head) this.#top.add(streams.head)
    else this.#keys.delete(key)
  }

  suppress(key: string, restore: (() => void)[]) {
    const job = this.#keys.get(key)?.head
    if (job && this.#top.remove(job)) restore.push(() => this.#top.add(job))
  }
}

/** Partition Run members as well as standalone work by resource. Suppressing a
 * closed stream costs one head lookup regardless of its backlog. Keep a global
 * heap and a typed index so wildcard and filtered claims both avoid full scans. */
class Queue {
  readonly delayed = new Heap<Job>((a, b) => a.runAt < b.runAt || (a.runAt === b.runAt && precedes(a, b)))
  readonly streams = new Map<string, Heap<Job>>()
  readonly heads = new HeadIndex()
  readonly types = new Map<string, HeadIndex>()

  publish(job: Job) {
    let typed = this.types.get(job.jobType)
    if (!typed) this.types.set(job.jobType, typed = new HeadIndex())
    typed.change(job, true)
    this.heads.change(job, true)
  }

  hide(job: Job) {
    const typed = this.types.get(job.jobType)!
    typed.change(job, false)
    if (typed.empty) this.types.delete(job.jobType)
    this.heads.change(job, false)
  }

  change(job: Job, insert: boolean) {
    const key = streamId(job)
    let stream = this.streams.get(key)
    if (!stream) {
      if (!insert) return
      this.streams.set(key, stream = new Heap(precedes))
    }
    const previous = stream.head
    if (insert) stream.add(job)
    else stream.remove(job)
    if (previous === stream.head) return
    if (previous) this.hide(previous)
    if (stream.head) this.publish(stream.head)
    else this.streams.delete(key)
  }

  first(types?: string[]) {
    if (!types) return this.heads.head
    let best: Job | undefined
    for (const type of types) {
      const head = this.types.get(type)?.head
      if (head && (!best || precedes(head, best))) best = head
    }
    return best
  }
}

/** Merge only indexed heads. Bounded promotion is separate from the candidate
 * budget: do not reserve lower-priority work ahead of a still-unpromoted Job. */
export class ReadyQueues {
  readonly #queues = new Map<string, Queue>()

  push(job: Job, now: number) {
    let q = this.#queues.get(job.queue)
    if (!q) this.#queues.set(job.queue, q = new Queue())
    if (job.runAt > now) q.delayed.add(job)
    else q.change(job, true)
  }

  remove(job: Job) {
    const q = this.#queues.get(job.queue)
    if (!q) return
    if (!q.delayed.remove(job)) q.change(job, false)
    if (!q.streams.size && !q.delayed.head) this.#queues.delete(job.queue)
  }

  take(
    queue: string,
    limit: number,
    types: string[] | undefined,
    now: number,
    runs: Map<string, Run>,
    limits: Map<string, ResourceLimit>,
    concRunning: Map<string, number>,
    paused: (type: string) => boolean,
  ) {
    const result = { chosen: [] as Job[], keyNext: new Map<string, number>(), inspected: 0, promoted: 0 }
    const q = this.#queues.get(queue)
    if (!q) return result
    while (q.delayed.head && q.delayed.head.runAt <= now) {
      if (result.promoted === Math.max(512, claimBudget(limit))) return result
      const job = q.delayed.head
      q.delayed.remove(job)
      q.change(job, true)
      result.promoted++
    }

    const { chosen, keyNext } = result
    const reserved = new Map<string, number>(), picked = new Map<string, number>()
    const hidden: Job[] = [], budget = claimBudget(limit)
    const accepted = types?.filter(type => !paused(type))
    const suppressed: (() => void)[] = []
    const restore = () => {
      for (const undo of suppressed) undo()
      for (const job of hidden) q.publish(job)
    }
    let failed = true
    try {
      while (chosen.length < limit && result.inspected < budget) {
        const job = q.first(accepted)
        if (!job) break
        result.inspected++
        const run = job.runId && runs.get(job.runId)
        const ck = job.concurrencyKey, gate = ck && limits.get(ck)
        const closed = gate && !gateOpen(gate, (concRunning.get(ck) ?? 0) + (picked.get(ck) ?? 0), now, keyNext.get(ck))
        if (closed) {
          if (accepted) for (const type of accepted) q.types.get(type)?.suppress(ck, suppressed)
          else q.heads.suppress(ck, suppressed)
          continue
        }
        if (paused(job.jobType) || (run && (run.controlStatus !== 'active' ||
          run.finishedAt !== undefined || run.runningItems + (reserved.get(run.id) ?? 0) >= run.runConcurrency))) {
          q.hide(job)
          hidden.push(job)
          continue
        }
        if (expired(job, now) || job.runAt > now) {
          // Expired work stays on the independent expiry index, not in the
          // dispatch path. A backwards clock moves future work back to delayed.
          q.change(job, false)
          if (job.runAt > now) q.delayed.add(job)
          continue
        }
        check(BigInt(job.fencingToken) < TOKEN_MAX && job.attempts < job.maxAttempts, 'invalid_state_transition')
        executionDeadline(job, now)
        if (run) reserved.set(run.id, (reserved.get(run.id) ?? 0) + 1)
        if (gate) {
          picked.set(ck, (picked.get(ck) ?? 0) + 1)
          if (gate.minIntervalMs) keyNext.set(ck, deadline(now, gate.minIntervalMs))
        }
        q.change(job, false)
        chosen.push(job)
      }
      failed = false
      return result
    } finally {
      // Restore key and stream heads before rolling back a failed preflight.
      restore()
      if (failed) for (const job of chosen) q.change(job, true)
      if (!q.streams.size && !q.delayed.head) this.#queues.delete(queue)
    }
  }
}
