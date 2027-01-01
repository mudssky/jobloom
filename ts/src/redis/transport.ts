import { createHash } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import {
  ClientClosedError, ClientOfflineError, ConnectionTimeoutError, createClient,
  ErrorReply, SocketClosedUnexpectedlyError, SocketTimeoutError,
} from '@redis/client'
import type { RedisClientType } from '@redis/client'
import { errorCodes } from '../types.js'
import { JobLoomError } from '../worker/domain.js'
import { check, instant, integer } from '../worker/validation.js'

export type FallbackPolicy = 'fail_closed' | 'fallback_memory'
export interface RedisOptions {
  /** Standalone Redis 7+ endpoint. Credentials are private to this adapter. */
  url: string
  keyPrefix?: string
  fallback?: FallbackPolicy
  readOnly?: boolean
  /** Finished execution history per schedule, excluding live leases (default 100). */
  historyLimit?: number
  /** Retained attempts per job, including the live attempt (default 20). */
  attemptLimit?: number
}

type State = 'starting' | 'online' | 'offline' | 'refused' | 'closed'
type Arguments = Record<string, unknown>
type Decode<T> = (value: unknown) => T

const reads = new Set([
  'time', 'get_job', 'list_jobs', 'list_attempts', 'list_job_steps', 'queue_stats', 'get_run', 'list_runs',
  'list_schedule_definitions', 'list_due_schedules', 'list_schedule_deliveries', 'list_run_finishes',
  'get_schedule', 'list_schedules', 'list_schedule_runs', 'cache_get',
  'get_job_by_dedup_key', 'list_queue_pauses', 'preview_dead_jobs', 'list_workers',
  'get_resource_limit', 'list_resource_limits', 'get_config', 'list_configs', 'get_config_schema', 'list_config_schemas',
])

const networkErrors = new Set([
  'EPIPE', 'ETIMEDOUT', 'ECONNREFUSED', 'ECONNRESET', 'ECONNABORTED', 'EAI_AGAIN',
  'EHOSTUNREACH', 'ENETUNREACH', 'ENOTFOUND', 'ENETDOWN', 'ERR_SOCKET_CLOSED',
])

function disconnected(error: unknown): boolean {
  if (error instanceof AggregateError) return error.errors.length > 0 && error.errors.every(disconnected)
  return error instanceof ConnectionTimeoutError || error instanceof SocketTimeoutError ||
    error instanceof SocketClosedUnexpectedlyError ||
    (error instanceof Error && 'code' in error && typeof error.code === 'string' && networkErrors.has(error.code))
}

function validateUrl(value: string) {
  try {
    check(typeof value === 'string' && !/[\s\\]/.test(value))
    const url = new URL(value)
    check(['redis:', 'rediss:'].includes(url.protocol) && url.hostname && !url.search && !url.hash &&
      /^(\/\d*)?$/.test(url.pathname) && Number.isSafeInteger(Number(url.pathname.slice(1))))
    // Reject bad escapes before a network outage can activate fallback.
    decodeURIComponent(url.username)
    decodeURIComponent(url.password)
  } catch { throw new JobLoomError('invalid_argument') }
}

async function bounded<T>(pending: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new ConnectionTimeoutError()), ms)
    })
    return await Promise.race([pending, timeout])
  } finally { clearTimeout(timer) }
}

function dispose(client?: RedisClientType) {
  if (client?.isOpen) client.destroy()
}

function malformed(read: boolean) {
  return new JobLoomError(read ? 'internal_error' : 'outcome_unknown')
}

function envelope(raw: unknown, read: boolean) {
  if (typeof raw !== 'string') throw malformed(read)
  let reply: { data?: unknown; again?: boolean; error?: unknown }
  try { reply = JSON.parse(raw) } catch { throw malformed(read) }
  if (!reply || typeof reply !== 'object' || Array.isArray(reply)) throw malformed(read)
  if ('error' in reply) {
    const code = errorCodes.find(code => code === reply.error)
    if (!code || 'data' in reply || 'again' in reply) throw malformed(read)
    throw new JobLoomError(code)
  }
  if (!('data' in reply) || ('again' in reply && typeof reply.again !== 'boolean')) throw malformed(read)
  return reply
}

function clock(value: unknown) {
  check(typeof value === 'number', 'internal_error')
  return instant(value)
}

/** A published socket has already completed AUTH, SELECT and a layout probe.
 * The SDK alone owns reconnection; a new socket never inherits queued writes. */
export class Remote {
  readonly #url: string
  readonly #prefix: string
  readonly #script: string
  readonly #sha: string
  readonly readOnly: boolean
  readonly historyLimit: number
  readonly attemptLimit: number
  #state: State = 'starting'
  #epoch = 0
  #connection?: RedisClientType
  #connecting?: RedisClientType
  #checking?: Promise<void>
  #timer?: ReturnType<typeof setTimeout>
  #onLoss?: () => void

  private constructor(options: RedisOptions, script: string) {
    this.#url = options.url
    this.#prefix = options.keyPrefix ?? 'jobloom'
    this.#script = script
    // Redis EVALSHA identifies the exact packaged script with this digest.
    this.#sha = createHash('sha1').update(script).digest('hex')
    this.readOnly = options.readOnly ?? false
    this.historyLimit = integer(options.historyLimit ?? 100, 1, 1000)
    this.attemptLimit = integer(options.attemptLimit ?? 20, 1, 1000)
    check(typeof this.#prefix === 'string' && /^[a-zA-Z0-9_.:-]{1,128}$/.test(this.#prefix))
    check(typeof this.readOnly === 'boolean' && (!this.readOnly || options.fallback !== 'fallback_memory'))
  }

  static async #create(options: RedisOptions) {
    validateUrl(options.url)
    check(options.fallback === undefined || options.fallback === 'fail_closed' || options.fallback === 'fallback_memory')
    let script: string
    try { script = await readFile(new URL('../../contracts/dispatch.lua', import.meta.url), 'utf8') }
    catch { throw new JobLoomError('internal_error') }
    return new Remote(options, script)
  }

  /** One explicit offline upgrade page. An ordinary open must never bypass
   * TIME's revision barrier; a lost upgrade reply is not grounds to retry. */
  static async upgrade(options: RedisOptions, limit: number) {
    check(!options.readOnly && options.fallback !== 'fallback_memory', 'forbidden')
    integer(limit, 1, 64)
    const remote = await Remote.#create(options)
    try {
      await remote.#connect(true)
      return await remote.call('upgrade_storage', { from_version: '0001', to_version: '0004', limit }, raw => {
        const result = raw as { version: string; done: boolean; inspected: number }
        check(typeof result.done === 'boolean' && (result.done ? result.version === '0004' :
          ['0001', '0002', '0003'].includes(result.version)))
        integer(result.inspected, 0, limit)
        return result
      })
    } finally { await remote.close() }
  }

  static async open(options: RedisOptions) {
    const remote = await Remote.#create(options)
    try { await remote.#probe() } catch (error) {
      if (options.fallback !== 'fallback_memory' || !remote.offline) {
        await remote.close()
        throw error
      }
    }
    if (!remote.readOnly) remote.#monitor()
    return remote
  }

  get namespace() { return this.#prefix }
  get epoch() { return this.#epoch }
  get closed() { return this.#state === 'closed' }
  get online() { return this.#state === 'online' && !!this.#connection?.isReady }
  get offline() { return this.#state === 'offline' }

  onLoss(callback: () => void) { this.#onLoss = callback }

  assertOpen(write = false) {
    check(!this.closed, 'backend_unavailable')
    check(!write || !this.readOnly, 'forbidden')
  }

  /** Ignore late failures on a replaced link. Never treat a layout, ACL,
   * certificate or configuration failure as permission for local work. */
  #lost(client: RedisClientType, error: unknown) {
    if (this.#connection !== client || this.closed) return
    this.#connection = undefined
    this.#state = disconnected(error) ? 'offline' : 'refused'
    this.#epoch++
    this.#onLoss?.()
    dispose(client)
  }

  async #send(client: RedisClientType, op: string, payload: string): Promise<unknown> {
    const args = ['1', this.#prefix, op, payload]
    if (this.readOnly) return bounded(client.sendCommand(['EVAL_RO', this.#script, ...args]), 3000)
    try {
      return await bounded(client.sendCommand(['EVALSHA', this.#sha, ...args]), 3000)
    } catch (error) {
      // NOSCRIPT is positive proof of non-execution, unlike a lost reply.
      if (!(error instanceof ErrorReply) || !/^NOSCRIPT\b/.test(error.message)) throw error
      if (!client.isReady) throw new ClientOfflineError()
      return bounded(client.sendCommand(['EVAL', this.#script, ...args]), 3000)
    }
  }

  async #connect(upgrading = false) {
    let candidate: RedisClientType
    try {
      candidate = createClient({
        url: this.#url, socket: { connectTimeout: 3000, reconnectStrategy: false },
        disableOfflineQueue: true, disableClientInfo: true,
      })
    } catch { throw new JobLoomError('invalid_argument') }
    this.#connecting = candidate
    candidate.on('error', error => this.#lost(candidate, error))
    try {
      await bounded(candidate.connect(), 3500)
      if (!upgrading) {
        const reply = envelope(await this.#send(candidate, 'time', '{}'), true)
        check(!reply.again, 'internal_error')
        clock(reply.data)
      }
      if (!candidate.isReady) throw new SocketClosedUnexpectedlyError()
      this.assertOpen()
      this.#connection = candidate
      this.#state = 'online'
      this.#epoch++
    } catch (error) {
      if (!this.closed) this.#state = disconnected(error) ? 'offline' : 'refused'
      dispose(candidate)
      throw error instanceof JobLoomError ? error : new JobLoomError('backend_unavailable')
    } finally { this.#connecting = undefined }
  }

  async #probe() {
    this.assertOpen()
    if (!this.#connection) return this.#connect()
    const client = this.#connection
    try { await this.now() } catch (error) {
      this.#lost(client, error)
      throw error
    }
  }

  #monitor() {
    if (this.closed) return
    this.#timer = setTimeout(async () => {
      this.#checking = this.#probe()
      try { await this.#checking } catch { /* reachability is reflected in health */ }
      this.#checking = undefined
      this.#monitor()
    }, 500)
    this.#timer.unref?.()
  }

  async close() {
    if (!this.closed) {
      this.#state = 'closed'
      this.#epoch++
      clearTimeout(this.#timer)
      this.#onLoss?.()
      dispose(this.#connection)
      dispose(this.#connecting)
      this.#connection = undefined
    }
    await this.#checking?.catch(() => {})
  }

  now() { return this.call('time', {}, clock) }

  async call<T>(op: string, input: Arguments, decode: Decode<T>): Promise<T> {
    const read = reads.has(op)
    this.assertOpen(!read)
    const payload = JSON.stringify(input)
    check(Buffer.byteLength(payload) <= 8 * 1024 * 1024)
    if (this.readOnly && !this.#connection) {
      // Read-only mounts have no background timer or write initialization.
      this.#checking ??= this.#connect().finally(() => { this.#checking = undefined })
      await this.#checking
    }
    const client = this.#connection
    for (let n = 0; n < 64; n++) {
      check(client && client === this.#connection && client.isReady, 'backend_unavailable')
      let raw: unknown
      try { raw = await this.#send(client, op, payload) } catch (error) {
        this.#lost(client, error)
        if (read || error instanceof ClientClosedError || error instanceof ClientOfflineError) {
          throw new JobLoomError('backend_unavailable')
        }
        throw new JobLoomError('outcome_unknown')
      }
      const reply = envelope(raw, read)
      if (reply.again) {
        // Only a confirmed housekeeping-only claim is repeatable.
        if (op !== 'claim' || !Array.isArray(reply.data) || reply.data.length) throw malformed(read)
        continue
      }
      try { return decode(reply.data) } catch { throw malformed(read) }
    }
    throw new JobLoomError('rate_limited')
  }
}
