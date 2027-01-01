import { createHash } from 'node:crypto'
import { Client } from 'pg'
import { check } from '../worker/validation.js'
import { Wakeup } from '../worker/wakeup.js'

const sessions = new Map<string, Listener>()

/** A dedicated, session-affine connection, never a checked-out transaction
 * client. Hints carry no data. Coalesce bursts and reconcile after LISTEN,
 * including after reconnect, to close the subscribe/read race. */
class Listener {
  readonly subscribers = new Set<Wakeup>()
  #client?: Client
  #retry?: ReturnType<typeof setTimeout>
  #fanout?: ReturnType<typeof setTimeout>
  #opening?: Promise<void>

  constructor(private readonly dsn: string, private readonly channel: string) {}

  #notify() {
    if (this.#fanout || !this.subscribers.size) return
    this.#fanout = setTimeout(() => {
      this.#fanout = undefined
      for (const wake of this.subscribers) wake.notify()
    }, 10)
  }

  #disconnect(client: Client) {
    if (client !== this.#client) return
    this.#client = undefined
    void client.end().catch(() => {})
    if (!this.subscribers.size || this.#retry) return
    this.#retry = setTimeout(() => {
      this.#retry = undefined
      void this.connect()
    }, 500)
    this.#retry.unref?.()
  }

  connect() {
    if (this.#client || this.#retry) return this.#opening
    const client = this.#client = new Client({
      connectionString: this.dsn, application_name: 'jobloom-listen', connectionTimeoutMillis: 5000, query_timeout: 5000,
    })
    client.on('error', () => this.#disconnect(client))
    client.on('end', () => this.#disconnect(client))
    client.on('notification', msg => {
      if (this.#client === client && msg.channel === this.channel) this.#notify()
    })
    this.#opening = (async () => {
      try {
        await client.connect()
        await client.query('LISTEN ' + this.channel)
        if (client === this.#client) this.#notify()
      } catch {
        // Subscription is only a latency optimization. Polling remains live.
        this.#disconnect(client)
      }
    })()
    return this.#opening
  }

  async close() {
    clearTimeout(this.#retry)
    clearTimeout(this.#fanout)
    const client = this.#client
    this.#client = undefined
    await client?.end().catch(() => {})
  }
}

/** Use the complete connection identity, including authentication and TLS
 * options. Only the digest is a registry key; neither it nor a DSN is public. */
export async function subscribe(dsn: string, channel: string, identity: unknown[]) {
  check(/^jlq_[a-f0-9]{32}$/.test(channel), 'internal_error')
  const endpoint = new URL(dsn)
  // Only a simple schema spelling is redundant after resolving the table
  // OID. Never strip a role change or other connection/security settings.
  const options = endpoint.searchParams.getAll('options')
  if (options.length === 1 && /^-c\s*search_path=[a-z_][a-z0-9_]*$/.test(options[0]!)) {
    endpoint.searchParams.delete('options')
  }
  endpoint.searchParams.sort()
  const key = createHash('sha256').update(JSON.stringify([endpoint.href, channel, ...identity])).digest('hex')
  let session = sessions.get(key)
  if (!session) sessions.set(key, session = new Listener(dsn, channel))
  const wakeup = new Wakeup()
  session.subscribers.add(wakeup)
  await session.connect()
  return {
    wakeup,
    async close() {
      if (!session.subscribers.delete(wakeup) || session.subscribers.size) return
      sessions.delete(key)
      await session.close()
    },
  }
}
