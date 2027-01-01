import { createClient } from '@redis/client'
import { RedisBackend } from 'jobloom/redis'

export const redisEnabled = process.env.JOBLOOM_TEST_EPHEMERAL === '1' && !!process.env.JOBLOOM_TEST_REDIS_URL

export function config() {
  if (!redisEnabled) throw new Error('requires an isolated Redis test service')
  return { url: process.env.JOBLOOM_TEST_REDIS_URL, keyPrefix: 'jobloomts_' + crypto.randomUUID().replaceAll('-', '') }
}

export async function open(t, options) {
  const store = await RedisBackend.open(options)
  t.after(() => store.close())
  return store
}

export async function redisFixture(t) {
  const options = config()
  return { store: await open(t, options), peer: await open(t, options) }
}

/** Test-only raw access for version and exact-integer fixtures. Never scan
 * keys, modify global configuration, or touch an unowned namespace. */
export async function fixtureClient(t, options) {
  if (!redisEnabled || options.url !== process.env.JOBLOOM_TEST_REDIS_URL ||
      !/^jobloomts_[a-f0-9]{32}$/.test(options.keyPrefix)) throw new Error('invalid fixture prefix')
  const client = createClient({ url: options.url, socket: { reconnectStrategy: false }, disableOfflineQueue: true })
  client.on('error', () => {})
  t.after(() => { if (client.isOpen) client.destroy() })
  try { await client.connect() } catch { throw new Error('test connection failed') }
  return client
}

export async function inspect(t, options) {
  const client = await fixtureClient(t, options)
  return async (op, suffix, ...params) => {
    if (!['GET', 'SET', 'HGET', 'HSET', 'EXISTS'].includes(op) || !['version', 'jobs', 'generations'].includes(suffix)) {
      throw new Error('unsupported fixture command')
    }
    try { return await client.sendCommand([op, options.keyPrefix + ':v1/' + suffix, ...params]) }
    catch { throw new Error('isolated Redis fixture failed') }
  }
}
