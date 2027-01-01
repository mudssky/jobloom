import assert from 'node:assert/strict'
import { Session } from '../dist/sql/driver.js'
import { open } from './redis-fixture.mjs'
import { proxy } from './redis-proxy.mjs'

const unknown = { code: 'outcome_unknown' }

// Lose the response *after* the actual driver commit. The adapter must
// classify it as ambiguous, not roll forward with a retry on another writer.
export async function loseReply(t, f, operation, send) {
  if (f.name === 'redis') {
    const { link, options } = await proxy(t, f.opts)
    const writer = await open(t, options)
    const flag = { dispatch: 'dropDelivery', settle: 'dropSettlement', step: 'dropStep' }[operation]
    link[flag] = true
    await assert.rejects(send(writer), unknown)
    assert.equal(link[flag], false)
    if (operation === 'step') assert.equal(link.stepCommits, 1)
    assert.equal(writer.localBacklog, 0)
    await writer.close()
    return
  }
  const writer = await f.open()
  const [proto, method] = f.name === 'sqlite' ? [Session.prototype, 'exec'] : [(await import('pg')).Client.prototype, 'query']
  const original = proto[method]
  let commits = 0
  const hook = t.mock.method(proto, method, function (...args) {
    const pending = original.apply(this, args)
    if (args[0] !== 'COMMIT') return pending
    return pending.then(() => { commits++; throw new Error('lost committed reply') })
  })
  try {
    await assert.rejects(send(writer), unknown)
    assert.equal(commits, 1)
  } finally {
    hook.mock.restore()
    await writer.close()
  }
}
