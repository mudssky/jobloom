import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { parse } from 'yaml'
import { fixture, names } from './storage-fixture.mjs'

const spec = parse(readFileSync(new URL('../../spec/v1/conformance/scenarios.yaml', import.meta.url), 'utf8'))
export const controls = { workerId: 'a', leaseMs: 60000 }
export const invalid = { code: 'invalid_argument' }
export const stale = { code: 'fencing_mismatch' }
export const changed = { code: 'invalid_state_transition' }
export const missing = { code: 'not_found' }

export async function setup(t, name, real = false) {
  let now = Date.parse(spec.defaults.clock)
  const controlled = name === 'memory' && !real
  const f = await fixture(t, name, controlled ? () => now : undefined)
  assert.equal(f.store.mode, name)
  if (name !== 'memory') assert.notEqual(f.store, f.peer)
  async function at(ms) {
    if (controlled) { now = ms; return }
    for (;;) {
      const left = ms - await f.store.now()
      if (left <= 0) return
      await sleep(Math.min(100, left))
    }
  }
  return { ...f, at, controlled, name }
}

export function governance(code, run) {
  const vector = spec.scenarios.find(v => v.id.startsWith(code + '_'))
  assert.equal(vector.suite, 'governance')
  for (const name of names) {
    assert.ok(vector.applies_to.includes(name))
    test(name + ' ' + code + ' ' + vector.id.slice(4).replaceAll('_', ' '), { timeout: 60000 }, async t => {
      if (code === 'C42') return run(t, name, vector)
      return run(t, await setup(t, name), vector)
    })
  }
}
