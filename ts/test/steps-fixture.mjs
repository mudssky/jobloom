import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { parse } from 'yaml'
import { controls, setup } from './governance-fixture.mjs'
import { names } from './storage-fixture.mjs'

const read = name => readFileSync(new URL('../../spec/v1/conformance/' + name, import.meta.url), 'utf8')
const vectors = parse(read('scenarios.yaml')).scenarios
export const corpus = JSON.parse(read('steps.json'))

export function steps(code, run, title) {
  const vector = vectors.find(v => v.id.startsWith(code + '_'))
  assert.ok(['steps', 'steps_durable'].includes(vector.suite))
  for (const name of names) {
    if (!vector.applies_to.includes(name)) continue
    test(name + ' ' + code + ' ' + (title ?? vector.id.slice(4).replaceAll('_', ' ')), { timeout: 60000 }, async t => {
      if (code === 'C88') return run(t, name, vector)
      return run(t, await setup(t, name), vector)
    })
  }
}

export async function claim(store, job = {}, request = {}) {
  const { job: { id } } = await store.enqueue({ jobType: 'work', ...job })
  const [c] = await store.claim({ ...controls, ...request })
  assert.equal(c.job.id, id)
  return c
}

export async function sqlite(f, fn) {
  const { DatabaseSync } = await import('node:sqlite')
  const db = new DatabaseSync(f.path)
  try { return fn(db) } finally { db.close() }
}
