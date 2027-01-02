import { describe, expect, it } from 'vitest'
import cases from '../../spec/v1/conformance/dispatch-inputs.json'
import calendar from '../../spec/v1/conformance/timezones.json'
import { approvedInput, declaration, findReceipt, newIntent, validId } from '../src/dispatch'
import { delivery } from './fixtures'

describe('write-only declaration review', () => {
  it('checks the common C73 inventory before putting a value in a POST', () => {
    for (const row of cases.valid) expect(approvedInput(JSON.stringify(row))).toEqual(row)
    for (const row of cases.invalid) expect(approvedInput(JSON.stringify(row))).toBeNull()
    const widest = Object.fromEntries(
      Array.from({ length: cases.limits.max_object_members }, (_, i) => [`n${i}`, 1]),
    )
    expect(approvedInput(JSON.stringify(widest))).toEqual(widest)
    expect(approvedInput(JSON.stringify({ ...widest, extra: 1 }))).toBeNull()
    let nested: unknown = 1
    for (let n = 2; n < cases.limits.max_depth; n++) nested = [nested]
    expect(approvedInput(JSON.stringify({ nested }))).toEqual({ nested })
    expect(approvedInput(JSON.stringify({ nested: [nested] }))).toBeNull()
  })
  it('rejects duplicate and unsafe JSON without mistaking punctuation inside strings for fields', () => {
    for (const raw of [
      '[]',
      '1',
      'null',
      '',
      '{"a":1,"\\u0061":2}',
      '{"x":{"y":0,"y":1}}',
      '{"a":1e400}',
      '{"x":9007199254740993}',
      '{"a":"\\ud800"}',
      '{"name":"\\u0000"}',
      '{"v":"Bearer x"}',
      '{"nested":{"api_key":false}}',
      '{"other":{"sessionId":0}}',
      '{"v":"https://example.invalid/"}',
    ])
      expect(approvedInput(raw)).toBeNull()
    const obj = { text: 'field: "a": 0', x: [null, true, {}, { pair: ':::' }] }
    expect(approvedInput(JSON.stringify(obj))).toEqual(obj)
    const near = JSON.stringify({ x: '界'.repeat(5458) })
    expect(approvedInput(`${near}  `)).not.toBeNull()
    expect(approvedInput(`${near}   `)).toBeNull()
  })
  it('builds one calendar and keeps the exact revision, including a tombstone', () => {
    for (const id of ['', '.', '..', '/', 'broken\\id', '\t']) expect(validId(id)).toBe(false)
    const form = new FormData()
    for (const [key, value] of Object.entries({
      name: 'Hourly',
      queue: 'send',
      job_type: 'digest',
      mode: 'leader',
      timezone: 'UTC',
      interval_seconds: '60',
      input: '{}',
    }))
      form.set(key, value)
    expect(declaration(form, 'daily', 0)).toMatchObject({
      expected_revision: 0,
      interval_seconds: 60,
      input: {},
    })
    form.set('cron_expr', '*/5 * * * *')
    expect(declaration(form, 'daily', 4)).toBe('dispatch.badFields')
    form.delete('interval_seconds')
    const result = declaration(form, 'daily', 4)
    expect(result).toMatchObject({ expected_revision: 4, cron_expr: '*/5 * * * *' })
    expect(result).not.toHaveProperty('interval_seconds')
    for (const expr of calendar.invalid_cron) {
      form.set('cron_expr', expr)
      expect(declaration(form, 'daily', 4)).toBe('dispatch.badCron')
    }
    for (const [, expr] of calendar.cron) {
      if (!expr) throw Error('Missing shared Cron example')
      form.set('cron_expr', expr)
      expect(declaration(form, 'daily', 4)).toMatchObject({ cron_expr: expr })
    }
    for (const [name, timezone] of Object.entries(calendar.names)) {
      form.set('timezone', name)
      expect(declaration(form, 'daily', 4)).toMatchObject({ timezone })
    }
    for (const name of calendar.invalid) {
      form.set('timezone', name)
      expect(declaration(form, 'daily', 4)).toBe('dispatch.badFields')
    }
    form.delete('input')
    expect(declaration(form, 'daily', 4)).toBe('dispatch.badInput')
  })
})

it('binds reconciliation to the original ID, generation and manual intent', () => {
  expect(newIntent()).toMatch(/^[a-f0-9]{32}$/)
  expect(newIntent()).not.toBe(newIntent())
  const request = {
    id: delivery.schedule_id,
    expected_revision: delivery.revision,
    request_id: delivery.id.slice(5),
  }
  expect(
    findReceipt(
      [
        { ...delivery, schedule_id: 'other' },
        { ...delivery, revision: 4 },
        { ...delivery, trigger_source: 'schedule' },
        { ...delivery, id: 'other' },
      ],
      request,
    ),
  ).toBeUndefined()
  expect(findReceipt([delivery], request)).toEqual(delivery)
})
