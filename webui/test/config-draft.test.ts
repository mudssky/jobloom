import { expect, it } from 'vitest'
import { blankRow, canShowForm, formPayload, objectToFreeformRows } from '../src/config-draft'
import { parseDraftObject } from '../src/lib/draft-json'

it('uses one lossless JSON interpretation for raw, freeform and structured edits', () => {
  for (const raw of [
    '{"x":1,"x":2}',
    '{"values":[{"x":1,"\\u0078":2}]}',
    '{"nested":{"v":1e400}}',
    '{"v":9007199254740993}',
  ]) {
    expect(parseDraftObject(raw)).toBeNull()
    expect(formPayload({ rows: [{ ...blankRow(), key: 'data', value: raw, type: 'json' }] })).toBeNull()
    expect(formPayload({ values: {}, structured: { data: raw } })).toBeNull()
  }
  const values = { '': '', ' a ': 'x: "y"', a: false, ['__proto__']: { nested: null }, x: [1, { a: 2 }] }
  const parsed = parseDraftObject(JSON.stringify(values))
  expect(parsed).toEqual(values)
  const rows = objectToFreeformRows(values)
  const output = formPayload({ rows: [...rows, blankRow(9)] })
  expect(output).toEqual(values)
  expect(Object.hasOwn(output ?? {}, '__proto__')).toBe(true)
  expect(formPayload({ rows: [...rows, ...rows] })).toBeNull()
  expect(formPayload({ rows: objectToFreeformRows({}) })).toEqual({})
  for (const n of [Number.NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    expect(formPayload({ values: { n }, structured: {} })).toBeNull()
    expect(formPayload({ rows: objectToFreeformRows({ n }) })).toBeNull()
  }
  expect(formPayload({ values, structured: { x: '', unset: 'null' } })).toEqual({
    '': '',
    ' a ': 'x: "y"',
    a: false,
    ['__proto__']: { nested: null },
    unset: null,
  })
})

it('keeps unrepresentable fields in JSON instead of hiding them or showing inheritance', () => {
  const props = { enabled: { type: 'boolean' }, name: { enum: ['', 'test', null] } }
  expect(canShowForm({ enabled: false, name: '' }, props)).toBe(true)
  expect(canShowForm({ enabled: null, name: null }, props)).toBe(true)
  expect(canShowForm({ enabled: 'false' }, props)).toBe(false)
  expect(canShowForm({ name: 'other' }, props)).toBe(false)
  expect(canShowForm({ extra: 1 }, props)).toBe(false)
  expect(canShowForm({ ['__proto__']: {} }, props)).toBe(false)
  expect(canShowForm({ 'a\nb': 1 }, {})).toBe(false)
  expect(canShowForm({ text: 'a\r\nb' }, {})).toBe(false)
})
