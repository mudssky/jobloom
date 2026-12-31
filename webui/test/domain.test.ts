import { describe, expect, it } from 'vitest'
import { activity, lag, matches, runStats, scheduleState } from '../src/domain'
import { dictionaries, resolveLocale } from '../src/i18n'
import { job, run, schedule, stamp } from './fixtures'

const now = Date.parse(stamp)
describe('service clock', () => {
  it('counts all terminal items, but not in-flight jobs; estimates only when meaningful', () => {
    expect(runStats(run, now + 120000)).toMatchObject({ percent: 40, rate: 2, eta: 3, done: 4 })
    expect(runStats({ ...run, control_status: 'paused' }, now + 120000)).toMatchObject({
      display: 'paused',
      eta: null,
    })
    expect(
      runStats(
        { ...run, status: 'cancelled', control_status: 'cancelled', cancelled_items: 7, running_items: 0 },
        now + 120000,
      ),
    ).toMatchObject({ finished: true, percent: 100, eta: null })
    expect(runStats(run, now - 1).eta).toBeNull()
  })
  it('ignores unarmed schedules and never invents negative lag', () => {
    expect(lag(schedule, now + 7000)).toBe(7000)
    expect(lag(schedule, now - 1)).toBe(0)
    expect(lag({ ...schedule, paused: true }, now + 1)).toBe(0)
    expect(lag({ ...schedule, enabled: false }, now + 1)).toBe(0)
    expect(scheduleState({ ...schedule, running_run_id: 'run' })).toBe('running')
  })
  it('bins retained terminal jobs, not attempts or out-of-window rows', () => {
    const slots = activity(
      [
        job,
        { ...job, status: 'completed' },
        { ...job, status: 'running' },
        { ...job, finished_at: new Date(now - 3600001).toISOString() },
        { ...job, finished_at: new Date(now + 1).toISOString() },
      ],
      now,
      60,
    )
    expect(slots.get(job.queue)).toHaveLength(60)
    expect(slots.get(job.queue)?.at(-1)).toEqual({ completed: 1, dead: 1 })
    expect(slots.get(job.queue)?.[0]?.dead).toBe(0)
    expect(matches(' FEtch 1 ', job.job_type, job.id)).toBe(true)
    expect(matches('fetch missing', job.job_type)).toBe(false)
  })
})
describe('languages', () => {
  it('respects explicit host locale or the first supported browser language', () => {
    expect(resolveLocale('en', ['zh-CN'])).toBe('en')
    expect(resolveLocale('auto', ['es', 'zh-Hant', 'en-US'])).toBe('zh-CN')
    expect(resolveLocale('auto', ['en-GB', 'zh'])).toBe('en')
    expect(resolveLocale('auto', [])).toBe('en')
  })
  it('requires both dictionaries to define the same nonempty strings and arguments', () => {
    const { en, 'zh-CN': zh } = dictionaries
    expect(Object.keys(en).sort()).toEqual(Object.keys(zh).sort())
    const params = (text: string) => text.match(/{{\w+}}/g)?.sort()
    for (const key of Object.keys(en) as (keyof typeof en)[]) {
      expect(en[key].trim(), key).not.toBe('')
      expect(zh[key].trim(), key).not.toBe('')
      expect(params(en[key]), key).toEqual(params(zh[key]))
    }
  })
})
