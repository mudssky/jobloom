import { createRequire } from 'node:module'
import { cronPlan, validCronExpression } from '../cron.js'
import { normalizeTimezone } from '../timezone.js'
import { JobLoomError } from './domain.js'
import type { ScheduleDef } from './domain.js'
import { check, instant, integer, optional, resource, text } from './validation.js'

const DAY = 86400000, HOUR = 3600000, SECOND = 1000

/** Unsupported stored definitions remain readable but cannot spend an occurrence. */
export function supportedCalendar(def: ScheduleDef & { timezone: string }) {
  return !!normalizeTimezone(def.timezone) && (def.cronExpr === undefined || validCronExpression(def.cronExpr))
}

function prepare(def: ScheduleDef) {
  check(def && (def.cronExpr === undefined) !== (def.intervalSeconds === undefined))
  const id = resource(def.id), name = text(def.name ?? id)
  const timezone = def.timezone === undefined ? 'UTC' : normalizeTimezone(def.timezone)
  check(timezone)
  const mode = def.mode ?? 'cas'
  const allowConcurrent = def.allowConcurrent ?? false
  check((mode === 'cas' || mode === 'leader') && typeof allowConcurrent === 'boolean')
  const plan = def.cronExpr === undefined ? undefined : cronPlan(def.cronExpr)
  if (def.cronExpr !== undefined) check(plan)
  else integer(def.intervalSeconds!)
  const calendar = {
    id, name, description: optional(def.description), timezone, mode, allowConcurrent,
    intervalSeconds: def.intervalSeconds, cronExpr: def.cronExpr,
  }
  return { calendar, plan }
}

export function normalizeSchedule(def: ScheduleDef) {
  return prepare(def).calendar
}

interface CalendarRules {
  cycle: number
  period: number
  tables: number[][]
  zones: Readonly<Record<string, number[]>>
}

// nextAfter is synchronous. Leave the transition tables unopened for
// ordinary consumers and for UTC or fixed-rate schedules.
let loaded: CalendarRules | undefined
function rules(): CalendarRules {
  return loaded ??= createRequire(import.meta.url)('../../contracts/timezone-rules.json')
}

/** Find the constant-offset UTC segment containing this second. Tables are
 * [initial offset, transition, new offset, ...]. Rebase only the lookup to
 * the repeating Gregorian cycle, never the persisted UTC occurrence. */
function segment(zone: number[], utc: number) {
  const { cycle, period, tables } = rules()
  const second = Math.floor(utc / SECOND)
  const recurring = second >= cycle
  const at = recurring ? cycle + (second - cycle) % period : second
  const table = tables[zone[recurring ? 1 : 0]!]!
  let lo = 0, hi = (table.length - 1) / 2
  while (lo < hi) {
    const mid = Math.floor((lo + hi) / 2)
    if (table[2 * mid + 1]! <= at) lo = mid + 1
    else hi = mid
  }
  const next = table[2 * lo + 1] ?? (recurring ? cycle + period : cycle)
  return { offset: table[2 * lo]! * SECOND, end: (second + next - at) * SECOND }
}

// Every offset is less than a day. Project the neighboring UTC segments
// onto this wall day in UTC order. A gap has no projection. For folds,
// mark the earlier projection covered *before* testing the caller's cursor.
function* segments(day: number, zone?: number[]) {
  if (!zone) { yield { from: day, until: day + DAY, offset: 0 }; return }
  let start = day - DAY, covered = day
  while (start < day + 2 * DAY && covered < day + DAY) {
    const { offset, end } = segment(zone, start)
    const from = Math.max(covered, start + offset), until = Math.min(day + DAY, end + offset)
    if (until > from) yield { from, until, offset }
    covered = Math.max(covered, until)
    start = end
  }
}

function nextCron(plan: NonNullable<ReturnType<typeof cronPlan>>, timezone: string, now: number) {
  const zone = timezone === 'UTC' ? undefined : rules().zones[timezone]
  check(timezone === 'UTC' || zone, 'internal_error')
  const current = Math.floor(now / SECOND) * SECOND
  const wall = current + (zone ? segment(zone, current).offset : 0)
  const today = Math.floor(wall / DAY) * DAY
  // The eight-year leap-day gap across a non-leap century is valid. An
  // impossible date such as February 30 must still terminate promptly.
  for (let day = today; day <= today + 3660 * DAY; day += DAY) {
    const date = new Date(day)
    if (!plan.months.includes(date.getUTCMonth() + 1)) continue
    const dom = plan.days.includes(date.getUTCDate()), dow = plan.weekdays.includes(date.getUTCDay())
    if (plan.eitherDay ? !(dom || dow) : !(dom && dow)) continue
    for (const { from, until, offset } of segments(day, zone)) {
      const lower = Math.max(from, current + SECOND + offset)
      if (lower >= until) continue
      for (const hour of plan.hours) {
        const h = day + hour * HOUR
        if (h + HOUR <= lower) continue
        for (const minute of plan.minutes) {
          const m = h + minute * 60000
          if (m + 60000 <= lower) continue
          const second = plan.seconds.find(s => m + s * SECOND >= lower)
          if (second !== undefined && m + second * SECOND < until) return instant(m + second * SECOND - offset)
        }
      }
    }
  }
  throw new JobLoomError('invalid_argument')
}

/** Return the next strictly future UTC cursor. For intervals, anchor is the
 * observed scheduled instant; missed ticks coalesce without changing cadence. */
export function nextAfter(definition: ScheduleDef, anchor: number, now = anchor): number {
  const { calendar: def, plan } = prepare(definition)
  instant(now)
  if (plan) return nextCron(plan, def.timezone, now)
  const width = def.intervalSeconds! * 1000
  const ticks = Math.floor(Math.max(0, now - instant(anchor)) / width) + 1
  return instant(anchor + ticks * width)
}
