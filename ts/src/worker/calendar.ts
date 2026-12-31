import { JobLoomError } from './domain.js'
import type { ScheduleDef } from './domain.js'
import { check, instant, integer, optional, resource, text } from './validation.js'

const DAY = 86400000, HOUR = 3600000, SECOND = 1000

function field(input: string, min: number, max: number) {
  const values = new Set<number>()
  let wildcard = false
  for (const atom of input.split(',')) {
    const match = /^(\*|\d+)(?:-(\d+))?(?:\/(\d+))?$/.exec(atom)
    check(match && !(match[1] === '*' && match[2] !== undefined))
    const step = integer(Number(match[3] ?? 1))
    const lo = match[1] === '*' ? min : integer(Number(match[1]), min, max)
    const hi = match[2] !== undefined ? integer(Number(match[2]), lo, max) :
      (match[3] !== undefined || match[1] === '*' ? max : lo)
    if (match[1] === '*' && step === 1) wildcard = true
    for (let n = lo; n <= hi; n += step) values.add(n)
  }
  return { wildcard, values: [...values].sort((a, b) => a - b) }
}

function cron(expr: string) {
  check(typeof expr === 'string' && expr.length <= 4096 && !/[^0-9 ,*\/-]/.test(expr))
  const parts = expr.trim().split(/ +/)
  if (parts.length === 5) parts.unshift('0')
  check(parts.length === 6)
  return {
    seconds: field(parts[0]!, 0, 59).values, minutes: field(parts[1]!, 0, 59).values,
    hours: field(parts[2]!, 0, 23).values, days: field(parts[3]!, 1, 31),
    months: field(parts[4]!, 1, 12).values, weekdays: field(parts[5]!, 0, 6),
  }
}

function formatter(timezone: string): Intl.DateTimeFormat {
  check(/^[A-Za-z][\w.+/-]*$/.test(timezone) && timezone !== 'Local')
  try {
    return new Intl.DateTimeFormat('en-CA', {
      timeZone: timezone, year: 'numeric', month: 'numeric', day: 'numeric',
      hour: 'numeric', minute: 'numeric', second: 'numeric', hourCycle: 'h23',
    })
  } catch {
    throw new JobLoomError('invalid_argument')
  }
}

export function normalizeSchedule(def: ScheduleDef) {
  check(def && (def.cronExpr === undefined) !== (def.intervalSeconds === undefined))
  const id = resource(def.id), name = text(def.name ?? id)
  const timezone = text(def.timezone ?? 'UTC'), mode = def.mode ?? 'cas'
  const allowConcurrent = def.allowConcurrent ?? false
  check((mode === 'cas' || mode === 'leader') && typeof allowConcurrent === 'boolean')
  if (timezone !== 'UTC') formatter(timezone)
  if (def.cronExpr !== undefined) cron(def.cronExpr)
  else integer(def.intervalSeconds!)
  return {
    id, name, description: optional(def.description), timezone, mode, allowConcurrent,
    intervalSeconds: def.intervalSeconds, cronExpr: def.cronExpr,
  }
}

function zoneOffset(format: Intl.DateTimeFormat, utc: number): number {
  const p: Record<string, number> = {}
  for (const part of format.formatToParts(utc)) if (part.type !== 'literal') p[part.type] = Number(part.value)
  return Date.UTC(p.year!, p.month! - 1, p.day!, p.hour!, p.minute!, p.second!) - utc
}

// Project a synthetic local calendar day onto constant-offset UTC intervals.
// A gap has no interval. For folds, consume each wall reading only in its first
// interval, even if that real instant is already behind the caller's cursor.
function* segments(day: number, zone?: Intl.DateTimeFormat) {
  if (!zone) { yield { from: day, until: day + DAY, offset: 0 }; return }
  let start = day - DAY, covered = day, offset = zoneOffset(zone, start)
  const end = day + 2 * DAY
  while (start < end && covered < day + DAY) {
    let stop = start
    // Locate transitions at second precision; do not assume a one-hour shift.
    while (stop < end) {
      const sample = Math.min(stop + 6 * HOUR, end)
      if (zoneOffset(zone, sample) === offset) { stop = sample; continue }
      let hi = sample
      while (hi - stop > SECOND) {
        const mid = stop + Math.floor((hi - stop) / (2 * SECOND)) * SECOND
        if (zoneOffset(zone, mid) === offset) stop = mid
        else hi = mid
      }
      stop = hi
      break
    }
    const from = Math.max(covered, start + offset), until = Math.min(day + DAY, stop + offset)
    if (until > from) yield { from, until, offset }
    covered = Math.max(covered, until)
    start = stop
    offset = zoneOffset(zone, start)
  }
}

function nextCron(expr: string, timezone: string, now: number) {
  const plan = cron(expr)
  const zone = timezone === 'UTC' ? undefined : formatter(timezone)
  const current = Math.floor(now / SECOND) * SECOND
  const wall = current + (zone ? zoneOffset(zone, current) : 0)
  const today = Math.floor(wall / DAY) * DAY
  // The eight-year leap-day gap across a non-leap century is valid. An
  // impossible date such as February 30 must still terminate promptly.
  for (let day = today; day <= today + 3660 * DAY; day += DAY) {
    const date = new Date(day)
    if (!plan.months.includes(date.getUTCMonth() + 1)) continue
    const dom = plan.days.values.includes(date.getUTCDate()), dow = plan.weekdays.values.includes(date.getUTCDay())
    if (plan.days.wildcard || plan.weekdays.wildcard ? !(dom && dow) : !(dom || dow)) continue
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
  const def = normalizeSchedule(definition)
  instant(now)
  if (def.cronExpr !== undefined) return nextCron(def.cronExpr, def.timezone, now)
  const width = def.intervalSeconds! * 1000
  const ticks = Math.floor(Math.max(0, now - instant(anchor)) / width) + 1
  return instant(anchor + ticks * width)
}
