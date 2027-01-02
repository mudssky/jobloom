// Shared by the browser and Worker. No database, Node or timezone imports.
function field(input: string, min: number, max: number, day = false) {
  const values = new Set<number>()
  for (const atom of input.split(',')) {
    const match = /^(\*|\d+)(?:-(\d+))?(?:\/(\d+))?$/.exec(atom)
    if (!match) return
    const [, start, end, stride] = match
    const step = Number(stride ?? 1)
    if (step < 1 || step > max - min + 1) return
    if (start === '*') {
      if (atom !== input || end !== undefined || (day && stride !== undefined && step === 1)) return
    } else if (stride !== undefined && end === undefined) return
    const lo = start === '*' ? min : Number(start)
    const hi = start === '*' ? max : Number(end ?? start)
    if (lo < min || hi > max || lo > hi) return
    for (let n = lo; n <= hi; n += step) values.add(n)
  }
  return [...values].sort((a, b) => a - b)
}

/** Parse JobLoom's numeric subset. Only a bare star is an unrestricted day. */
export function cronPlan(expr: string) {
  if (typeof expr !== 'string' || expr.length > 4096 || /[^0-9 ,*\/-]/.test(expr)) return
  const parts = expr.trim().split(/ +/)
  if (parts.length === 5) parts.unshift('0')
  if (parts.length !== 6) return
  const seconds = field(parts[0]!, 0, 59)
  const minutes = field(parts[1]!, 0, 59)
  const hours = field(parts[2]!, 0, 23)
  const days = field(parts[3]!, 1, 31, true)
  const months = field(parts[4]!, 1, 12)
  const weekdays = field(parts[5]!, 0, 6, true)
  if (!seconds || !minutes || !hours || !days || !months || !weekdays) return
  return { seconds, minutes, hours, days, months, weekdays, eitherDay: parts[3] !== '*' && parts[5] !== '*' }
}

/** Check portable Cron syntax only; a valid date pattern may have no future occurrence. */
export function validCronExpression(expr: string): boolean {
  return cronPlan(expr) !== undefined
}
