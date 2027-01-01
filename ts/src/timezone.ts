import names from '../contracts/timezone-names.json' with { type: 'json' }

const canonical: Readonly<Record<string, string>> = names

/** Resolve an entire ASCII IANA name or listed alias using the SDK's pinned
 * catalog. Unknown names, abbreviations and surrounding whitespace do not
 * match. Only callers that omit a schedule's timezone get the UTC default. */
export function normalizeTimezone(value: string): string | undefined {
  if (typeof value !== 'string' || /[^\x00-\x7f]/.test(value)) return undefined
  const key = value.toLowerCase()
  return Object.hasOwn(canonical, key) ? canonical[key] : undefined
}

/** Distinct canonical names, in ASCII order. No OS, ICU or calendar rules
 * are loaded by the browser entrypoint. */
export const scheduleTimezones: readonly string[] = Object.freeze([...new Set(Object.values(canonical))].sort())

/** Project aliases without changing old storage. Unknown spellings must
 * stay visible to operators; they cannot be used to compute a cursor. */
export function calendarView<T extends { timezone: string }>(row: T): T {
  const timezone = normalizeTimezone(row.timezone)
  return timezone && timezone !== row.timezone ? { ...row, timezone } : row
}
