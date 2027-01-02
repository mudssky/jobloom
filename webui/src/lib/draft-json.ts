// Stringify would turn an overflow into null (a deletion in a merge patch).
export function validDraftNumber(value: number) {
  return Number.isFinite(value) && (!Number.isInteger(value) || Number.isSafeInteger(value))
}

/** Check draft values before formatting, changing modes or sending a write. */
export function parseDraftJson(source: string, check?: (key: string, item: unknown) => void): unknown {
  let fields = 0
  const parsed: unknown = JSON.parse(source, (key, item: unknown) => {
    if (typeof item === 'number' && !validDraftNumber(item)) {
      throw new RangeError('Invalid JSON number')
    }
    if (item && typeof item === 'object' && !Array.isArray(item)) fields += Object.keys(item).length
    check?.(key, item)
    return item
  })
  // A duplicate, including an escaped spelling, disappears during JSON.parse.
  // Count the original member separators outside quoted strings.
  const separators = source.replace(/"(?:[^"\\]|\\.)*"/g, '').split(':').length - 1
  if (fields !== separators) throw new TypeError('Duplicate JSON member')
  return parsed
}

export function parseDraftObject(
  source: string,
  check?: (key: string, item: unknown) => void,
): Record<string, unknown> | null {
  try {
    const parsed = parseDraftJson(source, check)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : null
  } catch {
    return null
  }
}
