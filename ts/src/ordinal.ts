export const TOKEN_MAX = 9223372036854775807n

/** Canonical nonnegative int64 text. Check the length and syntax before
 * parsing, and leave any stricter nonzero requirement to the caller. */
export function isOrdinal(value: unknown): value is string {
  return typeof value === 'string' && /^(0|[1-9]\d{0,18})$/.test(value) && BigInt(value) <= TOKEN_MAX
}
