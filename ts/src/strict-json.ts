/** JSON.parse collapses duplicate names (including escaped spellings).
 * Compare surviving members with the original separators. Integer-only
 * profiles must also check the lexeme: 1e2 and 1.0 decode to integers. */
export function parseUniqueJson(raw: string, integersOnly = false): unknown {
  let fields = 0, separators = 0, quoted = false
  for (let i = 0; i < raw.length; i++) {
    const ch = raw[i]!
    if (quoted && ch === '\\') i++
    else if (ch === '"') quoted = !quoted
    else if (!quoted && ch === ':') separators++
    else if (!quoted && integersOnly && (ch === '.' || ch === 'e' || ch === 'E') &&
      /[0-9]/.test(raw[i - 1] ?? '')) throw new TypeError('Expected integer token')
  }
  const value: unknown = JSON.parse(raw, (_, item: unknown) => {
    if (item && typeof item === 'object' && !Array.isArray(item)) fields += Object.keys(item).length
    return item
  })
  if (fields !== separators) throw new TypeError('Duplicate JSON member')
  return value
}

/** Read a bounded strict Ops projection. Do not buffer arbitrary responses
 * or let replacement characters repair a malformed UTF-8 label. */
export async function readStepJson(response: Response): Promise<unknown> {
  const reader = response.body?.getReader()
  if (!reader) throw new TypeError('Missing JSON')
  const bytes = new Uint8Array(65536)
  let size = 0
  try {
    for (;;) {
      const part = await reader.read()
      if (part.done) break
      if (size + part.value.byteLength > bytes.length) {
        void reader.cancel().catch(() => {})
        throw new TypeError('Response too large')
      }
      bytes.set(part.value, size)
      size += part.value.byteLength
    }
    const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
    return parseUniqueJson(decoder.decode(bytes.subarray(0, size)), true)
  } finally { reader.releaseLock() }
}
