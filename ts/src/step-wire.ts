import { exact, name, time } from './dispatch-wire.js'
import { isOrdinal } from './ordinal.js'
import type { JobSteps } from './types.js'

// Shared by the browser projection and all server-side adapters.
export const MAX_STEPS = 32
export const MAX_STEP_BYTES = 4096
export const MAX_ARCHIVE_BYTES = 16384

/** Phase and reviewed step labels share the portable scalar grammar. */
export function validPhaseLabel(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= 128 &&
    !/^[\p{White_Space}]|[\p{White_Space}]$|[\p{Cc}\p{Cs}]/u.test(value) && [...value].length <= 64
}

const fields = ['ordinal', 'size_bytes', 'label', 'committed_attempt', 'committed_at', 'reused_attempt', 'reused_at']
const instant = (value: unknown) => typeof value === 'string' && time(value)
const closed = (row: object, keys: string[]) => exact(row, keys) && Object.keys(row).length === keys.length

/** Validate a closed, unpaged Ops timeline against the exact requested Job.
 * Attempt order uses decimal int64 strings, never wall-clock ordering. */
export function validJobSteps(value: unknown, id: string): value is JobSteps {
  const timeline = value as JobSteps
  if (!name(id) || id === '.' || id === '..' || /[\\/]/.test(id) ||
    !closed(timeline, ['job_id', 'present', 'steps']) || timeline.job_id !== id ||
    typeof timeline.present !== 'boolean' || !Array.isArray(timeline.steps) ||
    timeline.steps.length > (timeline.present ? MAX_STEPS : 0)) return false
  let bytes = 0
  for (const [index, row] of timeline.steps.entries()) {
    if (!closed(row, fields) || row.ordinal !== index + 1 ||
      !Number.isInteger(row.size_bytes) || row.size_bytes < 1 || row.size_bytes > MAX_STEP_BYTES ||
      (row.label !== null && !validPhaseLabel(row.label)) || !instant(row.committed_at) ||
      !isOrdinal(row.committed_attempt) || row.committed_attempt === '0') return false
    bytes += row.size_bytes
    if (row.reused_attempt === null) {
      if (row.reused_at !== null) return false
    } else if (!isOrdinal(row.reused_attempt) || BigInt(row.reused_attempt) <= BigInt(row.committed_attempt) ||
      !instant(row.reused_at)) return false
  }
  return bytes <= MAX_ARCHIVE_BYTES
}
