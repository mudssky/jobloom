import { isOrdinal } from '../ordinal.js'
import { MAX_ARCHIVE_BYTES, MAX_STEP_BYTES, MAX_STEPS } from '../step-wire.js'
import { parseUniqueJson } from '../strict-json.js'
import { JobLoomError } from './domain.js'
import type { JobOwner, JsonValue } from './domain.js'
import { check, json, phaseLabel, resource, text } from './validation.js'

/** Bounded metadata about an immutable result. Attempt numbers are exact
 * lifetime ordinals; timestamps are Unix milliseconds, not ordering keys. */
export interface JobStep {
  ordinal: number
  label?: string
  sizeBytes: number
  committedAttempt: string
  committedAt: number
  reusedAttempt?: string
  reusedAt?: number
}

/** A single consistent, unpaged snapshot. Never contains a key or output. */
export interface JobSteps {
  jobId: string
  present: boolean
  steps: JobStep[]
}

/** Optional inspection capability. It does not grant access to results. */
export interface StepReader {
  /** Read steps in commit order; a missing Job has present=false and no rows. */
  listJobSteps(jobId: string): Promise<JobSteps>
}

/** Trusted owner operations. Both must use the same authoritative Job lease.
 * A load may update the latest reuse receipt, so it too requires write access. */
export interface StepStore {
  /** Return exact stored JSON text, or undefined on an authenticated miss. */
  loadStep(owner: JobOwner, key: string): Promise<string | undefined>
  /** Store the exact UTF-8 result once. Only identical bytes and label are idempotent. */
  commitStep(owner: JobOwner, key: string, resultJson: string, label?: string): Promise<void>
}

/** A public display label is optional, independent of the private versioned key. */
export interface StepOptions { label?: string }

export function stepIdentity(key: string, label?: string) {
  check(typeof key === 'string' && /^[A-Za-z][A-Za-z0-9_.-]{0,47}@v[1-9][0-9]{0,8}$/.test(key))
  if (label !== undefined) check(phaseLabel(label) !== key)
}

export function stepOwner(owner: JobOwner) {
  check(owner)
  const { jobId, attemptId, fencingToken } = owner
  check(isOrdinal(fencingToken))
  return { jobId: resource(jobId), attemptId: text(attemptId), fencingToken }
}

const MAX_DEPTH = 16
const encoder = new TextEncoder()
const validString = (value: string) => !/\p{Cs}/u.test(value)

function portable(value: JsonValue, depth: number): boolean {
  if (depth > MAX_DEPTH) return false
  if (value === null || typeof value === 'boolean') return true
  if (typeof value === 'number') return Number.isSafeInteger(value)
  if (typeof value === 'string') return validString(value)
  return Object.entries(value).every(([name, child]) => validString(name) && portable(child, depth + 1))
}

/** Check a private archive without re-encoding it: whitespace and escapes
 * count toward capacity and are part of the idempotency comparison. */
export function stepValue(raw: string, stored = false) {
  try {
    check(typeof raw === 'string' && raw.length <= MAX_STEP_BYTES && validString(raw))
    const sizeBytes = encoder.encode(raw).length
    check(sizeBytes <= MAX_STEP_BYTES)
    const value = parseUniqueJson(raw, true) as JsonValue
    check(portable(value, 0))
    return { value, sizeBytes }
  } catch {
    throw new JobLoomError(stored ? 'invalid_state_transition' : 'invalid_argument')
  }
}

/** Reject accessors, toJSON and non-JSON values before serialization could
 * silently discard or coerce them. Return the detached wire value on success. */
export function stepOutput(value: JsonValue) {
  const raw = JSON.stringify(json(value, MAX_DEPTH, MAX_STEP_BYTES))
  return { raw, value: stepValue(raw).value }
}

export function stepCapacity(count: number, used: number, bytes: number) {
  check(Number.isSafeInteger(count) && count >= 0 && count < MAX_STEPS &&
    Number.isSafeInteger(used) && used >= 0 && used + bytes <= MAX_ARCHIVE_BYTES, 'invalid_state_transition')
  return count + 1
}

/** A retry number is a decimal int64, not the resettable Job retry count. */
export function recordReuse(attempt: string, previous: string) {
  check(isOrdinal(previous) && previous !== '0' && isOrdinal(attempt) &&
    BigInt(attempt) >= BigInt(previous), 'invalid_state_transition')
  return attempt !== previous
}
