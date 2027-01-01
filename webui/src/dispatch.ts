import {
  type DeclareScheduleRequest,
  type DispatchScheduleRequest,
  JobLoomApiError,
  normalizeTimezone,
  type ScheduleDelivery,
  validDispatchInputShape,
} from 'jobloom'
import type { Service } from './data'
import type { Snapshot } from './domain'

/** Only a missing inventory means a legacy host. A denied or malformed
 * projection must never unlock the callback path for an Enqueue target. */
export async function scheduleInventory(service: Service, signal: AbortSignal, known = false) {
  try {
    const { definitions } = await service.call(signal, 'listScheduleDefinitions')
    return {
      supported: true,
      rows: definitions.flatMap((definition) =>
        definition.schedule ? [{ item: definition.schedule, definition }] : [],
      ),
    }
  } catch (error) {
    if (known || !(error instanceof JobLoomApiError && error.status === 404)) throw error
    const { schedules } = await service.call(signal, 'listSchedules')
    return { supported: false, rows: schedules.map((item) => ({ item, definition: undefined })) }
  }
}

export function canDispatch(snapshot: Snapshot | undefined) {
  return (
    globalThis.navigator?.onLine !== false &&
    !!snapshot?.health &&
    !snapshot.health.degraded &&
    !snapshot.error &&
    !!snapshot.queues &&
    snapshot.service.permissions.includes('ops:dispatch')
  )
}

function validText(s: string) {
  return !!s.trim() && !/[\p{Cc}\p{Cs}]/u.test(s)
}

export function validId(id: string) {
  return validText(id) && id !== '.' && id !== '..' && !/[\\/]/.test(id)
}

export function newIntent() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) =>
    b.toString(16).padStart(2, '0'),
  ).join('')
}

export function findReceipt(rows: ScheduleDelivery[], request: DispatchScheduleRequest) {
  return rows.find(
    (row) =>
      row.schedule_id === request.id &&
      row.revision === request.expected_revision &&
      row.trigger_source === 'manual' &&
      row.id === `srun_${request.request_id}`,
  )
}

const reserved =
  /^(?:command|exec|executable|script|shell|url|endpoint|destination|jobid|lease|leaseid|leasems|dedupkey|concurrencykey|resourcekey|businesskey|submissionid|credentials)$/i
const privateField =
  /(?:^|_)(?:password|passwd|pwd|secret(?:key)?|token|cookies?|api_?key|access_?key|private_?key|credentials?|authorization|bearer|dsn|passphrase|auth_header|session_(?:id|key)|connection_string)(?:_|$)/i
const invalidText = (s: string) => s.includes('\0') || /\p{Cs}/u.test(s)
const bytes = (s: string) => new TextEncoder().encode(s).length

/** Reject unsafe drafts locally without quoting any input in errors. Host
 * policy is still authoritative, even for an empty object. */
export function approvedInput(raw: string): DeclareScheduleRequest['input'] | null {
  if (bytes(raw) > 16384) return null
  try {
    let fields = 0
    const value = JSON.parse(raw, (key, item: unknown) => {
      const tokens = key
        .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
        .replace(/([A-Z])([A-Z][a-z])/g, '$1_$2')
        .replace(/[_ .:/-]+/g, '_')
      if (
        reserved.test(key.replace(/[-_]/g, '')) ||
        privateField.test(tokens) ||
        invalidText(key) ||
        (typeof item === 'string' &&
          (invalidText(item) ||
            /:\/\/|^\s*bearer[ \t]|-----begin [^\r\n]*private key-----/iu.test(item))) ||
        (typeof item === 'number' &&
          (!Number.isFinite(item) || (Number.isInteger(item) && !Number.isSafeInteger(item))))
      ) {
        throw new Error()
      }
      if (item && typeof item === 'object' && !Array.isArray(item)) fields += Object.keys(item).length
      return item
    })
    // JSON.parse collapses duplicate (even escaped) names. Compare object
    // members with the original separators outside quoted strings.
    const separators = raw.replace(/"(?:[^"\\]|\\.)*"/g, '').split(':').length - 1
    if (!validDispatchInputShape(value) || fields !== separators || bytes(JSON.stringify(value)) > 16384)
      return null
    return value
  } catch {
    return null
  }
}

export function declaration(data: FormData, id: string, revision: number) {
  const read = (key: string) => String(data.get(key) ?? '')
  const input = approvedInput(read('input'))
  if (!input) return 'dispatch.badInput'
  const mode = read('mode')
  const interval = read('interval_seconds')
  const cron = read('cron_expr')
  const timezone = normalizeTimezone(read('timezone'))
  if (
    !validId(id) ||
    !timezone ||
    !['name', 'queue', 'job_type'].every((k) => validText(read(k))) ||
    (mode !== 'cas' && mode !== 'leader') ||
    !!interval === !!cron ||
    (interval && (!/^[1-9]\d*$/.test(interval) || Number(interval) > 2147483647)) ||
    (cron && !/^[\d*/,-]+(?: +[\d*/,-]+){4,5}$/.test(cron))
  )
    return 'dispatch.badFields'
  const request: DeclareScheduleRequest = {
    id,
    expected_revision: revision,
    name: read('name'),
    queue: read('queue'),
    job_type: read('job_type'),
    timezone,
    mode,
    input,
    ...(cron ? { cron_expr: cron } : { interval_seconds: Number(interval) }),
  }
  return bytes(JSON.stringify(request)) <= 65536 ? request : 'dispatch.badFields'
}
