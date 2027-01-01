import { useInfiniteQuery, useQuery } from '@tanstack/react-query'
import {
  type DeadJobQuery,
  type DeadJobTarget,
  type DeadJobView,
  JobLoomApiError,
  type QueuePauseView,
} from 'jobloom'
import { type ComponentProps, useId, useState } from 'react'
import { useForm } from 'react-hook-form'
import { Input } from '@/components/ui/input'
import { useConsole } from './context'
import { permitted, publicErrorCode, type Service } from './data'
import type { Snapshot } from './domain'
import { useLocale } from './i18n'
import { pauseKey, previewKey } from './queries'
import { Button, ChangeButton, Empty, Issue, Link, Loading, Pill, usePager } from './ui'

function Field({ label, children, ...props }: ComponentProps<typeof Input> & { label: string }) {
  const id = useId()
  return (
    <label htmlFor={id}>
      {label}
      <Input id={id} variant="field" autoComplete="off" {...props} />
      {children}
    </label>
  )
}

function ReadError({ service, error, reload }: { service: Service; error: unknown; reload: () => void }) {
  const { t } = useLocale()
  if (error instanceof JobLoomApiError && error.status === 404)
    return (
      <div role="alert" className="inline-error">
        <strong>{service.id} · </strong>
        {t('governance.unsupported')}
        <Link onClick={reload}>{t('app.reload')}</Link>
      </div>
    )
  return <Issue error={error} name={service.id} retry={reload} />
}

function ServiceLabel({ s }: { s: Snapshot }) {
  const { open } = useConsole()
  return (
    <button
      type="button"
      className="inventory-name"
      onClick={() => open({ type: 'service', service: s.service })}
    >
      <b>{s.service.id}</b> · {s.title}
    </button>
  )
}

const validName = (value: string) => !!value.trim() && !/[\p{Cc}\p{Cs}]/u.test(value)
const inRange = (n: number, max: number) => Number.isInteger(n) && n >= 1 && n <= max

function Pauses({ s, queue }: { s: Snapshot; queue?: string }) {
  const { t, fmt } = useLocale()
  const { go } = useConsole()
  const { service } = s
  const [name, setName] = useState(queue ?? '')
  const [type, setType] = useState('')
  const [limit, setLimit] = useState('16')
  const source = { queue, limit: 50 }
  const q = useInfiniteQuery({
    queryKey: pauseKey(service, source),
    initialPageParam: undefined as string | undefined,
    queryFn: ({ signal, pageParam }) =>
      service.call(signal, 'listQueuePauses', { ...source, cursor: pageParam }),
    getNextPageParam: (last) => last.next_cursor,
  })
  if (q.isError) return <ReadError service={service} error={q.error} reload={() => void q.refetch()} />
  if (!q.isSuccess) return <Loading />

  // Keep earlier pages visible. Filtering a type locally would hide a queue-wide
  // pause; until the final page even a missing queue pause is inconclusive.
  const byQueue = new Map<string, QueuePauseView[]>()
  for (const page of q.data.pages) {
    for (const pause of page.pauses) {
      const rows = byQueue.get(pause.queue) ?? []
      rows.push(pause)
      byQueue.set(pause.queue, rows)
    }
  }
  const next = q.data.pages.at(-1)?.next_cursor
  const repeated = !!next && q.data.pageParams.includes(next)
  const control = permitted(service, 'pauseClaims')
  const canExpire = permitted(service, 'expireJobs')
  const scope = type ? { queue: name, job_type: type } : { queue: name }
  const already = byQueue.get(name)?.some((row) => row.job_type === scope.job_type)
  return (
    <section className="inventory governance" aria-label={service.id}>
      <div className="table-meta">
        <ServiceLabel s={s} />
        {!control && <small>{t('governance.noControl')}</small>}
      </div>
      {control && (
        <div className="scope-editor">
          <Field
            label={t('detail.queue')}
            list={`queues-${service.id}`}
            value={name}
            readOnly={!!queue}
            placeholder={t('governance.named')}
            onChange={(e) => setName(e.target.value)}
          >
            <datalist id={`queues-${service.id}`}>
              {s.queues?.map((row) => (
                <option value={row.queue} key={row.queue} />
              ))}
            </datalist>
          </Field>
          <Field
            label={t('governance.type')}
            value={type}
            placeholder={t('governance.whole')}
            onChange={(e) => setType(e.target.value)}
          />
          <ChangeButton
            primary
            disabled={!validName(name) || (!!type && !validName(type)) || already}
            change={{ action: 'pauseClaims', service, scope, source }}
          />
        </div>
      )}
      {next && (
        <div className="warning" role="status">
          <span>{t('governance.partial')}</span>
          {repeated ? (
            t('app.cursorLoop')
          ) : (
            <Button disabled={q.isFetching} onClick={() => void q.fetchNextPage()}>
              {t('governance.more')}
            </Button>
          )}
        </div>
      )}
      {!byQueue.size && !next && (
        <p className="meta">{t(queue ? 'governance.noneHere' : 'governance.none')}</p>
      )}
      {[...byQueue].map(([key, rows]) => {
        const whole = rows.some((row) => !row.job_type)
        const types = rows.length - Number(whole)
        return (
          <div key={key} className="queue-scopes">
            <div className="queue-heading">
              <code>{key}</code>
              <Link onClick={() => go('jobs', { queue: key }, service.id)}>{t('page.jobs')}</Link>
            </div>
            {rows.map((row) => (
              <div key={row.id} className="pause-row">
                <div>
                  {row.job_type ? (
                    <>
                      {t('detail.jobType')} · <code>{row.job_type}</code>
                    </>
                  ) : (
                    <b>{t('governance.whole')}</b>
                  )}
                  {row.job_type && whole && <small className="warn">{t('governance.alsoWhole')}</small>}
                  {!row.job_type && types > 0 && (
                    <small className="warn">{t('governance.alsoTypes', { size: types })}</small>
                  )}
                </div>
                <small title={row.paused_at}>{fmt.stamp(row.paused_at)}</small>
                <Pill status="paused" />
                {control && (
                  <ChangeButton
                    compact
                    change={{
                      action: 'resumeClaims',
                      service,
                      source,
                      scope: { queue: key, job_type: row.job_type },
                    }}
                  />
                )}
              </div>
            ))}
          </div>
        )
      })}
      {canExpire && (
        <div className="expiry-pass">
          <span>{t('governance.expiry')}</span>
          <Field
            label={t('governance.budget')}
            type="number"
            min={1}
            max={64}
            value={limit}
            onChange={(e) => setLimit(e.target.value)}
          />
          <ChangeButton
            disabled={!inRange(Number(limit), 64)}
            change={{ action: 'expireJobs', service, source, limit: Number(limit) }}
          />
        </div>
      )}
    </section>
  )
}

export function QueuePauses() {
  const {
    visible,
    route: { filters },
    go,
  } = useConsole()
  const { t } = useLocale()
  const [queue, setQueue] = useState(filters.queue ?? '')
  return (
    <>
      <form
        className="filters"
        aria-label={t('filter.conditions')}
        onSubmit={(e) => {
          e.preventDefault()
          go('queues', queue ? { queue } : {})
        }}
      >
        <Input
          autoComplete="off"
          variant="field"
          type="search"
          className="queue-filter"
          value={queue}
          aria-label={t('filter.queue')}
          placeholder={t('filter.queue')}
          onChange={(e) => setQueue(e.target.value)}
        />
        <Button icon="search" submit disabled={!!queue && !validName(queue)}>
          {t('filter.confirm')}
        </Button>
        <Button kind="ghost" onClick={() => go('queues')}>
          {t('app.clear')}
        </Button>
      </form>
      {visible.map((s) => (
        <Pauses key={s.service.id} s={s} queue={filters.queue} />
      ))}
    </>
  )
}

interface Selection {
  service: Service
  revision: number
  targets: readonly DeadJobTarget[]
}

function Deaths({
  s,
  filter,
  selected,
  select,
  dirty,
}: {
  s: Snapshot
  filter: DeadJobQuery
  selected?: Selection
  select: (value?: Selection) => void
  dirty: boolean
}) {
  const { t, fmt } = useLocale()
  const { revision, open } = useConsole()
  const { service } = s
  const { cursor, controls } = usePager(() => select())
  const [rate, setRate] = useState('10')
  const source = { ...filter, cursor }
  const q = useQuery({
    queryKey: previewKey(service, source),
    queryFn: ({ signal }) => service.call(signal, 'previewDeadJobs', source),
  })
  const other = selected && selected.service !== service
  const targets = other ? [] : (selected?.targets ?? [])
  const allowed = permitted(service, 'replayDeadJobs')
  const disabled =
    !!other ||
    !allowed ||
    dirty ||
    !q.isSuccess ||
    q.isFetching ||
    !s.queues ||
    !!s.error ||
    !!s.health?.degraded
  const rows = q.isSuccess ? q.data.jobs : []
  // Selection is a list of proofs, not a set of IDs to resolve on submit.
  const active = (job: DeadJobView) =>
    targets.some((p) => p.id === job.id && p.fencing_token === job.fencing_token)
  const stale = q.isSuccess && rows.filter(active).length !== targets.length
  function update(next: readonly DeadJobTarget[]) {
    select(
      next.length
        ? { service, revision, targets: next.map(({ id, fencing_token }) => ({ id, fencing_token })) }
        : undefined,
    )
  }

  return (
    <section className="inventory" aria-label={service.id}>
      <div className="table-meta">
        <ServiceLabel s={s} />
        {q.isSuccess && (
          <div className="selection">
            <small>{t('app.count', { size: fmt.number(rows.length) })}</small>
            {allowed ? (
              <Button
                kind="ghost compact"
                disabled={disabled || stale || targets.length === rows.length}
                title={other ? t('filter.restricted') : undefined}
                onClick={() => update([...targets, ...rows.filter((row) => !active(row))])}
              >
                {t('filter.selectPage')}
              </Button>
            ) : (
              <small>{t('governance.noReplay')}</small>
            )}
          </div>
        )}
      </div>
      {!!targets.length && (
        <div className="selection picked">
          <span>{t('filter.selection', { size: fmt.number(targets.length) })}</span>
          <Field
            label={t('governance.rate')}
            type="number"
            value={rate}
            min={1}
            max={100}
            onChange={(e) => setRate(e.target.value)}
          />
          <Button kind="ghost" onClick={() => select()}>
            {t('filter.clearSelection')}
          </Button>
          <ChangeButton
            primary
            disabled={disabled || stale || !inRange(Number(rate), 100)}
            change={{ action: 'replayDeadJobs', service, source, targets, rate: Number(rate) }}
          />
        </div>
      )}
      {stale && (
        <p className="warn" role="status">
          {t('governance.stale')}
        </p>
      )}
      {q.isError ? (
        <ReadError service={service} error={q.error} reload={() => void q.refetch()} />
      ) : !q.isSuccess ? (
        <Loading />
      ) : !rows.length ? (
        <Empty title={t('filter.noDead')} />
      ) : (
        <div className="listing">
          <div className="death-row head-row">
            <span />
            <span>{t('table.type')}</span>
            <span>{t('detail.queue')}</span>
            <span>{t('table.error')}</span>
            <span>{t('table.finished')}</span>
          </div>
          {rows.map((row) => {
            const checked = active(row)
            return (
              <div key={row.id} className={`death-row${checked ? ' selected' : ''}`}>
                <label className="pick" title={other ? t('filter.restricted') : undefined}>
                  <input
                    type="checkbox"
                    aria-label={t('filter.select', { id: `${service.id} · ${row.id}` })}
                    checked={checked}
                    disabled={disabled || stale}
                    onChange={() =>
                      update(checked ? targets.filter((p) => p.id !== row.id) : [...targets, row])
                    }
                  />
                </label>
                <button
                  type="button"
                  className="identity"
                  title={t('detail.attempts')}
                  onClick={() => open({ type: 'history', service, item: row })}
                >
                  <span className="mono">{row.job_type}</span>
                  <small>{row.id}</small>
                </button>
                <code>{row.queue}</code>
                <code className="negative">{row.last_error_code ?? '—'}</code>
                <time dateTime={row.finished_at} title={row.finished_at}>
                  {fmt.stamp(row.finished_at)}
                </time>
              </div>
            )
          })}
        </div>
      )}
      {controls(q.isSuccess ? q.data.next_cursor : undefined)}
    </section>
  )
}

type PreviewForm = {
  queue: string
  job_type: string
  error_code: string
  finished_from: string
  finished_before: string
  limit: number
}

// UTC inputs make the half-open window unambiguous across local DST folds.
function previewFilter(draft: PreviewForm): DeadJobQuery | undefined {
  const query: DeadJobQuery = { limit: draft.limit }
  if (!inRange(draft.limit, 100)) return
  for (const key of ['queue', 'job_type', 'error_code'] as const) {
    const value = draft[key]
    if (!value) continue
    if (!validName(value) || (key === 'error_code' && !publicErrorCode.test(value))) return
    query[key] = value
  }
  for (const key of ['finished_from', 'finished_before'] as const) {
    if (!draft[key]) continue
    const ms = Date.parse(`${draft[key]}Z`)
    if (!Number.isFinite(ms) || ms < 0 || ms > 99_999_999_999_999) return
    query[key] = new Date(ms).toISOString()
  }
  if (query.finished_from && query.finished_before && query.finished_from >= query.finished_before) return
  return query
}

export function DeadLetters() {
  const { t } = useLocale()
  const {
    visible,
    go,
    route: { filters },
    revision,
  } = useConsole()
  const [selected, select] = useState<Selection>()
  const [invalid, setInvalid] = useState(false)
  const { queue, job_type, error_code, finished_from, finished_before, limit = 50 } = filters
  const filter = { queue, job_type, error_code, finished_from, finished_before, limit }
  const {
    register,
    handleSubmit,
    formState: { isDirty },
  } = useForm<PreviewForm>({
    defaultValues: {
      queue: queue ?? '',
      job_type: job_type ?? '',
      error_code: error_code ?? '',
      finished_from: finished_from?.slice(0, -1) ?? '',
      finished_before: finished_before?.slice(0, -1) ?? '',
      limit,
    },
  })
  return (
    <>
      <form
        className="preview-form"
        aria-label={t('filter.conditions')}
        autoComplete="off"
        onChange={() => {
          select(undefined)
          setInvalid(false)
        }}
        onSubmit={handleSubmit((draft) => {
          const next = previewFilter(draft)
          if (next) go('dlq', next)
          else setInvalid(true)
        })}
      >
        <Field
          label={t('detail.queue')}
          type="search"
          placeholder={t('filter.queue')}
          {...register('queue')}
        />
        <Field
          label={t('detail.jobType')}
          type="search"
          placeholder={t('filter.types')}
          {...register('job_type')}
        />
        <Field
          label={t('table.error')}
          type="search"
          placeholder={t('governance.code')}
          {...register('error_code')}
        />
        <Field label={t('governance.from')} type="datetime-local" step="1" {...register('finished_from')} />
        <Field
          label={t('governance.before')}
          type="datetime-local"
          step="1"
          {...register('finished_before')}
        />
        <Field
          label={t('governance.limit')}
          type="number"
          min={1}
          max={100}
          required
          {...register('limit', { valueAsNumber: true })}
        />
        <div className="actions">
          <Button submit icon="search">
            {t('governance.preview')}
          </Button>
          <Button kind="ghost" onClick={() => go('dlq')}>
            {t('app.clear')}
          </Button>
        </div>
      </form>
      {invalid && (
        <div className="inline-error" role="alert">
          {t('governance.invalid')}
        </div>
      )}
      {isDirty && !invalid && (
        <p className="warn" role="status">
          {t('governance.apply')}
        </p>
      )}
      <div className="links-row preview-note">
        <small>{t('governance.standalone')}</small>
        <Link onClick={() => go('jobs', { status: 'dead', queue, job_type })}>
          {t('governance.allDead')}
        </Link>
      </div>
      {visible.map((s) => (
        <Deaths
          s={s}
          key={s.service.id}
          filter={filter}
          selected={selected?.revision === revision ? selected : undefined}
          select={select}
          dirty={isDirty || invalid}
        />
      ))}
    </>
  )
}
