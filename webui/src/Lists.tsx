import { useQuery } from '@tanstack/react-query'
import type { JobView, RunView, ScheduleView, WorkerView } from 'jobloom'
import { type ReactNode, useState } from 'react'
import { useForm } from 'react-hook-form'
import { Input } from '@/components/ui/input'
import { useConsole } from './context'
import { permitted, type Service } from './data'
import {
  type Filters,
  lag,
  matches,
  type Page,
  runStats,
  type Snapshot,
  type Status,
  scheduleState,
} from './domain'
import { type Key, useLocale } from './i18n'
import { Icon } from './icons'
import { Warnings } from './Overview'
import {
  Button,
  ChangeButton,
  Empty,
  Identity,
  Issue,
  Loading,
  Mini,
  Pill,
  Progress,
  Select,
  Title,
  usePager,
} from './ui'

const size = 20
const states = {
  schedules: ['active', 'paused', 'running', 'disabled'],
  runs: ['pending', 'running', 'completed', 'failed', 'partial_failed', 'cancelled'],
  jobs: ['pending', 'running', 'retry_wait', 'completed', 'dead', 'cancelled'],
  workers: ['online', 'draining', 'offline'],
} as const satisfies Record<string, readonly Status[]>

type Inventory = Exclude<Page, 'overview' | 'configs'>

function FilterBar({ page }: { page: Inventory }) {
  const {
    visible,
    go,
    route: { filters },
  } = useConsole()
  const { t } = useLocale()
  const jobs = page === 'jobs' || page === 'dlq'
  const status = jobs
    ? 'status'
    : page === 'runs'
      ? 'lifecycle'
      : page === 'workers'
        ? 'worker'
        : 'schedule'
  const queues = new Set(visible.flatMap((s) => s.queues?.map((q) => q.queue) ?? []))
  const { register, handleSubmit, getValues } = useForm<Filters>({ defaultValues: filters })
  const apply = (draft: Filters) => {
    // The inputs are exact matches. Empty means omitted, not a filter for
    // the empty string; never send a client-side schedule filter to Ops.
    const next = Object.fromEntries(Object.entries(draft).filter(([, v]) => !!v))
    go(page, next)
  }
  const field = (key: 'queue' | 'search' | 'job_type' | 'run_id', label: Key) => (
    <label className="local-search" htmlFor={key}>
      {key === 'search' && <Icon name="search" size={16} />}
      <Input
        id={key}
        type="search"
        aria-label={t(label)}
        placeholder={t(label)}
        autoComplete="off"
        list={key === 'queue' ? 'queueNames' : undefined}
        {...register(key)}
      />
    </label>
  )
  return (
    <form className="filters" aria-label={t('filter.conditions')} onSubmit={handleSubmit(apply)}>
      {page === 'schedules' && field('search', 'filter.schedule')}
      {page !== 'dlq' && (
        <Select
          label={t('filter.state')}
          value={filters[status] ?? ''}
          options={[
            ['', t('filter.state')],
            ...states[page].map((value) => [value, t(`status.${value}`)] as const),
          ]}
          onChange={(value) => apply({ ...getValues(), [status]: value })}
        />
      )}
      {(jobs || page === 'workers') && (
        <>
          {field('queue', 'filter.queue')}
          <datalist id="queueNames">
            {[...queues].map((q) => (
              <option key={q} value={q} />
            ))}
          </datalist>
          {field('job_type', 'filter.types')}
          {jobs && field('run_id', 'filter.run')}
        </>
      )}
      {page !== 'runs' && (
        <Button icon="search" submit>
          {t('filter.confirm')}
        </Button>
      )}
      {(Object.keys(filters).length > 0 || page !== 'runs') && (
        <Button kind="ghost" onClick={() => go(page)}>
          {t('app.clear')}
        </Button>
      )}
    </form>
  )
}

function Head({ columns, kind }: { columns: (Key | null)[]; kind: string }) {
  const { t } = useLocale()
  return (
    <div className={`data-row head-row ${kind}`}>
      {columns.map((key) => (
        <span key={key ?? 'select'}>{key ? t(key) : ''}</span>
      ))}
    </div>
  )
}

function Group({
  snapshot,
  count,
  children,
  actions,
}: {
  snapshot: Snapshot
  count: number
  children: ReactNode
  actions?: ReactNode
}) {
  const { t, fmt } = useLocale()
  const { route, open } = useConsole()
  return (
    <section className="inventory" aria-label={snapshot.service.id}>
      <div className="table-meta">
        <button
          type="button"
          title={snapshot.title}
          className="inventory-name"
          onClick={() => open({ type: 'service', service: snapshot.service })}
        >
          <b>{snapshot.service.id}</b> · {t('app.count', { size: fmt.number(count) })}
        </button>
        {actions}
      </div>
      {count ? (
        <div className="listing">{children}</div>
      ) : (
        <Empty
          title={t(
            Object.keys(route.filters).length
              ? 'filter.empty'
              : route.page === 'dlq'
                ? 'filter.noDead'
                : 'app.noData',
          )}
        />
      )}
    </section>
  )
}

function ScheduleRow({ item, s }: { item: ScheduleView; s: Snapshot }) {
  const { t, fmt } = useLocale()
  const { open } = useConsole()
  const target = { kind: 'schedule', service: s.service, item } as const
  const delay = lag(item, s.at)
  return (
    <div className="data-row sched-row" data-open={item.id}>
      <Identity title={item.name} sub={`${s.title} · ${item.id}`} target={target} />
      <div className="cadence">
        <code>
          {item.cron_expr ?? t('table.every', { time: fmt.duration((item.interval_seconds ?? 0) * 1000) })}
        </code>
        <small>{item.timezone}</small>
      </div>
      <div className="tick-time">
        <span className="mobile-label">{t('table.last')} </span>
        {fmt.stamp(item.last_run_at)}
      </div>
      <div className={`tick-time ${delay ? 'warn' : ''}`}>
        <span className="mobile-label">{t('table.due')} </span>
        {!item.paused && item.enabled ? fmt.stamp(item.next_run_at) : '—'}
        {!!delay && <small>{t('table.delay', { time: fmt.duration(delay) })}</small>}
      </div>
      <span className={`failures ${item.consecutive_failures ? 'negative' : ''}`}>
        <span className="mobile-label">{t('table.streak')} </span>
        {fmt.number(item.consecutive_failures)}
      </span>
      <Pill status={scheduleState(item)} />
      <div className="table-actions">
        {item.enabled && <ChangeButton change={{ target, action: 'triggerScheduleNow' }} compact />}
        <Mini
          icon="history"
          title={`${t('detail.recent')} · ${item.id}`}
          onClick={() => open({ type: 'detail', target })}
        />
      </div>
    </div>
  )
}

function Schedules({ s }: { s: Snapshot }) {
  const {
    route: { filters },
  } = useConsole()
  const q = useQuery({
    queryKey: [s.service.id, 'schedules'],
    queryFn: ({ signal }) => s.service.call(signal, 'listSchedules'),
  })
  if (q.isError) return <Issue error={q.error} name={s.service.id} retry={() => void q.refetch()} />
  if (!q.isSuccess) return <Loading />
  const rows = q.data.schedules.filter(
    (item) =>
      (!filters.schedule || filters.schedule === scheduleState(item)) &&
      matches(filters.search ?? '', item.id, item.name),
  )
  return (
    <Group snapshot={s} count={rows.length}>
      <Head
        kind="sched-row"
        columns={[
          'table.schedule',
          'table.rule',
          'table.previous',
          'table.next',
          'table.streak',
          'table.state',
          'table.action',
        ]}
      />
      {rows.map((item) => (
        <ScheduleRow key={item.id} s={s} item={item} />
      ))}
    </Group>
  )
}

function RunRow({ s, item }: { s: Snapshot; item: RunView }) {
  const { t, fmt } = useLocale()
  const { open } = useConsole()
  const target = { kind: 'run', service: s.service, item } as const
  const { rate, eta, finished, display } = runStats(item, s.at)
  const action = finished
    ? item.failed_items
      ? 'rerunFailed'
      : 'cloneRun'
    : item.control_status === 'paused'
      ? 'resumeRun'
      : 'pauseRun'
  return (
    <div className="data-row batch-row" data-open={item.id}>
      <Identity title={item.task_type} sub={`${s.title} · ${item.id}`} target={target} />
      <Progress row={item} />
      <span className={`failures ${item.failed_items ? 'negative' : ''}`}>
        <span className="mobile-label">{t('table.failed')} </span>
        {fmt.number(item.failed_items)}
      </span>
      <div className="rate">
        <span className="mobile-label">{t('table.rate')} </span>
        {rate ? t('table.perMinute', { value: fmt.decimal(rate) }) : '—'}
      </div>
      <div className="eta">
        <span className="mobile-label">{t('table.eta')} </span>
        {eta ? t('table.estimate', { time: fmt.minutes(eta) }) : '—'}
      </div>
      <Pill status={display} />
      <div className="table-actions">
        <ChangeButton compact change={{ target, action }} />
        <Mini
          icon="right"
          title={`${t('detail.run')} · ${item.id}`}
          onClick={() => open({ type: 'detail', target })}
        />
      </div>
    </div>
  )
}
function Runs({ s }: { s: Snapshot }) {
  const {
    route: { filters },
  } = useConsole()
  const { cursor, controls } = usePager()
  const params = { limit: size, status: filters.lifecycle, cursor }
  const q = useQuery({
    queryKey: [s.service.id, 'runs', params],
    queryFn: ({ signal }) => s.service.call(signal, 'listRuns', params),
  })
  return (
    <>
      {q.isError ? (
        <Issue error={q.error} name={s.service.id} retry={() => void q.refetch()} />
      ) : !q.isSuccess ? (
        <Loading />
      ) : (
        <Group snapshot={s} count={q.data.runs.length}>
          <Head
            kind="batch-row"
            columns={[
              'table.run',
              'table.progress',
              'table.failed',
              'table.rate',
              'table.eta',
              'table.state',
              'table.action',
            ]}
          />
          {q.data.runs.map((item) => (
            <RunRow s={s} key={item.id} item={item} />
          ))}
        </Group>
      )}
      {controls(q.isSuccess ? q.data.next_cursor : undefined)}
    </>
  )
}

interface Selection {
  service: Service
  ids: readonly string[]
}
interface PickState {
  selected?: Selection
  select: (selection?: Selection) => void
}

function JobRow({
  s,
  item,
  pick,
}: {
  s: Snapshot
  item: JobView
  pick?: { selected: boolean; disabled: boolean; reason?: string; toggle: () => void }
}) {
  const { t, fmt } = useLocale()
  const { open } = useConsole()
  const target = { kind: 'job', item, service: s.service } as const
  const action =
    item.status === 'dead'
      ? 'retryJob'
      : item.status === 'cancelled' || item.status === 'completed'
        ? null
        : 'cancelJob'
  return (
    <div
      className={`data-row job-row ${pick ? 'with-box' : ''} ${pick?.selected ? 'selected' : ''}`}
      data-open={item.id}
    >
      {pick && (
        <label className="pick" title={pick.reason}>
          <input
            type="checkbox"
            aria-label={t('filter.select', { id: `${s.service.id} · ${item.id}` })}
            checked={pick.selected}
            disabled={pick.disabled}
            onChange={pick.toggle}
          />
        </label>
      )}
      <Identity title={item.job_type} mono sub={`${s.title} · ${item.id}`} target={target} />
      <div className="queue-cell">
        <code>{item.queue}</code>
        <small>{item.run_id ?? t('table.independent')}</small>
      </div>
      <code className="task-phase">
        {(pick ? item.last_error_code : (item.phase ?? item.last_error_code)) ?? '—'}
      </code>
      <span className="tries">
        {fmt.number(item.attempts)} / {fmt.number(item.max_attempts)}{' '}
        <small className="mobile-label">{t('table.attempt')}</small>
      </span>
      <div className="time-col">{fmt.stamp(pick ? item.finished_at : item.created_at)}</div>
      <Pill status={item.status} />
      <div className="table-actions">
        {action && <ChangeButton change={{ target, action }} compact />}
        <Mini
          icon="right"
          title={`${t('detail.job')} · ${item.id}`}
          onClick={() => open({ type: 'detail', target })}
        />
      </div>
    </div>
  )
}

function Jobs({ s, selected, select }: { s: Snapshot } & PickState) {
  const { t } = useLocale()
  const {
    route: { page, filters },
  } = useConsole()
  const { cursor, controls } = usePager()
  const dlq = page === 'dlq'
  const { queue, status, job_type, run_id } = filters
  const params = { queue, status: dlq ? ('dead' as const) : status, job_type, run_id, limit: size, cursor }
  const { service } = s
  const q = useQuery({
    queryKey: [service.id, 'jobs', params],
    queryFn: ({ signal }) => service.call(signal, 'listJobs', params),
  })
  const other = selected && selected.service !== service
  const ids = other ? [] : (selected?.ids ?? [])
  const reason = !permitted(service, 'retryJobs')
    ? t('app.off')
    : other
      ? t('filter.restricted')
      : undefined
  function update(values: readonly string[]) {
    if (!reason && values.length <= 100) select(values.length ? { service, ids: values } : undefined)
  }
  const additions = (q.isSuccess ? q.data.jobs : [])
    .filter((j) => j.status === 'dead' && !ids.includes(j.id))
    .map((j) => j.id)
  const pick = dlq && (
    <div className="selection">
      <Button
        kind="ghost compact"
        title={reason ?? (ids.length + additions.length > 100 ? t('filter.limit') : undefined)}
        disabled={!!reason || !additions.length || ids.length + additions.length > 100}
        onClick={() => update([...ids, ...additions])}
      >
        {t('filter.selectPage')}
      </Button>
    </div>
  )
  return (
    <>
      {q.isError ? (
        <Issue error={q.error} name={service.id} retry={() => void q.refetch()} />
      ) : !q.isSuccess ? (
        <Loading />
      ) : (
        <Group snapshot={s} count={q.data.jobs.length} actions={pick}>
          <Head
            kind={dlq ? 'job-row with-box' : 'job-row'}
            columns={[
              ...(dlq ? [null] : []),
              'table.type',
              'table.group',
              dlq ? 'table.error' : 'table.phase',
              'table.attempt',
              dlq ? 'table.finished' : 'table.created',
              'table.state',
              'table.action',
            ]}
          />
          {q.data.jobs.map((item) => {
            const active = ids.includes(item.id)
            const limit = ids.length >= 100 && !active
            return (
              <JobRow
                key={item.id}
                s={s}
                item={item}
                pick={
                  dlq
                    ? {
                        selected: active,
                        disabled: !!reason || limit || item.status !== 'dead',
                        reason: reason ?? (limit ? t('filter.limit') : undefined),
                        toggle: () =>
                          update(active ? ids.filter((id) => id !== item.id) : [...ids, item.id]),
                      }
                    : undefined
                }
              />
            )
          })}
        </Group>
      )}
      {controls(q.isSuccess ? q.data.next_cursor : undefined)}
    </>
  )
}

function WorkerRow({ s, item }: { s: Snapshot; item: WorkerView }) {
  const { t, fmt } = useLocale()
  return (
    <div className="data-row worker-row">
      <div className="identity">
        <span className="mono">{item.worker_id}</span>
        <small>
          {s.title} · {item.service_name}
        </small>
      </div>
      <div className="queue-cell">
        <code>{item.queues.length ? item.queues.join(', ') : '—'}</code>
      </div>
      <div className="queue-cell">
        <code>{item.job_types.length ? item.job_types.join(', ') : '—'}</code>
      </div>
      <span className="tries">
        {fmt.number(item.concurrency)} <small className="mobile-label">{t('table.concurrency')}</small>
      </span>
      <div className="time-col">{fmt.stamp(item.last_heartbeat_at)}</div>
      <Pill status={item.status} />
    </div>
  )
}

function Workers({ s }: { s: Snapshot }) {
  const {
    route: { filters },
  } = useConsole()
  const params = {
    status: filters.worker,
    queue: filters.queue,
    job_type: filters.job_type,
  }
  const q = useQuery({
    queryKey: [s.service.id, 'workers', params],
    queryFn: ({ signal }) => s.service.call(signal, 'listWorkers', params),
  })
  if (q.isError) return <Issue error={q.error} name={s.service.id} retry={() => void q.refetch()} />
  if (!q.isSuccess) return <Loading />
  return (
    <Group snapshot={s} count={q.data.workers.length}>
      <Head
        kind="worker-row"
        columns={[
          'table.worker',
          'table.queues',
          'table.jobTypes',
          'table.concurrency',
          'table.heartbeat',
          'table.state',
        ]}
      />
      {q.data.workers.map((item) => (
        <WorkerRow key={item.worker_id} s={s} item={item} />
      ))}
    </Group>
  )
}

export function Lists({ page }: { page: Inventory }) {
  const { t, fmt } = useLocale()
  const { visible, open } = useConsole()
  // Remounted on a new authority, filter, or acknowledged mutation. Cursor
  // and cosmetic changes preserve the ordered selection for this service.
  const [selected, select] = useState<Selection>()
  return (
    <>
      <Title
        subtitle={
          <>
            {t(`filter.${page}`)} {page === 'runs' && t('filter.byLifecycle')}
          </>
        }
      >
        <Button kind="access-btn" icon="shield" onClick={() => open({ type: 'access' })}>
          {t('app.access')}
        </Button>
      </Title>
      <Warnings />
      <FilterBar page={page} />
      {page === 'dlq' && selected && (
        <div className="selection picked">
          <span>
            {selected.service.id} · {t('filter.selection', { size: fmt.number(selected.ids.length) })}
          </span>
          <Button kind="ghost" onClick={() => select(undefined)}>
            {t('filter.clearSelection')}
          </Button>
          <ChangeButton primary change={{ action: 'retryJobs', ...selected }} />
        </div>
      )}
      {visible.map((s) =>
        page === 'runs' ? (
          <Runs s={s} key={s.service.id} />
        ) : page === 'schedules' ? (
          <Schedules s={s} key={s.service.id} />
        ) : page === 'workers' ? (
          <Workers s={s} key={s.service.id} />
        ) : (
          <Jobs key={s.service.id} s={s} selected={selected} select={select} />
        ),
      )}
    </>
  )
}
