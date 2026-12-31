import type { JobView, QueueStatsView } from 'jobloom'
import { Fragment, useState } from 'react'
import { role } from './Chrome'
import { useConsole } from './context'
import { activity, lag, metricNames, runStats, type Snapshot, timeZone, tone, totals } from './domain'
import { useLocale } from './i18n'
import { Icon } from './icons'
import { useReads } from './queries'
import {
  Button,
  Dot,
  Empty,
  Facts,
  Identity,
  Issue,
  Link,
  Loading,
  PanelTitle,
  Pill,
  Progress,
  Select,
  Title,
} from './ui'

export function Warnings() {
  const { t } = useLocale()
  const { visible, open, refresh } = useConsole()
  return visible.map(({ service, health, error }) => (
    <Fragment key={service.id}>
      {health?.degraded && (
        <div className="warning" role="alert">
          <Icon name="alert" />
          <span>
            <b>
              {t('overview.degraded', {
                service: service.id === 'local' ? health.service_name : service.id,
              })}
            </b>{' '}
            {t(
              health.backend_mode === 'redis_memory_fallback'
                ? 'overview.fallback'
                : 'overview.genericWarning',
            )}
          </span>
          <Link onClick={() => open({ type: 'service', service })}>{t('overview.details')}</Link>
        </div>
      )}
      {error && <Issue error={error} name={service.id} retry={refresh} />}
    </Fragment>
  ))
}

export function ServiceFacts({ snapshot }: { snapshot: Snapshot }) {
  const { t, fmt } = useLocale()
  const { health, service } = snapshot
  return (
    <Facts
      items={[
        [t('detail.service'), health?.service_name],
        [t('detail.instance'), <code key="instance">{health?.instance_id ?? '—'}</code>],
        [t('detail.backend'), health ? t(`status.${health.backend_mode}`) : '—'],
        [t('detail.role'), health ? t(`status.${health.leadership}`) : '—'],
        [t('nav.access'), t(role(service))],
        [t('detail.spec'), health?.spec_version],
        [t('detail.snapshot'), fmt.stamp(health?.timestamp)],
      ]}
    />
  )
}
function Health() {
  const { visible, open } = useConsole()
  const { t } = useLocale()
  const healthy = visible.filter((s) => s.health && !s.health.degraded && !s.error).length
  const single = visible.length === 1 ? visible[0] : undefined
  return (
    <section className="panel health">
      <PanelTitle label={t('overview.health')}>
        <span className="meta">{t('overview.healthCount', { ok: healthy, total: visible.length })}</span>
      </PanelTitle>
      {single ? (
        <div className="focus-service">
          <div className="health-head">
            <strong>{single.title}</strong>
            {single.health && <Pill status={single.health.degraded ? 'degraded' : 'normal'} />}
          </div>
          <ServiceFacts snapshot={single} />
          <Link onClick={() => open({ type: 'service', service: single.service })}>
            {t('overview.details')}
          </Link>
        </div>
      ) : (
        <div className="health-list">
          {visible.map(({ service, title, health, error }) => {
            const state = error ? 'bad' : health?.degraded ? 'warn' : health ? 'good' : 'neutral'
            return (
              <button
                type="button"
                key={service.id}
                className="health-row"
                title={service.id}
                onClick={() => open({ type: 'service', service })}
              >
                <span className="health-head">
                  <b>{title}</b>
                  <span className={`status-text ${state}`}>
                    <Dot value={state} />
                    {t(
                      error
                        ? 'nav.failed'
                        : !health
                          ? 'app.loading'
                          : health.degraded
                            ? 'status.degraded'
                            : 'status.normal',
                    )}
                  </span>
                </span>
                {health && (
                  <span className="service-meta">
                    <code title={health.instance_id}>{health.instance_id}</code>
                    <span>{t(`status.${health.backend_mode}`)}</span>
                    <span>{t(`status.${health.leadership}`)}</span>
                  </span>
                )}
              </button>
            )
          })}
        </div>
      )}
    </section>
  )
}

type Bins = ReturnType<typeof activity> extends Map<string, infer T> ? T : never
type Lane = {
  source: Snapshot
  count: QueueStatsView
  bins?: Bins
  sample: 'overview.missing' | 'overview.loading' | 'overview.noSample'
}
const laneKeys = ['pending', 'running', 'retry_wait', 'dead'] as const

function LaneRow({ lane, peak, period }: { lane: Lane; peak: number; period: number }) {
  const {
    source: { service, at, title },
    count,
    bins,
  } = lane
  const { t, fmt } = useLocale()
  const { go } = useConsole()
  const { queue } = count
  const jobs = () => go('jobs', { queue }, service.id)
  return (
    <div className="lane" data-row={service.id}>
      <button className="identity" type="button" onClick={jobs} title={`${service.id} · ${queue}`}>
        <span className="mono">{queue}</span>
        <small>{title}</small>
      </button>
      <button
        type="button"
        className="chart-link"
        onClick={jobs}
        aria-label={t('overview.lane', { queue })}
      >
        {bins ? (
          <svg className="strand" viewBox="0 0 360 36" preserveAspectRatio="none" aria-hidden="true">
            {bins.map(({ completed, dead }, i) => {
              const start = at - (60 - i) * period * 1000
              const ok = completed ? Math.max(2, (completed * 31) / peak) : 0
              const bad = dead ? Math.max(3, (dead * 31) / peak) : 0
              return (
                <g key={start}>
                  <rect
                    className={ok ? 'volume' : 'zero'}
                    x={6 * i}
                    y={35 - (ok || 1)}
                    width="4.5"
                    height={ok || 1}
                    rx=".8"
                  />
                  {bad > 0 && (
                    <rect className="break" x={6 * i} y={35 - ok - bad} width="4.5" height={bad} rx=".8" />
                  )}
                  <rect className="hit" x={6 * i} width="6" height="36">
                    <title>
                      {t('overview.activityTip', { at: fmt.stamp(start), ok: completed, bad: dead })}
                    </title>
                  </rect>
                </g>
              )
            })}
          </svg>
        ) : (
          <small>{t(lane.sample)}</small>
        )}
      </button>
      {laneKeys.map((status) => (
        <button
          type="button"
          key={status}
          aria-label={t('overview.count', { queue, state: t(`status.${status}`), value: count[status] })}
          className={`lane-number ${!count[status] ? 'muted' : status === 'dead' ? 'negative' : ''}`}
          onClick={() => go(status === 'dead' ? 'dlq' : 'jobs', { queue, status }, service.id)}
        >
          <span>{t(`status.${status}`)}</span>
          {fmt.number(count[status])}
        </button>
      ))}
    </div>
  )
}

// List views are bounded by creation order. A missing sample never turns an
// unavailable service into a zero or changes the exact queue counters.
function QueueActivity() {
  const { t, fmt } = useLocale()
  const { visible } = useConsole()
  const [period, setPeriod] = useState(60)
  const ready = visible.filter((s) => s.queues?.length)
  const reads = useReads(
    ready.map((s) => s.service),
    'sample',
    async (s, signal): Promise<JobView[]> => {
      const [ok, bad] = await Promise.all([
        s.call(signal, 'listJobs', { status: 'completed', limit: 100 }),
        s.call(signal, 'listJobs', { status: 'dead', limit: 100 }),
      ])
      return ok.jobs.concat(bad.jobs)
    },
    true,
  )
  const lanes: Lane[] = []
  let peak = 1
  ready.forEach((source, i) => {
    const query = reads[i]
    const samples = activity(query?.isSuccess ? query.data : [], source.at, period)
    for (const count of source.queues ?? []) {
      const bins = samples.get(count.queue)
      for (const bin of bins ?? []) peak = Math.max(peak, bin.completed + bin.dead)
      lanes.push({
        source,
        count,
        bins,
        sample: query?.isPending
          ? 'overview.loading'
          : query?.isError
            ? 'overview.missing'
            : 'overview.noSample',
      })
    }
  })
  return (
    <section className="panel activity">
      <PanelTitle label={t('overview.queues')}>
        <div className="chart-options">
          <span className="legend">
            <i />
            {t('status.completed')}
            <i />
            {t('status.dead')}
          </span>
          <Select
            small
            label={t('overview.period')}
            value={String(period)}
            onChange={(v) => setPeriod(Number(v))}
            options={([15, 60, 120] as const).map((n) => [String(n), t(`overview.period${n}`)])}
          />
        </div>
      </PanelTitle>
      {reads.map(
        (q, i) =>
          q.error && (
            <Issue
              key={ready[i]?.service.id}
              name={ready[i]?.service.id}
              error={q.error}
              retry={() => void q.refetch()}
            />
          ),
      )}
      {lanes.length > 0 ? (
        <>
          <div className="lane lane-label">
            <span>{t('table.queue')}</span>
            <span>{t('overview.sample')}</span>
            <span>{t('table.waiting')}</span>
            <span>{t('table.running')}</span>
            <span>{t('table.retry')}</span>
            <span>{t('status.dead')}</span>
          </div>
          {lanes.map((l) => (
            <LaneRow key={`${l.source.service.id}:${l.count.queue}`} lane={l} period={period} peak={peak} />
          ))}
          <div className="lane lane-axis">
            <div />
            <div>
              <span>−{fmt.minutes(period)}</span>
              <span>−{fmt.minutes(period / 2)}</span>
              <span>{t('overview.now')}</span>
            </div>
          </div>
          <small className="sample-note">{t('overview.sampleNote')}</small>
        </>
      ) : visible.some((s) => !s.health && !s.error) ? (
        <Loading />
      ) : (
        <Empty title={t(visible.some((s) => s.queues) ? 'overview.noJobs' : 'overview.empty')} />
      )}
    </section>
  )
}

function ActiveRuns() {
  const { t, fmt } = useLocale()
  const { visible, go } = useConsole()
  const runs = useReads(
    visible.map((s) => s.service),
    'active',
    async (s, signal) => {
      const [started, waiting] = await Promise.all([
        s.call(signal, 'listRuns', { status: 'running', limit: 3 }),
        s.call(signal, 'listRuns', { status: 'pending', limit: 3 }),
      ])
      return started.runs.concat(waiting.runs)
    },
    true,
  )
  const entries = visible
    .flatMap((source, i) => (runs[i]?.isSuccess ? runs[i].data.map((item) => ({ source, item })) : []))
    .sort((a, b) => Date.parse(b.item.created_at) - Date.parse(a.item.created_at))
    .slice(0, 3)
  return (
    <section className="panel featured">
      <PanelTitle label={t('overview.runs')}>
        <Link onClick={() => go('runs')}>{t('app.all')}</Link>
      </PanelTitle>
      {runs.map(
        (q, i) =>
          q.error && (
            <Issue
              key={visible[i]?.service.id}
              name={visible[i]?.service.id}
              error={q.error}
              retry={() => void q.refetch()}
            />
          ),
      )}
      {entries.length ? (
        <>
          <div className="spot-label">
            <span>{t('table.run')}</span>
            <span>{t('table.progress')}</span>
            <span>{t('table.state')}</span>
            <span>{t('table.eta')}</span>
          </div>
          {entries.map(({ source, item }) => {
            const { eta, display } = runStats(item, source.at)
            return (
              <div key={`${source.service.id}:${item.id}`} className="spot-row">
                <Identity
                  title={item.task_type}
                  sub={`${source.title} · ${item.id}`}
                  target={{ kind: 'run', service: source.service, item }}
                />
                <Progress row={item} />
                <Pill status={display} />
                <span className="eta">{eta ? t('table.estimate', { time: fmt.minutes(eta) }) : '—'}</span>
              </div>
            )
          })}
        </>
      ) : runs.some((q) => q.isPending) ? (
        <Loading />
      ) : (
        runs.every((q) => q.isSuccess) && <Empty title={t('overview.noRuns')} />
      )}
    </section>
  )
}

function Upcoming() {
  const { t, fmt } = useLocale()
  const { visible, go, open } = useConsole()
  const rows = useReads(
    visible.map((s) => s.service),
    'schedules',
    (s, signal) => s.call(signal, 'listSchedules'),
    true,
  )
  const entries = visible
    .flatMap((source, i) =>
      rows[i]?.isSuccess
        ? rows[i].data.schedules.flatMap((item) =>
            item.enabled && !item.paused && item.next_run_at
              ? [{ source, item, due: Date.parse(item.next_run_at) }]
              : [],
          )
        : [],
    )
    .sort((a, b) => a.due - b.due)
    .slice(0, 3)
  return (
    <section className="panel upcoming">
      <PanelTitle label={t('overview.schedules')}>
        <Link onClick={() => go('schedules')}>{t('app.all')}</Link>
      </PanelTitle>
      {rows.map(
        (q, i) =>
          q.error && (
            <Issue
              key={visible[i]?.service.id}
              name={visible[i]?.service.id}
              error={q.error}
              retry={() => void q.refetch()}
            />
          ),
      )}
      {entries.length ? (
        entries.map(({ item, source, due }) => {
          const delay = lag(item, source.at)
          return (
            <button
              type="button"
              className="tick"
              key={`${source.service.id}:${item.id}`}
              onClick={() =>
                open({ type: 'detail', target: { kind: 'schedule', item, service: source.service } })
              }
            >
              <span className={`tick-icon ${delay ? 'warn' : ''}`}>
                <Icon name="clock" />
              </span>
              <span className="tick-name">
                {item.name}
                <small>
                  {source.title} · {item.timezone}
                </small>
              </span>
              <span className={`tick-at ${delay ? 'warn' : ''}`} title={fmt.stamp(due)}>
                {delay ? t('table.delay', { time: fmt.duration(delay) }) : fmt.time(due)}
              </span>
            </button>
          )
        })
      ) : rows.some((q) => q.isPending) ? (
        <Loading />
      ) : (
        rows.every((q) => q.isSuccess) && <Empty title={t('overview.noSchedules')} />
      )}
    </section>
  )
}

export function Overview() {
  const { t, fmt } = useLocale()
  const { visible, go } = useConsole()
  const sum = totals(visible)
  const ready = visible.filter((s) => s.queues)
  const at = Math.max(...ready.map((s) => s.at))
  const partial = ready.length !== visible.length
  return (
    <>
      <Title
        subtitle={
          <>
            {t('overview.scope', {
              services: visible.length,
              queues: ready.length ? ready.reduce((n, s) => n + (s.queues?.length ?? 0), 0) : '—',
            })}
            {at > 0 && (
              <span className="wide-stamp">
                {' '}
                · {fmt.stamp(at)} ({timeZone})
              </span>
            )}
          </>
        }
      >
        {sum.dead ? (
          <Button icon="arrow" kind="primary" onClick={() => go('dlq')}>
            {t('overview.dlq')}
          </Button>
        ) : (
          <Link onClick={() => go('jobs')}>{t('overview.jobs')}</Link>
        )}
      </Title>
      <Warnings />
      {partial && (
        <p role="status" className="meta partial">
          {t('overview.partial', { ready: ready.length, total: visible.length })}
        </p>
      )}
      <div className="metrics">
        {metricNames.map((name) => (
          <button
            key={name}
            type="button"
            onClick={() => go(name === 'dead' ? 'dlq' : 'jobs', { status: name })}
          >
            <span>
              <Dot value={tone(name)} />
              {t(`status.${name}`)}
            </span>
            <strong className={name === 'dead' && sum.dead ? 'negative' : ''}>
              {ready.length ? fmt.number(sum[name]) : '—'}
            </strong>
            <Icon name="launch" size={14} />
          </button>
        ))}
      </div>
      <div className="overview-grid">
        <QueueActivity />
        <Health />
        <ActiveRuns />
        <Upcoming />
      </div>
    </>
  )
}
