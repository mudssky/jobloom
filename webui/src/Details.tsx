import { type UseQueryResult, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  type AttemptView,
  JobLoomApiError,
  type JobSteps,
  type JobView,
  type RunView,
  type ScheduleRunView,
} from 'jobloom'
import { useState } from 'react'
import { useConsole } from './context'
import { Dispatch } from './Dispatch'
import { Finishes } from './DispatchHistory'
import { permitted, type Service } from './data'
import { type Entity, entityName, lag, runStats, type Status, scheduleState } from './domain'
import { useLocale } from './i18n'
import { Icon } from './icons'
import { ServiceFacts } from './Overview'
import { useScheduleIndex } from './queries'
import {
  Button,
  ChangeButton,
  Dialog,
  Facts,
  Issue,
  Link,
  Loading,
  Mini,
  Pill,
  Progress,
  usePager,
} from './ui'

export function ServiceDetails({ service }: { service: Service }) {
  const { t } = useLocale()
  const { open, visible, snapshots, go, refresh } = useConsole()
  const snapshot = snapshots.find((s) => s.service === service)
  return (
    <Dialog
      kind="drawer"
      title={t('overview.health')}
      close={() => open(null)}
      footer={
        <>
          <Button icon="refresh" onClick={refresh}>
            {t('app.refresh')}
          </Button>
          {visible.length > 1 && (
            <Button kind="primary" icon="server" onClick={() => go('overview', {}, service.id)}>
              {t('detail.openService')}
            </Button>
          )}
        </>
      }
    >
      <div className="detail-header">
        <h3>{snapshot?.title}</h3>
        <code>{service.id}</code>
        {snapshot?.health && <Pill status={snapshot.health.degraded ? 'degraded' : 'normal'} />}
      </div>
      {snapshot?.error && <Issue error={snapshot.error} />}
      {snapshot && <ServiceFacts snapshot={snapshot} />}
      {snapshot?.health?.degraded && (
        <div role="alert" className="warning">
          <Icon name="alert" />
          {t(
            snapshot.health.backend_mode === 'redis_memory_fallback'
              ? 'detail.fallback'
              : 'overview.genericWarning',
          )}
        </div>
      )}
    </Dialog>
  )
}

function HistoryTime({ row }: { row: AttemptView | ScheduleRunView }) {
  const { t, fmt } = useLocale()
  return (
    <div className="history-time">
      {fmt.stamp(row.started_at)} → {row.finished_at ? fmt.stamp(row.finished_at) : t('detail.running')}
    </div>
  )
}

function StepTimeline({ query }: { query: UseQueryResult<JobSteps> }) {
  const { t, fmt } = useLocale()
  if (query.isError) {
    const status = query.error instanceof JobLoomApiError ? query.error.status : 0
    if (status === 404) return <p className="soft">{t('steps.unavailable')}</p>
    if (status === 401 || status === 403) return <p className="soft">{t('steps.denied')}</p>
    return <Issue error={query.error} retry={() => void query.refetch()} />
  }
  if (!query.isSuccess) return <Loading />
  const { present, steps } = query.data
  if (!present) return <p className="soft">{t('steps.missing')}</p>
  if (!steps.length) return <p className="soft">{t('steps.empty')}</p>

  return (
    <ol className="history step-history" aria-label={t('steps.title')}>
      {steps.map((row) => (
        <li className="history-item" key={row.ordinal}>
          <div className="history-title">
            <span>
              {t('steps.ordinal', { n: row.ordinal })}
              {row.label && (
                <>
                  {' '}
                  · <bdi>{row.label}</bdi>
                </>
              )}
            </span>
            <small className="meta">{fmt.number(row.size_bytes)} B</small>
          </div>
          <div className="history-time">
            <span>{t('steps.committed', { n: row.committed_attempt })}</span>
            <time dateTime={row.committed_at} title={row.committed_at}>
              {fmt.stamp(row.committed_at)}
            </time>
          </div>
          {row.reused_attempt && row.reused_at && (
            <div className="history-time">
              <span className="good">{t('steps.reused', { n: row.reused_attempt })}</span>
              <time dateTime={row.reused_at} title={row.reused_at}>
                {fmt.stamp(row.reused_at)}
              </time>
            </div>
          )}
        </li>
      ))}
    </ol>
  )
}

export function Attempts({ item, service }: { item: Pick<JobView, 'id'>; service: Service }) {
  const { t } = useLocale()
  if (!permitted(service, 'listJobSteps')) return <p className="soft">{t('steps.denied')}</p>
  // A different service may use the same ID. Reset the pager as well as
  // the outstanding reads; each identity already owns its QueryClient.
  return <JobHistory key={JSON.stringify([service.id, item.id])} id={item.id} service={service} />
}

function JobHistory({ id, service }: { id: string; service: Service }) {
  const { t } = useLocale()
  const { cursor, controls } = usePager()
  const q = useQuery({
    queryKey: [service.id, 'attempts', id, cursor],
    queryFn: ({ signal }) => service.call(signal, 'listAttempts', id, { limit: 20, cursor }),
  })
  const steps = useQuery({
    queryKey: [service.id, 'steps', id],
    queryFn: ({ signal }) => service.call(signal, 'listJobSteps', id),
    gcTime: 0,
  })
  function refresh() {
    void steps.refetch()
    void q.refetch()
  }
  return (
    <>
      <div className="links-row">
        <h4>{t('steps.title')}</h4>
        <Mini icon="refresh" title={t('detail.updated')} onClick={refresh} />
      </div>
      <StepTimeline query={steps} />
      <h4>{t('detail.attempts')}</h4>
      {q.isError ? (
        <Issue error={q.error} retry={() => void q.refetch()} />
      ) : !q.isSuccess ? (
        <Loading />
      ) : !q.data.attempts.length ? (
        <p className="soft">{t('detail.historyEmpty')}</p>
      ) : (
        <div className="history">
          {q.data.attempts.map((row) => (
            <div key={row.id} className="history-item">
              <div className="history-title">
                <span>{t('detail.attempt', { number: row.attempt_no })}</span>
                <Pill status={row.status} />
              </div>
              <div className="history-info">
                {row.phase && <code>{row.phase}</code>}
                {row.error_code && <code className="negative">{row.error_code}</code>}
              </div>
              <HistoryTime row={row} />
              <div className="history-info">
                <code>{row.id}</code>
                <span>
                  {t('detail.fence')} <code>{row.fencing_token}</code>
                </span>
              </div>
            </div>
          ))}
        </div>
      )}
      {controls(q.isSuccess ? q.data.next_cursor : undefined)}
    </>
  )
}

function JobDetail({ item, service }: { item: JobView; service: Service }) {
  const { t, fmt } = useLocale()
  const { go } = useConsole()
  return (
    <>
      <Facts
        items={[
          [t('detail.jobType'), item.job_type],
          [t('detail.queue'), item.queue],
          [t('detail.priority'), fmt.number(item.priority)],
          [t('detail.budget'), `${fmt.number(item.attempts)} / ${fmt.number(item.max_attempts)}`],
          [t('detail.current'), item.phase],
          [t('table.error'), item.last_error_code],
          [t('detail.fence'), <code key="token">{item.fencing_token}</code>],
          [t('table.created'), fmt.stamp(item.created_at)],
          [t('detail.planned'), fmt.stamp(item.run_at)],
          [t('detail.started'), fmt.stamp(item.started_at)],
          [t('table.finished'), fmt.stamp(item.finished_at)],
        ]}
      />
      {item.run_id && (
        <button
          type="button"
          className="related"
          onClick={() => go('jobs', { run_id: item.run_id ?? undefined }, service.id)}
        >
          <Icon name="layers" />
          <span>
            {t('detail.members')} <code>{item.run_id}</code>
          </span>
          <Icon name="right" />
        </button>
      )}
      <Attempts item={item} service={service} />
      <p className="soft">{t('detail.sanitized')}</p>
    </>
  )
}

function RunDetail({ item, service, at }: { item: RunView; service: Service; at: number }) {
  const { t, fmt } = useLocale()
  const { go } = useConsole()
  const target = { kind: 'run', item, service } as const
  const { rate, eta, done } = runStats(item, at)
  return (
    <>
      <Progress row={item} />
      <div className="mini-stats">
        {(['completed', 'failed', 'cancelled', 'running'] as const).map((k) => (
          <div key={k}>
            <small>{t(`status.${k}`)}</small>
            <b className={k === 'failed' && item.failed_items ? 'negative' : ''}>
              {fmt.number(item[`${k}_items`])}
            </b>
          </div>
        ))}
      </div>
      <Facts
        items={[
          [t('detail.lifecycle'), t(`status.${item.status}`)],
          [
            t('detail.control'),
            t(item.control_status === 'active' ? 'detail.active' : `status.${item.control_status}`),
          ],
          [t('detail.queue'), item.queue],
          [t('detail.limit'), `${fmt.number(item.running_items)} / ${fmt.number(item.run_concurrency)}`],
          [t('detail.backlog'), fmt.number(item.total_items - item.running_items - done)],
          [t('table.rate'), rate ? t('table.perMinute', { value: fmt.decimal(rate) }) : '—'],
          [t('table.eta'), eta ? t('table.estimate', { time: fmt.minutes(eta) }) : '—'],
          [t('table.created'), fmt.stamp(item.created_at)],
          [t('detail.started'), fmt.stamp(item.started_at)],
          [t('table.finished'), fmt.stamp(item.finished_at)],
          [t('detail.parent'), item.parent_run_id],
        ]}
      />
      <p className="soft">{t('detail.progressNote')}</p>
      <div className="links-row">
        <Link onClick={() => go('jobs', { run_id: item.id }, service.id)}>{t('detail.members')}</Link>
        {!!item.failed_items && (
          <Link onClick={() => go('jobs', { run_id: item.id, status: 'dead' }, service.id)}>
            {t('detail.failed')}
          </Link>
        )}
      </div>
      <Finishes service={service} id={item.id} />
      <h4>{t('detail.replay')}</h4>
      <div className="actions">
        {!!item.failed_items && <ChangeButton change={{ action: 'rerunFailed', target }} />}
        <ChangeButton change={{ action: 'cloneRun', target }} />
      </div>
    </>
  )
}

type ScheduleTarget = Extract<Entity, { kind: 'schedule' }>

function ScheduleHistory({ item, service, accepted }: ScheduleTarget) {
  const { t, fmt } = useLocale()
  const { cursor, controls } = usePager()
  const client = useQueryClient()
  const queryKey = [service.id, 'history', item.id, cursor, accepted]
  // A 202 means accepted, not done. Check this exact run (not just the
  // newest record), stop polling after a short window or the first error.
  const q = useQuery({
    queryKey,
    queryFn: ({ signal }) => service.call(signal, 'listScheduleRuns', item.id, { limit: 20, cursor }),
    refetchInterval: ({ state }) => {
      if (!accepted || cursor || state.error || state.dataUpdateCount >= 12) return false
      const current = state.data?.runs.find((r) => r.id === accepted)
      return !current || current.status === 'running' ? 2000 : false
    },
  })
  const selected = q.isSuccess && accepted ? q.data.runs.find((r) => r.id === accepted) : undefined
  const stopped = q.isError || cursor || (client.getQueryState(queryKey)?.dataUpdateCount ?? 0) >= 12
  return (
    <>
      <div className="links-row">
        <h4>{t('detail.recent')}</h4>
        <Mini icon="refresh" title={t('detail.updated')} onClick={() => void q.refetch()} />
      </div>
      {accepted && (
        <div className="inline-ok" role="status">
          {t('detail.issued', { id: accepted })}
          {selected ? (
            <div>
              {t('detail.found')} · {t(`status.${selected.status}`)}
            </div>
          ) : (
            <div>{t(stopped ? 'detail.stopped' : 'detail.waiting')}</div>
          )}
        </div>
      )}
      {q.isError ? (
        <Issue error={q.error} retry={() => void q.refetch()} />
      ) : !q.isSuccess ? (
        <Loading />
      ) : !q.data.runs.length ? (
        <p className="soft">{t('detail.historyEmpty')}</p>
      ) : (
        <div className="history">
          {q.data.runs.map((row) => (
            <div key={row.id} className="history-item">
              <div className="history-title">
                {t(`status.${row.trigger_source}`)}
                <Pill status={row.status} />
              </div>
              <HistoryTime row={row} />
              <div className="history-info">
                <code>{row.id}</code>
                <code>{row.instance_id}</code>
                {fmt.duration(row.duration_ms)}
              </div>
            </div>
          ))}
        </div>
      )}
      {controls(q.isSuccess ? q.data.next_cursor : undefined)}
    </>
  )
}

function ScheduleDetail({ target, at }: { target: ScheduleTarget; at: number }) {
  const { t, fmt } = useLocale()
  const { item } = target
  return (
    <>
      <Facts
        items={[
          [
            t('detail.trigger'),
            item.cron_expr ?? t('table.every', { time: fmt.duration((item.interval_seconds ?? 0) * 1000) }),
          ],
          [t('detail.zone'), item.timezone],
          [t('detail.mode'), item.mode === 'cas' ? 'CAS' : t('status.leader')],
          [t('detail.parallel'), t(item.allow_concurrent ? 'app.yes' : 'app.no')],
          [t('detail.control'), t(item.paused ? 'status.paused' : 'detail.active')],
          [t('table.previous'), fmt.stamp(item.last_run_at)],
          [t('detail.lastState'), item.last_status ? t(`status.${item.last_status}`) : '—'],
          [t('detail.duration'), fmt.duration(item.last_duration_ms)],
          [t('table.next'), item.enabled && !item.paused ? fmt.stamp(item.next_run_at) : '—'],
          [
            t('detail.lag'),
            !item.enabled || item.paused || !item.next_run_at
              ? '—'
              : at
                ? fmt.duration(lag(item, at))
                : t('detail.noClock'),
          ],
          [t('table.streak'), fmt.number(item.consecutive_failures)],
        ]}
      />
      <ScheduleHistory {...target} />
    </>
  )
}

function DetailActions({ target }: { target: Entity }) {
  const { t } = useLocale()
  const { open } = useConsole()
  if (target.kind === 'job') {
    if (target.item.status === 'dead')
      return <ChangeButton primary change={{ target, action: 'retryJob' }} />
    if (!['completed', 'cancelled'].includes(target.item.status))
      return <ChangeButton change={{ target, action: 'cancelJob' }} />
  }
  if (target.kind === 'run' && !runStats(target.item, 0).finished)
    return (
      <>
        <ChangeButton change={{ target, action: 'cancelRun' }} />
        <ChangeButton
          primary
          change={{ target, action: target.item.control_status === 'paused' ? 'resumeRun' : 'pauseRun' }}
        />
      </>
    )
  if (target.kind === 'schedule' && target.item.enabled)
    return (
      <>
        <ChangeButton
          change={{ target, action: target.item.paused ? 'resumeSchedule' : 'pauseSchedule' }}
        />
        <ChangeButton primary change={{ target, action: 'triggerScheduleNow' }} />
      </>
    )
  return <Button onClick={() => open(null)}>{t('app.done')}</Button>
}

export function Details({ target }: { target: Entity }) {
  if (target.kind === 'schedule') return <ScheduleDrawer target={target} />
  return <EntityDetails target={target} />
}

// Resolve the current service definition before showing controls.
function ScheduleDrawer({ target }: { target: ScheduleTarget }) {
  const { t } = useLocale()
  const { open } = useConsole()
  const q = useScheduleIndex(target.service)
  if (!q.isSuccess)
    return (
      <Dialog kind="drawer" title={t('detail.schedule')} close={() => open(null)}>
        {q.isError ? <Issue error={q.error} retry={() => void q.refetch()} /> : <Loading />}
      </Dialog>
    )
  const row = q.data.find((r) => r.item.id === target.item.id)
  if (row?.definition.kind === 'enqueue') return <Dispatch service={target.service} id={target.item.id} />
  if (!row)
    return (
      <Dialog kind="drawer" title={t('detail.schedule')} close={() => open(null)}>
        {t('dispatch.absent')}
      </Dialog>
    )
  return <EntityDetails target={{ ...target, item: row.item }} />
}

function EntityDetails({ target }: { target: Entity }) {
  const { open, snapshots } = useConsole()
  const { t } = useLocale()
  const [copied, setCopied] = useState<'app.copied' | 'app.copyFailed'>()
  const source = snapshots.find((s) => s.service === target.service)
  const status: Status =
    target.kind === 'job'
      ? target.item.status
      : target.kind === 'run'
        ? runStats(target.item, 0).display
        : scheduleState(target.item)
  async function copy() {
    try {
      await navigator.clipboard.writeText(target.item.id)
      setCopied('app.copied')
    } catch {
      setCopied('app.copyFailed')
    }
  }
  return (
    <Dialog
      title={t(`detail.${target.kind}`)}
      kind="drawer"
      close={() => open(null)}
      footer={<DetailActions target={target} />}
    >
      <div className="detail-header">
        <div className="svc-line">
          <Icon name="server" />
          {target.service.id} · {source?.title}
        </div>
        <div className="title-line">
          <h3>{entityName(target)}</h3>
          <Pill status={status} />
        </div>
        <div className="flex items-center gap-1">
          <code>{target.item.id}</code>
          <Mini icon="copy" title={t('app.copy')} onClick={() => void copy()} />
        </div>
        {copied && <small role="status">{t(copied)}</small>}
      </div>
      {target.kind === 'job' ? (
        <JobDetail {...target} />
      ) : target.kind === 'run' ? (
        <RunDetail {...target} at={source?.at ?? 0} />
      ) : (
        <ScheduleDetail target={target} at={source?.at ?? 0} />
      )}
    </Dialog>
  )
}
