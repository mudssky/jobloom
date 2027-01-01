import { useQueryClient } from '@tanstack/react-query'
import { useState, useSyncExternalStore } from 'react'
import { Input } from '@/components/ui/input'
import { Access, Navigation, Preferences, ScopeMenu } from './Chrome'
import { actions, authority, type Change, destructive, disposition, type Outcome } from './commands'
import { type Overlay, useConsole } from './context'
import { Attempts, Details, ServiceDetails } from './Details'
import { Dispatch } from './Dispatch'
import { problem } from './data'
import { type Entity, entityName, matches } from './domain'
import { LanguagePicker, useLocale } from './i18n'
import { Icon, type IconName } from './icons'
import { useReads } from './queries'
import { Button, Dialog, Empty, Facts, Issue, Loading } from './ui'

function Search() {
  const { t } = useLocale()
  const [term, set] = useState('')
  const { visible, go, open } = useConsole()
  const services = visible.map((s) => s.service)
  const schedules = useReads(services, 'schedules', (s, signal) => s.call(signal, 'listSchedules'))
  const jobs = useReads(services, 'recent-jobs', (s, signal) => s.call(signal, 'listJobs', { limit: 20 }))
  const runs = useReads(services, 'recent-runs', (s, signal) => s.call(signal, 'listRuns', { limit: 20 }))
  type Result = { id: string; icon: IconName; title: string; info: string; choose: () => void }
  const results: Result[] = []
  for (const [i, s] of visible.entries()) {
    const { service } = s
    if (matches(term, s.title, service.id, s.health?.instance_id))
      results.push({
        id: `service:${service.id}`,
        icon: 'server',
        title: s.title,
        info: service.id,
        choose: () => open({ type: 'service', service }),
      })
    for (const { queue } of s.queues ?? [])
      if (matches(term, queue, service.id, s.title))
        results.push({
          id: `queue:${service.id}:${queue}`,
          icon: 'layers',
          title: queue,
          info: `${t('detail.queue')} · ${service.id}`,
          choose: () => go('jobs', { queue }, service.id),
        })
    function add(target: Entity, icon: IconName, ...extra: (string | null | undefined)[]) {
      const title = entityName(target)
      if (matches(term, target.item.id, title, service.id, s.title, ...extra))
        results.push({
          id: `${target.kind}:${service.id}:${target.item.id}`,
          icon,
          title,
          info: `${service.id} · ${target.item.id}`,
          choose: () => open({ type: 'detail', target }),
        })
    }
    const a = schedules[i],
      b = runs[i],
      c = jobs[i]
    if (a?.isSuccess) for (const item of a.data.schedules) add({ kind: 'schedule', service, item }, 'clock')
    if (b?.isSuccess)
      for (const item of b.data.runs) add({ kind: 'run', service, item }, 'layers', item.queue)
    if (c?.isSuccess)
      for (const item of c.data.jobs) add({ kind: 'job', service, item }, 'list', item.queue, item.run_id)
  }
  const pending = [...schedules, ...runs, ...jobs].some((q) => q.isPending)
  return (
    <Dialog title={t('nav.search')} close={() => open(null)} kind="search-dialog">
      <label className="local-search full" htmlFor="quickSearch">
        <Icon name="search" />
        <Input
          id="quickSearch"
          value={term}
          onChange={(e) => set(e.target.value)}
          type="search"
          placeholder={t('search.placeholder')}
          aria-label={t('search.placeholder')}
        />
      </label>
      <p className="soft">{t('search.note')}</p>
      {services.map((s, i) => {
        const failure = [schedules[i], runs[i], jobs[i]].find((q) => q?.isError)
        return (
          failure && (
            <Issue key={s.id} name={s.id} error={failure.error} retry={() => void failure.refetch()} />
          )
        )
      })}
      {pending && <Loading />}
      {!pending && !results.length && <Empty title={t('search.noMatches')} />}
      {results.map((row) => (
        <button type="button" className="search-row" key={row.id} onClick={row.choose}>
          <Icon name={row.icon} />
          <span className="min-w-0 flex-1">
            {row.title}
            <small>{row.info}</small>
          </span>
          <Icon name="right" />
        </button>
      ))}
    </Dialog>
  )
}

function Destination({ change }: { change: Change }) {
  const service = authority(change)
  const { snapshots } = useConsole()
  const { t } = useLocale()
  return (
    <>
      <div className="confirm-target">
        <Icon name="server" />
        <div>
          <small>{t('change.target')}</small>
          <b>{service.id}</b> · {snapshots.find((s) => s.service === service)?.title}
        </div>
      </div>
      {change.action === 'replayDeadJobs' ? (
        <>
          <Facts
            items={[
              [t('detail.queue'), change.source.queue],
              [t('detail.jobType'), change.source.job_type],
              [t('table.error'), change.source.error_code],
              [t('governance.from'), change.source.finished_from],
              [t('governance.before'), change.source.finished_before],
              [t('governance.limit'), change.source.limit],
              [t('governance.rate'), change.rate],
            ]}
          />
          <p>{t('change.batch', { size: change.targets.length })}</p>
          <small>ID · {t('detail.fence')}</small>
          <div className="ids">
            {change.targets.map(({ id, fencing_token }) => (
              <code key={id}>
                {id} · {fencing_token}
              </code>
            ))}
          </div>
        </>
      ) : change.action === 'expireJobs' ? (
        <p>{t('governance.expireScope', { size: change.limit })}</p>
      ) : 'scope' in change ? (
        <Facts
          items={[
            [t('detail.queue'), change.scope.queue],
            [t('detail.jobType'), change.scope.job_type ?? t('governance.whole')],
          ]}
        />
      ) : (
        <div className="detail-header">
          <small>{t('change.scope')}</small>
          <b>{entityName(change.target)}</b>
          <code>{change.target.item.id}</code>
        </div>
      )}
    </>
  )
}

function Confirm({ change, back }: Extract<Overlay, { type: 'confirm' }>) {
  const { t } = useLocale()
  const { open, busy, confirm, canConfirm } = useConsole()
  // The preview lives in the list behind the dialog. A fast refresh can
  // replace it without changing the workspace's aggregate fetching count.
  const cache = useQueryClient().getQueryCache()
  const ready = useSyncExternalStore(cache.subscribe, () => canConfirm(change))
  const action = t(`action.${change.action}`)
  const cancel = () => open(back ? { type: 'detail', target: back } : null)
  return (
    <Dialog
      title={t('change.ask', { action })}
      close={cancel}
      locked={busy}
      footer={
        <>
          <Button disabled={busy} kind="ghost" onClick={cancel}>
            {t('app.back')}
          </Button>
          <Button
            icon={actions[change.action]}
            disabled={busy || !ready}
            kind={destructive(change.action) ? 'danger' : 'primary'}
            onClick={() => confirm(change)}
          >
            {busy ? t('change.pending') : t('change.confirm', { action })}
          </Button>
        </>
      }
    >
      <Destination change={change} />
      <p>{t(`help.${change.action}`)}</p>
      {!ready && !busy && (
        <div role="alert" className="inline-error">
          {t('governance.unready')}
        </div>
      )}
      <div className="dialog-language">
        <LanguagePicker />
      </div>
    </Dialog>
  )
}

function Receipt({ service, items }: Extract<Outcome, { type: 'receipt' }>) {
  const { t } = useLocale()
  const { open } = useConsole()
  const counts = { requeued: 0, changed: 0, failed: 0, unknown: 0 }
  for (const item of items) counts[disposition(item)]++
  return (
    <Dialog
      title={t('change.receipt')}
      close={() => open(null)}
      footer={
        <Button kind="primary" onClick={() => open(null)}>
          {t('app.done')}
        </Button>
      }
    >
      <b>{service.id}</b>
      <p>{t('change.result', counts)}</p>
      <p className="soft">{t('change.retryNote')}</p>
      {counts.unknown > 0 && (
        <p className="warning" role="alert">
          {t('governance.reconcile')}
        </p>
      )}
      <div className="receipts">
        {items.map((item) => (
          <div className="receipt" key={item.id}>
            <code>{item.id}</code>
            {item.ok ? (
              <span className="good">{t('change.requeued')}</span>
            ) : (
              <span className={disposition(item) === 'failed' ? 'negative' : 'warn'}>
                {t(`change.${disposition(item)}`)} · <code>{item.error.code}</code>
                <br />
                {t(`error.${item.error.code}`)}
              </span>
            )}
          </div>
        ))}
      </div>
    </Dialog>
  )
}

function Failure({ change, error }: Extract<Overlay, { type: 'error' }>) {
  const { open } = useConsole()
  const queries = useQueryClient()
  const { t } = useLocale()
  return (
    <Dialog
      title={t(problem(error) === 'outcome_unknown' ? 'change.unknown' : 'change.failed')}
      close={() => open(null)}
      footer={
        <Button
          icon="refresh"
          onClick={() => {
            open(null)
            void queries.invalidateQueries({ queryKey: [authority(change).id] })
          }}
        >
          {t('change.resolve')}
        </Button>
      }
    >
      <Destination change={change} />
      <p>{t(`action.${change.action}`)}</p>
      <Issue error={error} />
      <p className="soft">{t('change.noRetry')}</p>
    </Dialog>
  )
}

export function Overlays() {
  const { t } = useLocale()
  const { overlay, open } = useConsole()
  if (!overlay) return null
  switch (overlay.type) {
    case 'nav':
      return (
        <Dialog title={t('nav.app')} kind="nav-drawer" close={() => open(null)}>
          <Navigation />
        </Dialog>
      )
    case 'settings':
      return <Preferences />
    case 'scope':
      return <ScopeMenu />
    case 'access':
      return <Access />
    case 'service':
      return <ServiceDetails service={overlay.service} />
    case 'search':
      return <Search />
    case 'confirm':
      return <Confirm {...overlay} />
    case 'receipt':
      return <Receipt {...overlay} />
    case 'governed':
      return (
        <Dialog title={t('change.success')} close={() => open(null)}>
          <Destination change={overlay.change} />
          <p>
            {overlay.expired !== undefined
              ? t('governance.expired', { size: overlay.expired })
              : t(overlay.change.action === 'pauseClaims' ? 'governance.paused' : 'governance.resumed')}
          </p>
        </Dialog>
      )
    case 'dispatch':
      return <Dispatch key={JSON.stringify([overlay.service.id, overlay.id])} {...overlay} />
    case 'attempts':
      return (
        <Dialog kind="drawer" title={t('detail.attempts')} close={() => open(null)}>
          <div className="detail-header">
            <b>{overlay.service.id}</b>
            <code>{overlay.id}</code>
          </div>
          <Attempts service={overlay.service} item={{ id: overlay.id }} />
        </Dialog>
      )
    case 'history':
      return (
        <Dialog kind="drawer" title={t('detail.attempts')} close={() => open(null)}>
          <div className="detail-header">
            <b>
              {overlay.service.id} · {overlay.item.job_type}
            </b>
            <code>{overlay.item.id}</code>
          </div>
          <Facts
            items={[
              [t('detail.queue'), overlay.item.queue],
              [t('detail.fence'), overlay.item.fencing_token],
              [t('table.finished'), overlay.item.finished_at],
            ]}
          />
          <Attempts service={overlay.service} item={overlay.item} />
        </Dialog>
      )
    case 'error':
      return <Failure {...overlay} />
    case 'detail':
      return (
        <Details
          key={`${overlay.target.service.id}:${overlay.target.kind}:${overlay.target.item.id}`}
          target={overlay.target}
        />
      )
  }
}
