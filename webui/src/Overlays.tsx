import { useState } from 'react'
import { Input } from '@/components/ui/input'
import { Access, Navigation, Preferences, ScopeMenu } from './Chrome'
import { actions, authority, type Change, destructive, type Outcome } from './commands'
import { type Overlay, useConsole } from './context'
import { Details, ServiceDetails } from './Details'
import { problem } from './data'
import { type Entity, entityName, matches } from './domain'
import { LanguagePicker, useLocale } from './i18n'
import { Icon, type IconName } from './icons'
import { useReads } from './queries'
import { Button, Dialog, Empty, Issue, Loading } from './ui'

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
      {change.action === 'retryJobs' ? (
        <>
          <p>{t('change.batch', { size: change.ids.length })}</p>
          <div className="ids">
            {change.ids.map((id) => (
              <code key={id}>{id}</code>
            ))}
          </div>
        </>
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
  const { open, busy, confirm } = useConsole()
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
            disabled={busy}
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
      <div className="dialog-language">
        <LanguagePicker />
      </div>
    </Dialog>
  )
}

function Receipt({ service, items }: Extract<Outcome, { type: 'receipt' }>) {
  const { t } = useLocale()
  const { open } = useConsole()
  const ok = items.filter((item) => item.ok).length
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
      <p>{t('change.result', { ok, bad: items.length - ok })}</p>
      <p className="soft">{t('change.retryNote')}</p>
      <div className="receipts">
        {items.map((item) => (
          <div className="receipt" key={item.id}>
            <code>{item.id}</code>
            {item.ok ? (
              <span className="good">{t('change.requeued')}</span>
            ) : (
              <span className="negative">
                <code>{item.error.code}</code>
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
  const { open, refresh } = useConsole()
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
            refresh()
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
