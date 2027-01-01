import { useForm } from 'react-hook-form'
import { Badge } from '@/components/ui/badge'
import { Input } from '@/components/ui/input'
import { useConsole } from './context'
import type { Layout, Service, Theme } from './data'
import { type Page, pages, totals } from './domain'
import { LanguagePicker, useLocale } from './i18n'
import { Icon, type IconName, Mark } from './icons'
import { Button, Dialog, Dot, Mini } from './ui'

const themes = [
  ['light', 'sun'],
  ['dark', 'moon'],
  ['auto', 'system'],
] as const

export function ThemePicker({ theme, onChange }: { theme: Theme; onChange: (value: Theme) => void }) {
  const { t } = useLocale()
  return (
    <fieldset className="picker" aria-label={t('appearance.title')}>
      {themes.map(([value, icon]) => (
        <button
          key={value}
          aria-label={t(`appearance.${value}`)}
          type="button"
          title={t(`appearance.${value}`)}
          aria-pressed={theme === value}
          onClick={() => onChange(value)}
        >
          <Icon name={icon} size={16} />
          <span>{t(`appearance.${value}`)}</span>
        </button>
      ))}
    </fieldset>
  )
}

const nav = Object.entries(pages) as [Page, IconName][]
export function Navigation({ embedded = false }: { embedded?: boolean }) {
  const { t } = useLocale()
  const { visible, snapshots, go, open, route, mount } = useConsole()
  const dead = totals(visible).dead
  const multiple = mount.services.length > 1
  const all = route.scope === null
  const scope = (id: string | null) => go(route.page, {}, id)
  return (
    <div className="nav-content">
      {!embedded && (
        <button type="button" className="mode-button" onClick={() => open({ type: 'scope' })}>
          <Icon name={multiple ? 'network' : 'server'} size={18} />
          {multiple ? t('nav.federated') : t('nav.single')}
          <Icon name="chevron" size={14} />
        </button>
      )}
      <nav aria-label={t('nav.app')}>
        {nav.map(([page, symbol]) => (
          <button
            type="button"
            key={page}
            className="nav-item"
            aria-current={page === route.page ? 'page' : undefined}
            onClick={() => go(page)}
          >
            {!embedded && <Icon name={symbol} size={18} />}
            <span className={embedded && (page === 'dlq' || page === 'runs') ? 'wide-tab' : ''}>
              {t(`page.${page}`)}
            </span>
            {embedded && (page === 'dlq' || page === 'runs') && (
              <span className="short-tab">{t(page === 'dlq' ? 'nav.compactDLQ' : 'nav.compactRuns')}</span>
            )}
            {page === 'dlq' && dead > 0 && <b className="dead-count">{dead > 999 ? '999+' : dead}</b>}
          </button>
        ))}
      </nav>
      {!embedded && (
        <>
          <div className="rule" />
          <div className="nav-title">{multiple ? t('nav.scope') : t('nav.current')}</div>
          {multiple && (
            <button
              type="button"
              className="nav-item svc-nav"
              onClick={() => scope(null)}
              aria-pressed={all}
            >
              <Icon name="layers" />
              <span>{t('nav.all')}</span>
              <span className="scope-count">{snapshots.length}</span>
            </button>
          )}
          {snapshots.map(({ service, title, health, error }) => (
            <button
              key={service.id}
              type="button"
              className="nav-item svc-nav"
              title={`${title} · ${service.id}`}
              aria-pressed={route.scope === service.id}
              onClick={() => (multiple ? scope(service.id) : open({ type: 'service', service }))}
            >
              <Dot value={error ? 'bad' : health?.degraded ? 'warn' : health ? 'good' : 'neutral'} />
              <span>{multiple ? service.id : title}</span>
              {error ? (
                <span className="hint-warn">{t('nav.failed')}</span>
              ) : health?.degraded ? (
                <span className="hint-warn">{t('status.degraded')}</span>
              ) : null}
            </button>
          ))}
          <div className="rail-foot">
            <button type="button" className="nav-item" onClick={() => open({ type: 'access' })}>
              <Icon name="shield" />
              {t('nav.access')}
            </button>
            <button type="button" className="nav-item" onClick={() => open({ type: 'settings' })}>
              <Icon name="sliders" />
              {t('nav.settings')}
            </button>
            <div className="footnote">JobLoom · Ops v1</div>
          </div>
        </>
      )}
    </div>
  )
}

export function role(service: Service) {
  const control = service.permissions.includes('ops:control')
  const replay = service.permissions.includes('ops:replay')
  if (!service.permissions.includes('ops:read')) return 'role.denied'
  if (service.permissions.includes('ops:dispatch'))
    return service.permissions.length === 2 ? 'role.dispatch' : 'role.withDispatch'
  if (service.permissions.includes('ops:maintenance'))
    return control || replay ? 'role.withMaintenance' : 'role.maintenance'
  if (control && replay) return 'role.full'
  if (control) return 'role.control'
  if (replay) return 'role.replay'
  return 'role.read'
}

export function Chrome() {
  const { t, fmt } = useLocale()
  const { go, open, route, visible, snapshots, layout, theme, setTheme, refresh, fetching } = useConsole()
  const embedded = layout === 'embed'
  const multiple = snapshots.length > 1
  const title = multiple ? (route.scope ?? t('nav.all')) : (snapshots[0]?.title ?? t('nav.current'))
  const roles = new Set(visible.map((s) => role(s.service)))
  const access = roles.size === 1 ? ([...roles][0] ?? 'role.read') : 'role.mixed'
  const latest = Math.max(0, ...visible.map((s) => s.at))
  return (
    <>
      {!embedded && (
        <button type="button" className="brand" onClick={() => go('overview')}>
          <Mark />
          JobLoom
        </button>
      )}
      <aside className="rail" aria-label={embedded ? t('nav.module') : t('nav.desktop')}>
        <Navigation embedded={embedded} />
      </aside>
      <header className="top">
        {!embedded && (
          <Mini
            title={t('nav.open')}
            icon="menu"
            extra="mobile-menu"
            onClick={() => open({ type: 'nav' })}
          />
        )}
        <div className="crumb">
          {!embedded && multiple && (
            <>
              <span>{t('nav.federation')}</span>
              <Icon name="right" size={14} />
            </>
          )}
          <button type="button" title={title} onClick={() => open({ type: 'scope' })}>
            <span>{title}</span>
            <Icon name="chevron" size={13} />
          </button>
        </div>
        <button
          type="button"
          className="global-search"
          title={`${t('nav.search')} (Ctrl / ⌘ K)`}
          aria-label={t('nav.search')}
          onClick={() => open({ type: 'search' })}
        >
          <Icon name="search" />
          <span>{t('nav.placeholder')}</span>
          <kbd>Ctrl K</kbd>
        </button>
        <div className="top-right">
          <button
            type="button"
            aria-label={t('app.refresh')}
            title={t('app.refresh')}
            className={`sync ${fetching ? 'loading' : ''}`}
            onClick={refresh}
          >
            <Icon name="refresh" size={16} />
            {latest > 0 && <span>{fmt.time(latest)}</span>}
          </button>
          <button
            type="button"
            className="role"
            title={t('nav.access')}
            aria-label={`${t('nav.access')}: ${t(access)}`}
            onClick={() => open({ type: 'access' })}
          >
            <Icon name={access === 'role.read' ? 'eye' : 'shield'} size={16} />
            <span>{t(access)}</span>
            <Icon name="chevron" size={13} />
          </button>
          <ThemePicker theme={theme} onChange={setTheme} />
          <Mini title={t('nav.settings')} icon="sliders" onClick={() => open({ type: 'settings' })} />
        </div>
      </header>
    </>
  )
}

export function Preferences() {
  const { t } = useLocale()
  const { layout, theme, open, setLayout, setTheme, refresh, mount } = useConsole()
  const layouts: [Layout, string, IconName][] = [
    ['embed', t('appearance.embed'), 'panel'],
    ['standalone', t('appearance.standalone'), 'grid'],
  ]
  return (
    <Dialog
      title={t('nav.settings')}
      close={() => open(null)}
      footer={
        <>
          <Button
            icon="refresh"
            onClick={() => {
              open(null)
              refresh()
            }}
          >
            {t('app.refresh')}
          </Button>
          <Button icon="check" kind="primary" onClick={() => open(null)}>
            {t('app.done')}
          </Button>
        </>
      }
    >
      <h3>{t('appearance.language')}</h3>
      <LanguagePicker />
      <h4>{t('appearance.title')}</h4>
      <ThemePicker theme={theme} onChange={setTheme} />
      <p className="soft">{t('appearance.info')}</p>
      {window.top === window.self && (
        <>
          <h4>{t('appearance.layout')}</h4>
          <div className="picker">
            {layouts.map(([id, label, icon]) => (
              <button type="button" key={id} aria-pressed={layout === id} onClick={() => setLayout(id)}>
                <Icon name={icon} />
                {label}
              </button>
            ))}
          </div>
          <p className="soft">{t('appearance.host')}</p>
        </>
      )}
      <h4>{t('nav.source')}</h4>
      <p>
        {mount.gateway ? t('nav.gateway') : t('nav.host')} {t('nav.safe')}
      </p>
      <p className="soft">{t('nav.hints')}</p>
    </Dialog>
  )
}

export function ScopeMenu() {
  const { t } = useLocale()
  const { route, go, open, snapshots } = useConsole()
  const multiple = snapshots.length > 1
  return (
    <Dialog title={multiple ? t('nav.select') : t('nav.current')} close={() => open(null)}>
      <div className="choice-list">
        {multiple && (
          <button
            type="button"
            aria-pressed={route.scope === null}
            onClick={() => go(route.page, {}, null)}
          >
            {t('nav.all')}
            {!route.scope && <Icon name="check" />}
          </button>
        )}
        {snapshots.map((s) => (
          <button
            key={s.service.id}
            type="button"
            aria-pressed={route.scope === s.service.id}
            onClick={() =>
              multiple ? go(route.page, {}, s.service.id) : open({ type: 'service', service: s.service })
            }
          >
            <div>
              <b>{multiple ? s.service.id : s.title}</b>
              <small>
                {s.title} · {t(role(s.service))}
              </small>
            </div>
            {route.scope === s.service.id ? <Icon name="check" /> : <Icon name="right" />}
          </button>
        ))}
      </div>
      <p className="soft">{t('nav.scopeHelp')}</p>
    </Dialog>
  )
}

export function Credentials({
  change,
  hasToken = false,
}: {
  change: (value: string) => void
  hasToken?: boolean
}) {
  const { t } = useLocale()
  const {
    register,
    handleSubmit,
    reset,
    formState: { errors },
  } = useForm<{ credential: string }>()
  return (
    <form
      onSubmit={handleSubmit(({ credential }) => {
        reset()
        change(credential.trim())
      })}
    >
      <label className="field" htmlFor="credential">
        {t('auth.token')}
        <span className="local-search full">
          <Input
            id="credential"
            type="password"
            maxLength={8192}
            autoComplete="off"
            {...register('credential', { required: true, validate: (v) => !!v.trim() })}
          />
        </span>
      </label>
      {errors.credential && <p className="inline-error">{t('auth.invalid')}</p>}
      <p className="soft">{t('auth.note')}</p>
      <div className="actions">
        <Button kind="primary" submit>
          {hasToken ? t('auth.replace') : t('auth.connect')}
        </Button>
        {hasToken && <Button onClick={() => change('')}>{t('auth.clear')}</Button>}
      </div>
    </form>
  )
}

const permLabels = {
  'ops:read': 'perm.read',
  'ops:control': 'perm.control',
  'ops:replay': 'perm.replay',
  'ops:maintenance': 'perm.maintenance',
  'ops:dispatch': 'perm.dispatch',
} as const

export function Access() {
  const { t } = useLocale()
  const { snapshots, open, changeIdentity, hasToken } = useConsole()
  return (
    <Dialog title={t('nav.access')} close={() => open(null)}>
      <p>{t('role.help')}</p>
      <dl className="facts">
        {snapshots.map(({ service, title }) => (
          <div key={service.id}>
            <dt>
              {service.id} · {title}
            </dt>
            <dd>
              <div>{t(role(service))}</div>
              {service.permissions.length > 0 && (
                <div className="perm-tags">
                  {service.permissions.map((perm) => (
                    <Badge key={perm} variant="secondary">
                      {t(permLabels[perm])}
                    </Badge>
                  ))}
                </div>
              )}
            </dd>
          </div>
        ))}
      </dl>
      <Credentials change={changeIdentity} hasToken={hasToken} />
    </Dialog>
  )
}
