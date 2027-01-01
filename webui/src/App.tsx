import { QueryClient, QueryClientProvider, useIsFetching, useQueryClient } from '@tanstack/react-query'
import {
  createMemoryHistory,
  createRootRouteWithContext,
  createRoute,
  createRouter,
  Outlet,
  RouterProvider,
  useLocation,
  useNavigate,
} from '@tanstack/react-router'
import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { Toaster, toast } from 'sonner'
import { Chrome, Credentials } from './Chrome'
import { ConfigsPage } from './Configs'
import { authority, type Change, commit } from './commands'
import { ConsoleContext, type ConsoleState, type Overlay, useConsole } from './context'
import { connect, type Mount, permitted, problem, type Theme } from './data'
import type { Page, Route } from './domain'
import { LanguagePicker, LocaleProvider, useLocale } from './i18n'
import { Mark } from './icons'
import { Lists } from './Lists'
import { Overlays } from './Overlays'
import { Overview } from './Overview'
import { currentCallback, currentPreview, useSnapshots } from './queries'
import { Button, Issue, Loading } from './ui'

interface Identity {
  mount: Mount
  hasToken: boolean
  changeIdentity: (value: string) => void
}
const paths = {
  overview: '/',
  jobs: '/jobs',
  queues: '/queues',
  dlq: '/dlq',
  runs: '/runs',
  schedules: '/schedules',
  workers: '/workers',
  configs: '/configs',
} as const
const initial: Route = { page: 'overview', filters: {}, scope: null }

declare module '@tanstack/react-router' {
  interface HistoryState {
    view?: Route
  }
}

function useAppearance(theme: Theme, layout: Mount['layout'], enabled = true) {
  const [tone, setTone] = useState<'light' | 'dark'>('light')
  useLayoutEffect(() => {
    if (!enabled) return
    const preferred = matchMedia('(prefers-color-scheme: dark)')
    const apply = () => {
      const value = theme === 'auto' ? (preferred.matches ? 'dark' : 'light') : theme
      document.documentElement.dataset.tone = value
      document.documentElement.dataset.layout = layout
      setTone(value)
    }
    apply()
    preferred.addEventListener('change', apply)
    return () => preferred.removeEventListener('change', apply)
  }, [theme, layout, enabled])
  return tone
}

function Workspace() {
  const { t } = useLocale()
  const { mount, hasToken, changeIdentity }: Identity = rootRoute.useRouteContext()
  const [layout, setLayout] = useState(mount.layout)
  const [theme, setTheme] = useState(mount.theme)
  const tone = useAppearance(theme, layout)
  const navigate = useNavigate()
  const route = useLocation({ select: (l) => l.state.view ?? initial })
  const [overlay, setOverlay] = useState<Overlay | null>(null)
  const [busy, setBusy] = useState(false)
  const [revision, setRevision] = useState(0)
  // Survive closing a drawer, but not a change of caller. Never retain input.
  const [pendingDispatches] = useState<ConsoleState['pendingDispatches']>(() => new Map())
  const body = useRef<HTMLElement>(null)
  const submitting = useRef(false)
  const snapshots = useSnapshots(mount.services)
  const visible = route.scope ? snapshots.filter((s) => s.service.id === route.scope) : snapshots
  const queries = useQueryClient()
  const fetching = useIsFetching() > 0
  const title = t(`page.${route.page}`)
  useEffect(() => {
    document.title = `${title} · JobLoom`
  }, [title])
  useEffect(() => {
    function shortcut(e: KeyboardEvent) {
      if (
        e.defaultPrevented ||
        e.repeat ||
        e.isComposing ||
        e.altKey ||
        e.shiftKey ||
        e.key.toLowerCase() !== 'k' ||
        !(e.ctrlKey || e.metaKey)
      )
        return
      if (
        overlay ||
        submitting.current ||
        e.target instanceof HTMLInputElement ||
        e.target instanceof HTMLSelectElement
      )
        return
      e.preventDefault()
      setOverlay({ type: 'search' })
    }
    document.addEventListener('keydown', shortcut)
    return () => document.removeEventListener('keydown', shortcut)
  }, [overlay])

  const go: ConsoleState['go'] = (page, filters = {}, scope = route.scope) => {
    if (submitting.current || (scope && !mount.services.some((s) => s.id === scope))) return
    if (body.current) body.current.scrollTop = 0
    setOverlay(null)
    setRevision((v) => v + 1)
    void navigate({ to: paths[page], state: { view: { page, filters, scope } }, replace: true })
  }
  const open: ConsoleState['open'] = (item) => {
    if (!submitting.current) setOverlay(item)
  }
  function refresh() {
    if (!submitting.current) void queries.invalidateQueries()
  }
  function canConfirm(change: Change) {
    const service = authority(change)
    const s = visible.find((s) => s.service === service)
    if (!s || !permitted(service, change.action)) return false
    if ('target' in change)
      return change.target.kind !== 'schedule' || currentCallback(queries, service, change.target.item.id)
    return !!s.health && !s.health.degraded && !s.error && !!s.queues && currentPreview(queries, change)
  }
  async function confirm(change: Change) {
    if (submitting.current || overlay?.type !== 'confirm' || change !== overlay.change) return
    const service = authority(change)
    if (!canConfirm(change)) {
      setOverlay(null)
      toast.error(t('change.wrongService'))
      return
    }
    // A React state update alone leaves a double-click window. Acquire the
    // in-page guard synchronously before the first await. Never retry writes.
    submitting.current = true
    setBusy(true)
    try {
      const outcome = await commit(change)
      setOverlay(outcome)
      if (outcome.type === 'detail')
        toast.success(t(change.action === 'triggerScheduleNow' ? 'detail.accepted' : 'change.success'))
    } catch (error) {
      setOverlay({ type: 'error', error, change })
    } finally {
      setRevision((n) => n + 1)
      setBusy(false)
      submitting.current = false
      void queries.invalidateQueries({ queryKey: [service.id] })
    }
  }
  const state: ConsoleState = {
    mount,
    layout,
    theme,
    setLayout,
    setTheme,
    route,
    snapshots,
    visible,
    revision,
    pendingDispatches,
    overlay,
    busy,
    fetching,
    hasToken,
    changeIdentity,
    go,
    open,
    refresh,
    notify: (message) => toast(message),
    canConfirm,
    confirm,
  }
  return (
    <ConsoleContext.Provider value={state}>
      <div className="frame">
        <button className="skip" type="button" onClick={() => body.current?.focus()}>
          {t('app.skip')}
        </button>
        <Chrome />
        <main ref={body} tabIndex={-1} className="sheet">
          <Outlet />
        </main>
      </div>
      <Overlays />
      <Toaster theme={tone} position="bottom-center" containerAriaLabel={t('app.notifications')} />
    </ConsoleContext.Provider>
  )
}

function InventoryPage({ page }: { page: Exclude<Page, 'overview' | 'configs'> }) {
  const { revision, route } = useConsole()
  const navigation = useLocation({ select: (l) => l.state.__TSR_key })
  if (route.page !== page) return null
  // Keep the originating preview cursor mounted while reconciling a replay.
  return <Lists page={page} key={page === 'dlq' ? navigation : revision} />
}

const rootRoute = createRootRouteWithContext<Identity>()({ component: Workspace })
function listing(page: Exclude<Page, 'overview' | 'configs'>) {
  return createRoute({
    getParentRoute: () => rootRoute,
    path: paths[page],
    component: () => <InventoryPage page={page} />,
  })
}
const routeTree = rootRoute.addChildren([
  createRoute({ getParentRoute: () => rootRoute, path: '/', component: Overview }),
  listing('schedules'),
  listing('runs'),
  listing('jobs'),
  listing('queues'),
  listing('dlq'),
  listing('workers'),
  createRoute({ getParentRoute: () => rootRoute, path: paths.configs, component: ConfigsPage }),
])
function RenderError() {
  const { t } = useLocale()
  return (
    <div className="welcome">
      <h2>{t('app.invalid')}</h2>
      <Button onClick={() => location.reload()}>{t('app.reload')}</Button>
    </div>
  )
}

function Session(identity: Identity) {
  const [client] = useState(
    () =>
      new QueryClient({
        defaultOptions: {
          queries: {
            retry: false,
            refetchOnWindowFocus: false,
            refetchOnReconnect: false,
            networkMode: 'always',
            staleTime: 5000,
          },
        },
      }),
  )
  // Every mount owns its own history, API identity and query cache. Do not
  // consume the host's hash, rewrite its search params or retain its token.
  const [router] = useState(() =>
    createRouter({
      routeTree,
      context: identity,
      history: createMemoryHistory({ initialEntries: ['/'] }),
      defaultErrorComponent: RenderError,
      defaultNotFoundComponent: RenderError,
    }),
  )
  useEffect(
    () => () => {
      client.clear()
      toast.dismiss()
    },
    [client],
  )
  return (
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  )
}

type Connection = { mount: Mount } | { error: unknown }
function Bootstrap({ token, changeIdentity }: { token: string; changeIdentity: (value: string) => void }) {
  const { t } = useLocale()
  const [connection, set] = useState<Connection>()
  const start = new URLSearchParams(location.search).get('theme')
  useAppearance(
    start === 'dark' || start === 'light' ? start : 'auto',
    'standalone',
    !connection || 'error' in connection,
  )
  useEffect(() => {
    const abort = new AbortController()
    void connect(new URL(location.href), token, abort.signal)
      .then((mount) => {
        if (!abort.signal.aborted) set({ mount })
      })
      .catch((error) => {
        if (!abort.signal.aborted) set({ error })
      })
    return () => abort.abort()
  }, [token])
  useEffect(() => {
    if (!connection || 'error' in connection) document.title = `${t('app.title')} · JobLoom`
  }, [connection, t])
  if (connection && 'mount' in connection)
    return <Session mount={connection.mount} hasToken={!!token} changeIdentity={changeIdentity} />
  const auth = connection && ['unauthorized', 'forbidden'].includes(problem(connection.error))
  return (
    <main className="welcome">
      <div className="welcome-head">
        <Mark />
        <strong>JobLoom</strong>
        <LanguagePicker />
      </div>
      {!connection ? (
        <Loading />
      ) : (
        <>
          <h1>{t(auth ? 'auth.login' : 'auth.config')}</h1>
          <Issue error={connection.error} />
          {(auth || token) && <Credentials change={changeIdentity} hasToken={!!token} />}
          {!auth && (
            <Button icon="refresh" onClick={() => changeIdentity(token)}>
              {t('auth.retry')}
            </Button>
          )}
        </>
      )}
    </main>
  )
}

export function App() {
  const [{ token, generation }, set] = useState({ token: '', generation: 0 })
  return (
    <LocaleProvider>
      <Bootstrap
        key={generation}
        token={token}
        changeIdentity={(value) => set({ token: value, generation: generation + 1 })}
      />
    </LocaleProvider>
  )
}
