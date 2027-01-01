import type { DeadJobView, DispatchScheduleRequest } from 'jobloom'
import { createContext, useContext } from 'react'
import type { Change, Outcome } from './commands'
import type { Layout, Mount, Service, Theme } from './data'
import type { Entity, Filters, Page, Route, Snapshot } from './domain'

export type Overlay =
  | { type: 'scope' | 'nav' | 'settings' | 'access' | 'search' }
  | { type: 'service'; service: Service }
  | { type: 'history'; service: Service; item: DeadJobView }
  | { type: 'dispatch'; service: Service; id?: string }
  | { type: 'attempts'; service: Service; id: string }
  | { type: 'confirm'; change: Change; back?: Entity }
  | { type: 'error'; error: unknown; change: Change }
  | Outcome

export interface ConsoleState {
  mount: Mount
  layout: Layout
  theme: Theme
  route: Route
  snapshots: Snapshot[]
  visible: Snapshot[]
  revision: number
  pendingDispatches: Map<string, DispatchScheduleRequest>
  overlay: Overlay | null
  busy: boolean
  fetching: boolean
  hasToken: boolean
  setTheme: (value: Theme) => void
  setLayout: (value: Layout) => void
  changeIdentity: (value: string) => void
  go: (page: Page, filters?: Filters, scope?: string | null) => void
  open: (item: Overlay | null) => void
  refresh: () => void
  notify: (message: string) => void
  canConfirm: (change: Change) => boolean
  confirm: (change: Change) => void
}

export const ConsoleContext = createContext<ConsoleState | null>(null)
export function useConsole() {
  const value = useContext(ConsoleContext)
  if (!value) throw new Error('Console context missing')
  return value
}
