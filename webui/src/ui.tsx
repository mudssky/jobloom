import type { RunView } from 'jobloom'
import { type ReactNode, useState } from 'react'
import { Button as BaseButton } from '@/components/ui/button'
import { DialogContent, DialogRoot, DialogTitle } from '@/components/ui/dialog'
import { actions, authority, type Change, destructive } from './commands'
import { useConsole } from './context'
import { permitted, problem } from './data'
import { type Entity, runStats, type Status, tone } from './domain'
import { useLocale } from './i18n'
import { Icon, type IconName } from './icons'

interface ButtonProps {
  children: ReactNode
  icon?: IconName
  onClick?: () => void
  kind?: string
  disabled?: boolean
  title?: string
  submit?: boolean
  form?: string
}
export function Button({ children, icon, onClick, kind = '', disabled, title, submit, form }: ButtonProps) {
  const variant = kind.includes('danger-outline')
    ? 'dangerOutline'
    : kind.includes('danger')
      ? 'destructive'
      : kind.includes('primary')
        ? 'default'
        : kind.includes('ghost')
          ? 'ghost'
          : 'outline'
  return (
    <BaseButton
      type={submit ? 'submit' : 'button'}
      form={form}
      className={kind}
      variant={variant}
      size={kind.includes('compact') ? 'sm' : 'default'}
      onClick={onClick}
      title={title}
      disabled={disabled}
    >
      {icon && <Icon name={icon} size={16} />}
      {children}
    </BaseButton>
  )
}

export function Mini({
  icon,
  title,
  onClick,
  extra = '',
}: {
  icon: IconName
  title: string
  onClick: () => void
  extra?: string
}) {
  return (
    <BaseButton
      type="button"
      variant="icon"
      size="icon"
      className={extra}
      aria-label={title}
      title={title}
      onClick={onClick}
    >
      <Icon name={icon} size={18} />
    </BaseButton>
  )
}
export function Link({ children, onClick }: { children: ReactNode; onClick: () => void }) {
  return (
    <BaseButton type="button" variant="link" size="plain" onClick={onClick}>
      {children}
      <Icon name="right" size={14} />
    </BaseButton>
  )
}

export function ChangeButton({
  change,
  compact,
  primary,
  disabled,
}: {
  change: Change
  compact?: boolean
  primary?: boolean
  disabled?: boolean
}) {
  const { busy, open, overlay, canConfirm } = useConsole()
  const service = authority(change)
  const allowed = permitted(service, change.action)
  const { t } = useLocale()
  const icon = actions[change.action]
  const label = t(`action.${change.action}`)
  const caption = compact ? t(`short.${change.action}`) : label
  const size = change.action === 'replayDeadJobs' ? change.targets.length : undefined
  const ready = canConfirm(change)
  return (
    <Button
      icon={icon}
      disabled={busy || !ready || disabled || size === 0}
      title={!allowed ? t('app.off') : !ready ? t('governance.unready') : label}
      kind={[
        compact ? 'compact' : '',
        destructive(change.action) ? 'danger-outline' : primary ? 'primary' : '',
      ].join(' ')}
      onClick={() =>
        open({ type: 'confirm', change, back: overlay?.type === 'detail' ? overlay.target : undefined })
      }
    >
      {caption}
      {size ? ` (${size})` : ''}
    </Button>
  )
}

export function Dot({ value }: { value: string }) {
  return <i className={`dot ${value}`} aria-hidden="true" />
}

export function Pill({ status }: { status: Status }) {
  const { t } = useLocale()
  return (
    <span className={`pill ${tone(status)}`}>
      <Dot value={tone(status)} />
      {t(`status.${status}`)}
    </span>
  )
}

export function Identity({
  title,
  sub,
  target,
  mono = false,
}: {
  title: string
  sub: string
  target: Entity
  mono?: boolean
}) {
  const { open } = useConsole()
  return (
    <button
      type="button"
      className="identity"
      title={`${title} · ${sub}`}
      onClick={() => open({ type: 'detail', target })}
    >
      <span className={mono ? 'mono' : ''}>{title}</span>
      <small>{sub}</small>
    </button>
  )
}

export function Title({ subtitle, children }: { subtitle: ReactNode; children?: ReactNode }) {
  const { route } = useConsole()
  const { t } = useLocale()
  return (
    <div className="page-head" data-page={route.page}>
      <div>
        <h1>{t(`page.${route.page}`)}</h1>
        <div className="subtitle">{subtitle}</div>
      </div>
      {children}
    </div>
  )
}

export function PanelTitle({ label, children }: { label: string; children?: ReactNode }) {
  return (
    <div className="panel-title">
      <h2>{label}</h2>
      {children}
    </div>
  )
}

export function Progress({ row }: { row: RunView }) {
  const { fmt } = useLocale()
  const { done, percent } = runStats(row, 0)
  const width = (n: number) => `${Math.max(0, Math.min(100, (n / row.total_items) * 100))}%`
  return (
    <div className="progress">
      <div className="bar" aria-hidden="true">
        <i style={{ width: width(row.completed_items) }} />
        <i className="part-bad" style={{ width: width(row.failed_items) }} />
        <i className="part-cancel" style={{ width: width(row.cancelled_items) }} />
      </div>
      <div className="progress-label">
        <span>
          {fmt.number(done)} / {fmt.number(row.total_items)}
        </span>
        <strong>{percent}%</strong>
      </div>
    </div>
  )
}

export function Facts({ items }: { items: readonly (readonly [string, ReactNode])[] }) {
  return (
    <dl className="facts">
      {items.map(([title, value]) => (
        <div key={title}>
          <dt>{title}</dt>
          <dd>{value ?? '—'}</dd>
        </div>
      ))}
    </dl>
  )
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="empty">
      <Icon name="inbox" size={24} />
      <strong>{title}</strong>
      {children}
    </div>
  )
}

export function Issue({ error, retry, name }: { error: unknown; retry?: () => void; name?: string }) {
  const code = problem(error)
  const { t } = useLocale()
  return (
    <div role="alert" className="inline-error">
      {name && <strong>{name} · </strong>}
      {t(`error.${code}`)} <code>{code}</code>
      {retry && <Link onClick={retry}>{t('app.reload')}</Link>}
    </div>
  )
}

export function Loading() {
  const { t } = useLocale()
  return (
    <div role="status" className="skeleton">
      <span>{t('app.loading')}</span>
      <i />
    </div>
  )
}

export function Select({
  label,
  value,
  options,
  onChange,
  small = false,
}: {
  label: string
  value: string
  options: readonly (readonly [string, string])[]
  onChange: (value: string) => void
  small?: boolean
}) {
  return (
    <label className={`select ${small ? 'small' : ''}`}>
      <select aria-label={label} value={value} onChange={(e) => onChange(e.target.value)}>
        {options.map(([key, caption]) => (
          <option key={key} value={key}>
            {caption}
          </option>
        ))}
      </select>
      <Icon name="chevron" size={14} />
    </label>
  )
}

/** Radix Dialog manages focus trapping, ARIA roles and portal layering so
 * nested shadcn Select popovers and toasts always stack above modal shells. */
export function Dialog({
  title,
  children,
  footer,
  kind = '',
  close,
  locked = false,
  dismissOnBackdrop = true,
}: {
  title: string
  children: ReactNode
  footer?: ReactNode
  kind?: string
  close: () => void
  locked?: boolean
  dismissOnBackdrop?: boolean
}) {
  const { t } = useLocale()
  return (
    <DialogRoot
      open
      onOpenChange={(open) => {
        if (!open && !locked) close()
      }}
    >
      <DialogContent
        className={kind}
        onEscapeKeyDown={(event) => {
          if (locked) event.preventDefault()
        }}
        onPointerDownOutside={(event) => {
          if (locked || !dismissOnBackdrop) event.preventDefault()
        }}
        onInteractOutside={(event) => {
          if (locked || !dismissOnBackdrop) event.preventDefault()
        }}
      >
        <div className="dialog-head">
          <DialogTitle>{title}</DialogTitle>
          {!locked && <Mini title={t('app.close')} icon="x" onClick={close} />}
        </div>
        <div className="dialog-body">{children}</div>
        {footer && <div className="dialog-foot">{footer}</div>}
      </DialogContent>
    </DialogRoot>
  )
}

export function usePager(onChange?: () => void) {
  const { t } = useLocale()
  const [stack, set] = useState<string[]>([])
  const cursor = stack.at(-1)
  function controls(next?: string) {
    if (!stack.length && !next) return null
    const repeated = !!next && stack.includes(next)
    return (
      <div className="pager">
        <Button
          disabled={!stack.length}
          onClick={() => {
            onChange?.()
            set(stack.slice(0, -1))
          }}
        >
          {t('app.previous')}
        </Button>
        <span>{t('app.page', { page: stack.length + 1 })}</span>
        <Button
          disabled={!next || repeated}
          onClick={() => {
            if (next) {
              onChange?.()
              set([...stack, next])
            }
          }}
        >
          {t('app.next')}
        </Button>
        {repeated && <span className="negative">{t('app.cursorLoop')}</span>}
      </div>
    )
  }
  return { cursor, controls }
}
