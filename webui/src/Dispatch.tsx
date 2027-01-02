import { useQuery, useQueryClient } from '@tanstack/react-query'
import {
  type DeclareScheduleRequest,
  JobLoomApiError,
  normalizeTimezone,
  type ScheduleDefinition,
  type ScheduleDelivery,
  scheduleTimezones,
  validCronExpression,
} from 'jobloom'
import { useRef, useState } from 'react'
import { Input } from '@/components/ui/input'
import { useConsole } from './context'
import { Deliveries } from './DispatchHistory'
import { problem, type Service } from './data'
import { canDispatch, declaration, newIntent, validId } from './dispatch'
import { scheduleState, timeZone } from './domain'
import { type Key, useLocale } from './i18n'
import { Button, Dialog, Facts, Issue, Loading, Pill } from './ui'

type Target = { service: Service; id: string }
type Source = { definition?: ScheduleDefinition }
type Action =
  { kind: 'now' | 'pause' | 'resume' | 'retire' } | { kind: 'declare'; request: DeclareScheduleRequest }
type Review = Source & { action: Action }

export function Dispatch({ service, id }: { service: Service; id?: string }) {
  return id ? <Inspector service={service} id={id} /> : <Lookup service={service} />
}

function Lookup({ service }: { service: Service }) {
  const { t } = useLocale()
  const { open } = useConsole()
  const [id, setId] = useState('')
  return (
    <Dialog title={t('dispatch.find')} close={() => open(null)}>
      <p className="soft">{t('dispatch.findHint')}</p>
      <form
        className="dispatch-draft"
        onSubmit={(e) => {
          e.preventDefault()
          if (validId(id)) open({ type: 'dispatch', service, id })
        }}
      >
        <b>{service.id}</b>
        <label htmlFor="dispatch-id">
          {t('dispatch.id')}
          <Input
            variant="field"
            id="dispatch-id"
            autoComplete="off"
            value={id}
            onChange={(e) => setId(e.target.value)}
            required
          />
        </label>
        <Button kind="primary" icon="search" disabled={!validId(id)} submit>
          {t('dispatch.lookup')}
        </Button>
      </form>
    </Dialog>
  )
}

function declarationName(definition?: ScheduleDefinition): Key {
  if (!definition) return 'dispatch.create'
  return definition.deleted ? 'dispatch.recreate' : 'dispatch.replace'
}

function actionName(action: Action, definition?: ScheduleDefinition): Key {
  return action.kind === 'declare' ? declarationName(definition) : `dispatch.${action.kind}`
}

function TargetFacts({
  service,
  id,
  definition,
  request,
}: Target & Source & { request?: DeclareScheduleRequest }) {
  const { t } = useLocale()
  const calendar = request ?? definition?.schedule
  return (
    <Facts
      items={[
        [t('change.target'), service.id],
        [t('dispatch.id'), <code key="id">{id}</code>],
        [t('dispatch.revision'), String(definition?.revision ?? 0)],
        [t('dispatch.name'), calendar?.name],
        [t('detail.queue'), request?.queue ?? definition?.queue],
        [t('detail.jobType'), request?.job_type ?? definition?.job_type],
        [
          t('detail.trigger'),
          calendar?.cron_expr ??
            (calendar?.interval_seconds
              ? t('dispatch.seconds', { n: calendar.interval_seconds })
              : undefined),
        ],
        [t('detail.zone'), calendar?.timezone],
        [
          t('detail.mode'),
          calendar?.mode === 'cas' ? 'CAS' : calendar?.mode === 'leader' ? t('status.leader') : undefined,
        ],
      ]}
    />
  )
}

// Never read prior input or put a draft in a query, navigation state or
// mutation cache. Replacing either part of the target removes the textarea.
function Editor({
  service,
  id,
  definition,
  review,
  cancel,
}: Target &
  Source & {
    review: (action: Action) => void
    cancel: () => void
  }) {
  const { t } = useLocale()
  const s = definition?.schedule
  const [cron, setCron] = useState(!!s?.cron_expr)
  const [queue, setQueue] = useState(definition?.queue ?? '')
  const [type, setType] = useState(definition?.job_type ?? '')
  const [error, setError] = useState<Key>()
  return (
    <Dialog
      kind="drawer"
      title={t(declarationName(definition))}
      close={cancel}
      dismissOnBackdrop={false}
      footer={
        <>
          <Button onClick={cancel}>{t('app.back')}</Button>
          <Button submit form="declaration" kind="primary">
            {t('dispatch.review')}
          </Button>
        </>
      }
    >
      <div className="detail-header">
        <b>
          {service.id} · {id}
        </b>
        <small>
          {t('dispatch.revision')} {definition?.revision ?? 0}
        </small>
      </div>
      <form
        className="dispatch-draft"
        id="declaration"
        autoComplete="off"
        onSubmit={(e) => {
          e.preventDefault()
          const request = declaration(new FormData(e.currentTarget), id, definition?.revision ?? 0)
          if (typeof request === 'string') return setError(request)
          review({ kind: 'declare', request })
        }}
      >
        <label htmlFor="dispatch-name">
          {t('dispatch.name')}
          <Input variant="field" id="dispatch-name" name="name" required defaultValue={s?.name ?? id} />
        </label>
        <div className="dispatch-pair">
          <label htmlFor="dispatch-queue">
            {t('detail.queue')}
            <Input
              variant="field"
              id="dispatch-queue"
              name="queue"
              required
              value={queue}
              onChange={(e) => setQueue(e.target.value)}
            />
          </label>
          <label htmlFor="dispatch-jobType">
            {t('detail.jobType')}
            <Input
              variant="field"
              id="dispatch-jobType"
              name="job_type"
              required
              value={type}
              onChange={(e) => setType(e.target.value)}
            />
          </label>
        </div>
        <div className="dispatch-pair">
          <label>
            {t('detail.trigger')}
            <select value={cron ? 'cron' : 'interval'} onChange={(e) => setCron(e.target.value === 'cron')}>
              <option value="interval">{t('dispatch.interval')}</option>
              <option value="cron">Cron</option>
            </select>
          </label>
          {cron ? (
            <label htmlFor="dispatch-cron">
              {t('dispatch.cron')}
              <Input
                variant="field"
                id="dispatch-cron"
                required
                name="cron_expr"
                defaultValue={s?.cron_expr ?? ''}
                placeholder="0 * * * *"
              />
            </label>
          ) : (
            <label htmlFor="dispatch-intervalSeconds">
              {t('dispatch.intervalSeconds')}
              <Input
                variant="field"
                id="dispatch-intervalSeconds"
                name="interval_seconds"
                type="number"
                min={1}
                max={2147483647}
                required
                defaultValue={s?.interval_seconds ?? 3600}
              />
            </label>
          )}
        </div>
        <div className="dispatch-pair">
          <label htmlFor="dispatch-zone">
            {t('detail.zone')}
            <Input
              variant="field"
              id="dispatch-zone"
              name="timezone"
              list="dispatch-timezones"
              aria-describedby="zone-hint"
              spellCheck={false}
              required
              defaultValue={s?.timezone ?? 'UTC'}
            />
            <datalist id="dispatch-timezones">
              {scheduleTimezones.map((zone) => (
                <option key={zone} value={zone} />
              ))}
            </datalist>
          </label>
          <label>
            {t('detail.mode')}
            <select name="mode" defaultValue={s?.mode ?? 'cas'}>
              <option value="cas">CAS</option>
              <option value="leader">{t('status.leader')}</option>
            </select>
          </label>
        </div>
        <small id="zone-hint">{t('dispatch.zoneHint', { zone: timeZone })}</small>
        <label>
          {t('dispatch.input')}
          <textarea
            key={JSON.stringify([queue, type])}
            name="input"
            required
            rows={4}
            autoComplete="off"
            autoCapitalize="off"
            spellCheck={false}
            placeholder="{}"
            aria-describedby="input-hint"
          />
        </label>
        <small id="input-hint">{t('dispatch.inputHint')}</small>
        {error && (
          <div className="inline-error" role="alert">
            {t(error)}
          </div>
        )}
      </form>
    </Dialog>
  )
}

function Confirmation({
  service,
  id,
  action,
  definition,
  ready,
  busy,
  confirm,
  cancel,
}: Target &
  Review & {
    ready: boolean
    busy: boolean
    confirm: () => void
    cancel: () => void
  }) {
  const { t } = useLocale()
  const label = actionName(action, definition)
  const request = action.kind === 'declare' ? action.request : undefined
  return (
    <Dialog
      title={t('change.ask', { action: t(label) })}
      close={cancel}
      locked={busy}
      dismissOnBackdrop={false}
      footer={
        <>
          <Button onClick={cancel} disabled={busy}>
            {t('app.back')}
          </Button>
          <Button
            onClick={confirm}
            kind={action.kind === 'retire' ? 'danger' : 'primary'}
            disabled={!ready || busy}
          >
            {busy ? t('change.pending') : t('change.confirm', { action: t(label) })}
          </Button>
        </>
      }
    >
      <TargetFacts service={service} id={id} definition={definition} request={request} />
      <p className="soft">
        {t(
          action.kind === 'declare'
            ? definition?.deleted
              ? 'dispatch.tombstoneHint'
              : 'dispatch.replaceHint'
            : `dispatch.${action.kind}Hint`,
        )}
      </p>
      {!ready && !busy && (
        <p role="alert" className="warn">
          {t('dispatch.changed')}
        </p>
      )}
    </Dialog>
  )
}

function Inspector({ service, id }: Target) {
  const { t, fmt } = useLocale()
  const { visible, open, pendingDispatches } = useConsole()
  const client = useQueryClient()
  const key = JSON.stringify([service.id, id])
  const pending = pendingDispatches.get(key)
  const queryKey = [service.id, 'definition', id]
  const q = useQuery({
    queryKey,
    queryFn: ({ signal }) => service.call(signal, 'listScheduleDefinitions', { id }),
    refetchOnMount: 'always',
  })
  const definition = q.isSuccess ? q.data.definitions[0] : undefined
  const s = definition?.schedule
  const [editor, setEditor] = useState<Source>()
  const [review, setReview] = useState<Review>()
  const [failure, setFailure] = useState<unknown>()
  const [notice, setNotice] = useState<'ok' | ScheduleDelivery>()
  const [busy, setBusy] = useState(false)
  const lock = useRef(false)
  const snapshot = visible.find((row) => row.service === service)
  const authorized = canDispatch(snapshot)
  const ready =
    !busy && authorized && q.isSuccess && !q.isFetching && !pending && definition?.kind !== 'callback'
  const current = ready && review?.definition?.revision === definition?.revision
  const close = () => open(null)
  const received = (row: ScheduleDelivery) => {
    pendingDispatches.delete(key)
    setFailure(undefined)
    setNotice(row)
  }
  const ask = (action: Action) => {
    setNotice(undefined)
    setReview({ action, definition })
  }
  async function submit() {
    if (!review || !current || lock.current || !canDispatch(snapshot) || pendingDispatches.has(key)) return
    const state = client.getQueryState(queryKey)
    if (
      state?.status !== 'success' ||
      state.isInvalidated ||
      state.fetchStatus !== 'idle' ||
      state.data !== q.data
    )
      return
    lock.current = true
    setBusy(true)
    const { action } = review
    const target = { id, expected_revision: review.definition?.revision ?? 0 }
    try {
      switch (action.kind) {
        case 'declare':
          await service.call(undefined, 'declareSchedule', action.request)
          break
        case 'retire':
          await service.call(undefined, 'unregisterSchedule', target)
          break
        case 'pause':
        case 'resume':
          await service.call(undefined, 'setSchedulePaused', { ...target, paused: action.kind === 'pause' })
          break
        case 'now': {
          const request = { ...target, request_id: newIntent() }
          pendingDispatches.set(key, request)
          received(await service.call(undefined, 'dispatchScheduleNow', request))
          break
        }
      }
      if (action.kind !== 'now') setNotice('ok')
    } catch (error) {
      if (
        action.kind === 'now' &&
        error instanceof JobLoomApiError &&
        error.status >= 400 &&
        error.status < 500 &&
        error.code !== 'outcome_unknown'
      ) {
        pendingDispatches.delete(key)
      }
      setFailure(error)
    } finally {
      setReview(undefined)
      // Invalidate the original authority, even after a conflict. Never
      // automatically rebase or resubmit the just-reviewed revision.
      await client.invalidateQueries({ queryKey: [service.id] })
      setBusy(false)
      lock.current = false
    }
  }
  if (editor)
    return (
      <Editor
        service={service}
        id={id}
        definition={editor.definition}
        cancel={() => setEditor(undefined)}
        review={(action) => {
          setEditor(undefined)
          setReview({ action, definition: editor.definition })
        }}
      />
    )
  if (review)
    return (
      <Confirmation
        service={service}
        id={id}
        {...review}
        busy={busy}
        ready={current}
        cancel={() => setReview(undefined)}
        confirm={() => void submit()}
      />
    )
  const conflict = failure instanceof JobLoomApiError && failure.status === 409
  const live = definition?.kind === 'enqueue' && s
  const calendarIssue =
    live && !normalizeTimezone(s.timezone)
      ? 'dispatch.unknownZone'
      : live && s.cron_expr && !validCronExpression(s.cron_expr)
        ? 'dispatch.badCron'
        : undefined
  const writable = authorized && q.isSuccess && definition?.kind !== 'callback'
  return (
    <Dialog
      kind="drawer"
      title={t('dispatch.title')}
      close={close}
      locked={busy}
      footer={
        failure ? (
          <Button
            icon="refresh"
            disabled={busy}
            onClick={() => {
              setFailure(undefined)
              void q.refetch()
            }}
          >
            {t('change.resolve')}
          </Button>
        ) : writable ? (
          <>
            {live && (
              <Button kind="danger-outline" disabled={!ready} onClick={() => ask({ kind: 'retire' })}>
                {t('dispatch.retire')}
              </Button>
            )}
            {live && (
              <Button disabled={!ready} onClick={() => ask({ kind: s.paused ? 'resume' : 'pause' })}>
                {t(s.paused ? 'dispatch.resume' : 'dispatch.pause')}
              </Button>
            )}
            {live && s.enabled && (
              <Button
                icon="play"
                kind="primary"
                disabled={!ready || !!calendarIssue}
                onClick={() => ask({ kind: 'now' })}
              >
                {t('dispatch.now')}
              </Button>
            )}
            {!live && (
              <Button kind="primary" disabled={!ready} onClick={() => setEditor({ definition })}>
                {t(declarationName(definition))}
              </Button>
            )}
          </>
        ) : (
          <Button onClick={close}>{t('app.done')}</Button>
        )
      }
    >
      <div className="detail-header">
        <div className="svc-line">
          {service.id} · {snapshot?.title}
        </div>
        <div className="title-line">
          <h3>{s?.name ?? id}</h3>
          {s ? (
            <Pill status={scheduleState(s)} />
          ) : (
            definition?.deleted && <b className="warn">{t('dispatch.retired')}</b>
          )}
        </div>
        <code>
          {id}
          {definition && ` · r${definition.revision}`}
        </code>
      </div>
      {failure ? (
        <>
          <Issue error={failure} />
          <p className="soft">
            {t(
              conflict
                ? 'dispatch.conflict'
                : problem(failure) === 'forbidden'
                  ? 'dispatch.denied'
                  : 'change.noRetry',
            )}
          </p>
        </>
      ) : (
        notice && (
          <div className="inline-ok" role="status">
            {t(notice === 'ok' ? 'change.success' : 'dispatch.received')}{' '}
            {notice !== 'ok' && (
              <>
                {t(`dispatch.${notice.outcome}`)} · <code>{notice.id}</code>
              </>
            )}
          </div>
        )
      )}
      {q.isError ? (
        <Issue error={q.error} retry={() => void q.refetch()} />
      ) : !q.isSuccess ? (
        <Loading />
      ) : !definition ? (
        <p className="soft">{t('dispatch.absent')}</p>
      ) : definition.kind === 'callback' ? (
        <p className="soft">{t('dispatch.callbackId')}</p>
      ) : (
        <>
          {live && (
            <>
              <Facts
                items={[
                  [t('dispatch.kind'), t('dispatch.enqueue')],
                  [t('detail.queue'), definition.queue],
                  [t('detail.jobType'), definition.job_type],
                  [
                    t('detail.trigger'),
                    s.cron_expr ?? t('dispatch.seconds', { n: s.interval_seconds ?? 0 }),
                  ],
                  [t('detail.zone'), s.timezone],
                  [t('detail.mode'), s.mode === 'cas' ? 'CAS' : t('status.leader')],
                  [
                    t('table.next'),
                    s.enabled && !s.paused && !calendarIssue ? fmt.stamp(s.next_run_at) : '—',
                  ],
                ]}
              />
              {calendarIssue && (
                <p className="inline-error" role="alert">
                  {t(calendarIssue)}
                </p>
              )}
              {writable && !failure && (
                <Button kind="compact" disabled={!ready} onClick={() => setEditor({ definition })}>
                  {t('dispatch.replace')}
                </Button>
              )}
            </>
          )}
          {definition.deleted && <p className="soft">{t('dispatch.tombstoneHint')}</p>}
          <Deliveries service={service} id={id} pending={pending} onFound={received} />
        </>
      )}
      {!authorized && (
        <p className="soft">
          {t(service.permissions.includes('ops:dispatch') ? 'governance.unready' : 'dispatch.readOnly')}
        </p>
      )}
    </Dialog>
  )
}
