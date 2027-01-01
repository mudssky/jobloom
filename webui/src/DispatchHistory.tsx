import { useQuery } from '@tanstack/react-query'
import {
  type DispatchScheduleRequest,
  JobLoomApiError,
  type JobStatus,
  type ScheduleDelivery,
} from 'jobloom'
import { useEffect } from 'react'
import { useConsole } from './context'
import type { Service } from './data'
import { findReceipt } from './dispatch'
import { useLocale } from './i18n'
import { Issue, Link, Loading, Mini, Pill, usePager } from './ui'

type Source = { service: Service; id: string }

function TargetJob({ service, id, status }: Source & { status: JobStatus | null }) {
  const { open } = useConsole()
  const { t } = useLocale()
  return (
    <div className="target-job">
      {status === null ? (
        <>
          <code>{id}</code>
          <small>{t('dispatch.removed')}</small>
        </>
      ) : (
        <>
          <Link onClick={() => open({ type: 'attempts', service, id })}>
            <code>{id}</code>
          </Link>
          <Pill status={status} />
        </>
      )}
    </div>
  )
}

function Delivery({ service, row }: { service: Service; row: ScheduleDelivery }) {
  const { t, fmt } = useLocale()
  return (
    <div className="history-item">
      <div className="history-title">
        <span>
          {t(`dispatch.${row.outcome}`)} · r{row.revision}
        </span>
        <span className="meta" title={row.started_at}>
          {t(`status.${row.trigger_source}`)} · {fmt.stamp(row.started_at)}
        </span>
      </div>
      {row.scheduled_for && (
        <small title={row.scheduled_for}>
          {t('dispatch.scheduled')} · {fmt.stamp(row.scheduled_for)}
        </small>
      )}
      <div className="history-info">
        <code>{row.id}</code>
      </div>
      <TargetJob service={service} id={row.job_id} status={row.job_status} />
    </div>
  )
}

/** A missing or truncated page cannot prove non-admission. Only an exact
 * retained receipt on the originating service unlocks a new manual intent. */
export function Deliveries({
  service,
  id,
  pending,
  onFound,
}: Source & {
  pending?: DispatchScheduleRequest
  onFound: (row: ScheduleDelivery) => void
}) {
  const { t } = useLocale()
  const { cursor, controls } = usePager()
  const q = useQuery({
    queryKey: [service.id, 'deliveries', id, cursor],
    queryFn: ({ signal }) => service.call(signal, 'listScheduleDeliveries', id, { limit: 20, cursor }),
    refetchOnMount: 'always',
  })
  const found =
    pending && q.isSuccess && !q.isFetching ? findReceipt(q.data.deliveries, pending) : undefined
  useEffect(() => {
    if (found) onFound(found)
  }, [found, onFound])
  return (
    <>
      <div className="links-row">
        <h4>{t('dispatch.deliveries')}</h4>
        <Mini title={t('detail.updated')} icon="refresh" onClick={() => void q.refetch()} />
      </div>
      <p className="soft">{t('dispatch.separate')}</p>
      {pending && (
        <div className="warning" role="alert">
          <span>
            {t('dispatch.reconcile')} <code>srun_{pending.request_id}</code> · r{pending.expected_revision}
          </span>
        </div>
      )}
      {q.isError ? (
        <Issue error={q.error} retry={() => void q.refetch()} />
      ) : !q.isSuccess ? (
        <Loading />
      ) : q.data.deliveries.length ? (
        <div className="history">
          {q.data.deliveries.map((row) => (
            <Delivery key={row.id} service={service} row={row} />
          ))}
        </div>
      ) : (
        <p className="soft">{t('detail.historyEmpty')}</p>
      )}
      {controls(q.isSuccess ? q.data.next_cursor : undefined)}
    </>
  )
}

export function Finishes({ service, id }: Source) {
  const { t, fmt } = useLocale()
  // The SDK verifies the parent and descending contiguous int64 sequence.
  // Do not convert these strings to JS numbers or sort them as text.
  const q = useQuery({
    queryKey: [service.id, 'finishes', id],
    queryFn: ({ signal }) => service.call(signal, 'listRunFinishes', id),
  })
  return (
    <>
      <div className="links-row">
        <h4>{t('dispatch.finishes')}</h4>
        <Mini title={t('dispatch.refreshFinishes')} icon="refresh" onClick={() => void q.refetch()} />
      </div>
      {q.isError ? (
        q.error instanceof JobLoomApiError && q.error.status === 404 ? (
          <p className="soft">{t('dispatch.unavailable')}</p>
        ) : (
          <Issue error={q.error} retry={() => void q.refetch()} />
        )
      ) : !q.isSuccess ? (
        <Loading />
      ) : !q.data.finishes.length ? (
        <p className="soft">{t('dispatch.noFinishes')}</p>
      ) : (
        <>
          {q.data.truncated && <p className="soft">{t('dispatch.truncated')}</p>}
          <div className="history">
            {q.data.finishes.map((row) => (
              <div className="history-item" key={row.terminal_generation}>
                <div className="history-title">
                  <span>
                    {t('dispatch.generation', { n: row.terminal_generation })} · {t(`status.${row.status}`)}
                  </span>
                  <span className="meta" title={row.finished_at}>
                    {fmt.stamp(row.finished_at)}
                  </span>
                </div>
                <small>
                  {t('dispatch.counts', {
                    total: row.total_items,
                    done: row.completed_items,
                    failed: row.failed_items,
                    cancelled: row.cancelled_items,
                  })}
                </small>
                {row.outcome === 'skipped' ? (
                  <p className="soft">{t('dispatch.skipped')}</p>
                ) : (
                  row.job_id && (
                    <>
                      <div className="history-info">{t('dispatch.finishSent')}</div>
                      <TargetJob service={service} id={row.job_id} status={row.job_status ?? null} />
                    </>
                  )
                )}
              </div>
            ))}
          </div>
        </>
      )}
    </>
  )
}
