import { type QueryClient, useQueries, useQuery } from '@tanstack/react-query'
import type { DeadJobQuery, DeadJobView, QueuePauseQuery } from 'jobloom'
import type { GovernanceChange } from './commands'
import type { Service } from './data'
import { scheduleInventory } from './dispatch'
import type { Snapshot } from './domain'

type ScheduleIndex = Awaited<ReturnType<typeof scheduleInventory>>
const indexKey = (service: Service) => [service.id, 'scheduleIndex'] as const

export function useScheduleIndex(service: Service) {
  return useQuery({
    queryKey: indexKey(service),
    queryFn: ({ signal }) => scheduleInventory(service, signal),
  })
}

export function currentCallback(client: QueryClient, service: Service, id: string) {
  const state = client.getQueryState<ScheduleIndex>(indexKey(service))
  if (state?.status !== 'success' || state.isInvalidated || state.fetchStatus !== 'idle') return false
  return state.data?.some((row) => row.item.id === id && row.definition.kind === 'callback') ?? false
}

export function useScheduleIndexes(services: readonly Service[], poll = false) {
  return useReads(services, 'scheduleIndex', scheduleInventory, poll)
}

export const pauseKey = (s: Service, query: QueuePauseQuery) => [s.id, 'pauses', query] as const
export const previewKey = (s: Service, query: DeadJobQuery) => [s.id, 'dead', query] as const

/** Recheck the exact read behind the open confirmation. A 404, stale data
 * after a failed refresh or a new death of the same ID is not a capability. */
export function currentPreview(client: QueryClient, change: GovernanceChange) {
  const key =
    change.action === 'replayDeadJobs'
      ? previewKey(change.service, change.source)
      : pauseKey(change.service, change.source)
  const state = client.getQueryState(key)
  if (state?.status !== 'success' || state.isInvalidated || state.fetchStatus !== 'idle') return false
  if (change.action !== 'replayDeadJobs') return true
  const { jobs } = state.data as { jobs: DeadJobView[] }
  return change.targets.every((target) =>
    jobs.some((job) => job.id === target.id && job.fencing_token === target.fencing_token),
  )
}

/** Each service has its own failure, freshness and query cancellation. */
export function useReads<T>(
  services: readonly Service[],
  key: string,
  read: (s: Service, signal: AbortSignal) => Promise<T>,
  poll = false,
) {
  return useQueries({
    queries: services.map((service) => ({
      queryKey: [service.id, key],
      queryFn: ({ signal }: { signal: AbortSignal }) => read(service, signal),
      refetchInterval: poll ? 30_000 : (false as const),
    })),
  })
}

export function useSnapshots(services: readonly Service[]): Snapshot[] {
  const health = useReads(services, 'health', (s, signal) => s.call(signal, 'health'), true)
  const stats = useReads(services, 'queues', (s, signal) => s.call(signal, 'queueStats'), true)
  return services.map((service, i) => {
    const h = health[i]
    const q = stats[i]
    const current = h?.isSuccess ? h.data : undefined
    return {
      service,
      title: current?.service_name || service.id,
      health: current,
      queues: current && q?.isSuccess ? q.data.queues : undefined,
      error: h?.error ?? q?.error ?? undefined,
      at: current ? Date.parse(current.timestamp) : 0,
    }
  })
}
