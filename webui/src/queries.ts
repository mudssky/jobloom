import { useQueries } from '@tanstack/react-query'
import type { Service } from './data'
import type { Snapshot } from './domain'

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
