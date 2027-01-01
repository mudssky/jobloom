declare module 'virtual:jobloom-operations' {
  import type { JobLoomOpsClient } from 'jobloom'
  export type Permission = 'ops:read' | 'ops:control' | 'ops:replay' | 'ops:maintenance' | 'ops:dispatch'
  export const operations: Record<
    keyof JobLoomOpsClient,
    {
      readonly status: number
      readonly permission: Permission
      readonly valid: (value: unknown) => boolean
    }
  >
}
