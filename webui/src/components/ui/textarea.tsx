// Adapted from the shadcn/ui New York Textarea. See public/shadcn-LICENSE.txt.
import type { ComponentProps } from 'react'
import { cn } from '@/lib/utils'

export function Textarea({ className, ...props }: ComponentProps<'textarea'>) {
  return (
    <textarea
      data-slot="textarea"
      className={cn(
        'flex min-h-24 w-full rounded-control border border-input bg-background px-2.5 py-2 text-[13px] text-foreground placeholder:text-muted-foreground outline-none transition-colors focus-visible:border-link focus-visible:ring-2 focus-visible:ring-ring disabled:cursor-not-allowed disabled:bg-muted disabled:text-muted-foreground',
        className,
      )}
      {...props}
    />
  )
}
