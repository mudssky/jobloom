// Adapted from shadcn/ui New York. See public/shadcn-LICENSE.txt.
import type { ComponentProps } from 'react'
import { cn } from '@/lib/utils'

export function Input({
  className,
  type,
  variant = 'plain',
  ...props
}: ComponentProps<'input'> & { variant?: 'plain' | 'field' }) {
  return (
    <input
      type={type}
      data-slot="input"
      className={cn(
        variant === 'field'
          ? 'flex h-9 w-full min-w-0 rounded-control border border-input bg-background px-2.5 py-1.5 text-[13px] text-foreground placeholder:text-muted-foreground outline-none transition-colors focus-visible:border-link focus-visible:ring-2 focus-visible:ring-ring disabled:cursor-not-allowed disabled:bg-muted disabled:text-muted-foreground aria-invalid:ring-destructive'
          : 'min-w-0 w-full bg-transparent text-foreground outline-none disabled:cursor-not-allowed placeholder:text-muted-foreground aria-invalid:ring-destructive',
        className,
      )}
      {...props}
    />
  )
}
