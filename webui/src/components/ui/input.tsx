// Adapted from shadcn/ui New York. See public/shadcn-LICENSE.txt.
import type { ComponentProps } from 'react'
import { cn } from '@/lib/utils'

export function Input({ className, type, ...props }: ComponentProps<'input'>) {
  return (
    <input
      type={type}
      data-slot="input"
      className={cn(
        'min-w-0 w-full bg-transparent text-foreground outline-none disabled:cursor-not-allowed placeholder:text-muted-foreground aria-invalid:ring-destructive',
        className,
      )}
      {...props}
    />
  )
}
