// Adapted from the shadcn/ui New York Label. See public/shadcn-LICENSE.txt.
import type { ComponentProps } from 'react'
import { cn } from '@/lib/utils'

export function Label({ className, ...props }: ComponentProps<'label'>) {
  return (
    // biome-ignore lint/a11y/noLabelWithoutControl: reusable primitive associated via htmlFor or nested control at call sites
    <label
      data-slot="label"
      className={cn(
        'text-[13px] font-medium leading-none text-foreground select-none peer-disabled:cursor-not-allowed peer-disabled:opacity-60',
        className,
      )}
      {...props}
    />
  )
}
