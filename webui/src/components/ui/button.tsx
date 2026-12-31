// Adapted from the shadcn/ui New York Button. See public/shadcn-LICENSE.txt.
import { Slot } from '@radix-ui/react-slot'
import { cva, type VariantProps } from 'class-variance-authority'
import type { ComponentProps } from 'react'
import { cn } from '@/lib/utils'

export const buttonVariants = cva(
  'inline-flex items-center justify-center shrink-0 gap-1.5 whitespace-nowrap font-medium transition-colors rounded-control focus-visible:ring-2 focus-visible:ring-ring disabled:cursor-not-allowed [&_svg]:shrink-0 [&_svg]:pointer-events-none',
  {
    variants: {
      variant: {
        default: 'btn primary bg-primary text-primary-foreground',
        outline: 'btn border border-input bg-background text-foreground hover:bg-accent',
        destructive: 'btn danger bg-destructive text-white',
        dangerOutline: 'btn danger-outline text-destructive',
        ghost: 'btn ghost hover:bg-accent',
        link: 'link text-link hover:underline underline-offset-4',
        icon: 'icon-btn text-muted-foreground hover:bg-accent',
      },
      size: { default: 'min-h-8 px-3', sm: 'compact min-h-7 px-2', icon: 'size-8', plain: '' },
    },
    defaultVariants: { variant: 'outline', size: 'default' },
  },
)

/** Base action primitive. The local variants match the compact console grid. */
export function Button({
  asChild = false,
  className,
  variant,
  size,
  ...props
}: ComponentProps<'button'> & VariantProps<typeof buttonVariants> & { asChild?: boolean }) {
  const Comp = asChild ? Slot : 'button'
  return (
    <Comp
      data-slot="button"
      data-variant={variant}
      data-size={size}
      className={cn(buttonVariants({ variant, size, className }))}
      {...props}
    />
  )
}
