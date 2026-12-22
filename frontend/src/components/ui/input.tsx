import * as React from "react"
import { cn } from "cn"

const fieldClass =
  "min-h-11 min-w-0 rounded-lg border border-input bg-background px-3 text-base text-foreground placeholder:text-muted-foreground disabled:cursor-not-allowed disabled:opacity-45 aria-invalid:border-destructive"

function Input({ className, type, ...props }: React.ComponentProps<"input">) {
  return (
    <input
      type={type}
      data-slot="input"
      className={cn(fieldClass, "w-full", className)}
      {...props}
    />
  )
}

/** Native select: the platform list is faster and works well on phones. */
function NativeSelect({ className, ...props }: React.ComponentProps<"select">) {
  return (
    <select
      data-slot="native-select"
      className={cn(fieldClass, "max-w-full truncate", className)}
      {...props}
    />
  )
}

export { Input, NativeSelect }
