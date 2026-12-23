import * as React from "react"
import { cn } from "cn"
import { Switch as SwitchPrimitive } from "radix-ui"

function Switch({
  className,
  ...props
}: React.ComponentProps<typeof SwitchPrimitive.Root>) {
  return (
    <SwitchPrimitive.Root
      data-slot="switch"
      className={cn(
        "group/switch relative inline-flex h-7 w-[46px] shrink-0 items-center rounded-full transition-colors data-checked:bg-[#2f8f5b] data-unchecked:bg-switch-off data-disabled:cursor-not-allowed data-disabled:opacity-45",
        className
      )}
      {...props}
    >
      <SwitchPrimitive.Thumb
        data-slot="switch-thumb"
        className="pointer-events-none block size-5 rounded-full bg-white transition-transform data-checked:translate-x-[22px] data-unchecked:translate-x-1"
      />
    </SwitchPrimitive.Root>
  )
}

export { Switch }
