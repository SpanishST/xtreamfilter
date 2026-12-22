import type { ReactNode } from "react";

import { Switch } from "@/components/ui/switch";
import { cn } from "@/lib/utils";

/** Heading with an optional action, above a hairline-separated list. */
export function Section({
  title,
  aside,
  children,
  className,
}: {
  title: string;
  aside?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  return (
    <section className={cn("flex flex-col gap-1.5", className)}>
      <div className="flex min-h-11 flex-wrap items-center justify-between gap-2.5">
        <h2 className="text-lg leading-[1.3] font-semibold md:text-xl">{title}</h2>
        {aside}
      </div>
      {children}
    </section>
  );
}

/** Holds the settings blocks: one under the other, or in two columns on a wide screen. */
export function SettingsColumns({ children }: { children: ReactNode }) {
  return (
    <div className="flex flex-col gap-6 md:gap-8 wide:block wide:columns-2 wide:gap-x-16 wide:*:mb-10 wide:*:break-inside-avoid">
      {children}
    </div>
  );
}

/** Settings block: what it is on the left, its rows on the right. */
export function SettingsSection({
  title,
  sub,
  children,
}: {
  title: string;
  sub?: ReactNode;
  children: ReactNode;
}) {
  return (
    <section className="flex flex-wrap gap-x-14 gap-y-3.5">
      <div className="flex-[1_1_220px]">
        <h2 className="text-xl leading-[1.3] font-semibold">{title}</h2>
        {sub && <p className="mt-1.5 max-w-[36ch] text-muted-foreground">{sub}</p>}
      </div>
      <div className="min-w-0 flex-[2.6_1_min(480px,100%)] border-b">{children}</div>
    </section>
  );
}

function RowText({ title, sub }: { title: ReactNode; sub?: ReactNode }) {
  return (
    <>
      <span className="block font-semibold">{title}</span>
      {sub && <span className="block text-sm wrap-anywhere text-muted-foreground">{sub}</span>}
    </>
  );
}

/** One setting: title, explanation and its control. */
export function Row({ title, sub, children }: { title: ReactNode; sub?: ReactNode; children?: ReactNode }) {
  return (
    <div className="flex min-h-[76px] flex-wrap items-center justify-between gap-x-7 gap-y-3 border-t py-3.5">
      <span className="min-w-0 flex-[1_1_200px]">
        <RowText title={title} sub={sub} />
      </span>
      {children}
    </div>
  );
}

/** A setting whose whole row toggles its switch. */
export function SwitchRow({
  title,
  sub,
  checked,
  onChange,
  disabled,
  className,
}: {
  title: string;
  sub?: ReactNode;
  checked: boolean;
  onChange: (checked: boolean) => void;
  disabled?: boolean;
  className?: string;
}) {
  return (
    <label className={cn("flex min-h-[68px] cursor-pointer items-center justify-between gap-7 border-t py-3.5", className)}>
      <span className="min-w-0 flex-1">
        <RowText title={title} sub={sub} />
      </span>
      <Switch checked={checked} onCheckedChange={onChange} disabled={disabled} aria-label={title} />
    </label>
  );
}
