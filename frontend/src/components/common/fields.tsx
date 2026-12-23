import { useId, type ReactNode } from "react";

import { Checkbox } from "@/components/ui/checkbox";
import { cn } from "@/lib/utils";

/** Label above a control, with optional help below. `children` receives the id to put on the control. */
export function Field({
  label,
  help,
  error,
  children,
  className,
}: {
  label: ReactNode;
  help?: ReactNode;
  error?: string | null;
  children: (id: string) => ReactNode;
  className?: string;
}) {
  const id = useId();
  return (
    <div className={cn("flex min-w-0 flex-col gap-1.5", className)}>
      <label htmlFor={id} className="text-sm text-muted-foreground">
        {label}
      </label>
      {children(id)}
      {error ? (
        <p role="alert" className="text-sm text-destructive">
          {error}
        </p>
      ) : (
        help && <p className="text-sm text-muted-foreground">{help}</p>
      )}
    </div>
  );
}

/** Heading plus a hairline-separated list of choices. */
export function ChoiceGroup({
  label,
  note,
  children,
  role = "group",
}: {
  label: string;
  note?: ReactNode;
  children: ReactNode;
  role?: "group" | "radiogroup";
}) {
  const id = useId();
  return (
    <div role={role} aria-labelledby={id} className="min-w-0">
      <div id={id} className="mb-2.5 font-semibold">
        {label}
      </div>
      <div className="flex flex-col border-b">{children}</div>
      {note && <p className="mt-2 text-sm text-muted-foreground">{note}</p>}
    </div>
  );
}

export interface RadioOption<T extends string> {
  value: T;
  title: string;
  sub?: ReactNode;
}

export function RadioList<T extends string>({
  label,
  options,
  value,
  onChange,
  note,
}: {
  label: string;
  options: RadioOption<T>[];
  value: T;
  onChange: (value: T) => void;
  note?: ReactNode;
}) {
  const name = useId();
  return (
    <ChoiceGroup label={label} role="radiogroup" note={note}>
      {options.map((option) => (
        <label key={option.value} className="flex min-h-[58px] cursor-pointer items-center gap-3.5 border-t py-1.5">
          <input
            type="radio"
            name={name}
            checked={option.value === value}
            onChange={() => onChange(option.value)}
            className="size-[22px] shrink-0 cursor-pointer appearance-none rounded-full border-2 border-control checked:border-[7px] checked:border-primary"
          />
          <span className="min-w-0 flex-1">
            <span className={cn("block", option.value === value && "font-semibold")}>{option.title}</span>
            {option.sub && <span className="block text-sm text-muted-foreground">{option.sub}</span>}
          </span>
        </label>
      ))}
    </ChoiceGroup>
  );
}

export function CheckRow({
  checked,
  onChange,
  title,
  sub,
  end,
  disabled,
  bordered = true,
}: {
  checked: boolean;
  onChange: (checked: boolean) => void;
  title: ReactNode;
  sub?: ReactNode;
  end?: ReactNode;
  disabled?: boolean;
  bordered?: boolean;
}) {
  return (
    <label className={cn("flex min-h-12 cursor-pointer items-center gap-3.5 py-1.5", bordered && "border-t")}>
      <Checkbox checked={checked} onCheckedChange={(state) => onChange(state === true)} disabled={disabled} />
      <span className="min-w-0 flex-1">
        <span className="block break-words">{title}</span>
        {sub && <span className="block text-sm text-muted-foreground">{sub}</span>}
      </span>
      {end}
    </label>
  );
}
