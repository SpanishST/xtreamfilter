import { cn } from "@/lib/utils";

export interface SegmentedOption<T extends string> {
  value: T;
  label: string;
  /** Background class of a colour dot. */
  dot?: string;
}

/** Row of buttons where exactly one is pressed. */
export function Segmented<T extends string>({
  label,
  options,
  value,
  onChange,
  className,
}: {
  label: string;
  options: SegmentedOption<T>[];
  value: T;
  onChange: (value: T) => void;
  className?: string;
}) {
  return (
    <div role="group" aria-label={label} className={cn("flex flex-wrap gap-1.5", className)}>
      {options.map((option) => (
        <button
          key={option.value}
          type="button"
          aria-pressed={option.value === value}
          onClick={() => onChange(option.value)}
          className={cn(
            "inline-flex min-h-11 max-w-full items-center justify-center gap-2 whitespace-nowrap rounded-lg px-4 text-[15px] font-semibold transition-colors max-md:flex-1 max-md:px-2.5",
            option.value === value
              ? "bg-primary text-primary-foreground"
              : "bg-secondary text-foreground hover:bg-border",
          )}
        >
          {option.dot && <span aria-hidden className={cn("size-[11px] shrink-0 rounded-[3px]", option.dot)} />}
          <span className="truncate">{option.label}</span>
        </button>
      ))}
    </div>
  );
}
