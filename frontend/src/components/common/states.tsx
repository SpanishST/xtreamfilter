import type { ReactNode } from "react";
import { LoaderCircle, TriangleAlert } from "lucide-react";

import { Button } from "@/components/ui/button";
import { t } from "@/i18n";
import { errorText } from "@/lib/format";
import { cn } from "@/lib/utils";

export function Loading({ label = t("Loading"), className }: { label?: string; className?: string }) {
  return (
    <p role="status" className={cn("flex items-center gap-2.5 py-6 text-muted-foreground", className)}>
      <LoaderCircle className="size-[18px] animate-spin" aria-hidden />
      {label}
    </p>
  );
}

/** Stands for a text that is on its way, *width* em wide: the line keeps its height when it comes. */
export function Placeholder({ width }: { width: number }) {
  return (
    <span
      aria-hidden
      className="inline-block max-w-full animate-pulse rounded-md bg-secondary"
      style={{ width: `${width}em` }}
    >
      &nbsp;
    </span>
  );
}

export function Empty({ title, sub, children }: { title: string; sub?: ReactNode; children?: ReactNode }) {
  return (
    <div className="py-12 text-center">
      <h2 className="text-xl font-semibold">{title}</h2>
      {sub && <p className="mx-auto mt-2 max-w-[60ch] text-muted-foreground">{sub}</p>}
      {children && <div className="mt-4.5 flex flex-wrap justify-center gap-2.5">{children}</div>}
    </div>
  );
}

/** Inline failure message, with a way out when there is one. */
export function Problem({
  error,
  fallback,
  onRetry,
  className,
}: {
  error: unknown;
  fallback?: string;
  onRetry?: () => void;
  className?: string;
}) {
  return (
    <div role="alert" className={cn("flex flex-wrap items-center gap-x-4 gap-y-2 text-destructive", className)}>
      <span className="flex min-w-0 items-start gap-2.5">
        <TriangleAlert className="mt-0.5 size-[18px] shrink-0" aria-hidden />
        <span className="min-w-0 break-words">{typeof error === "string" ? error : errorText(error, fallback)}</span>
      </span>
      {onRetry && (
        <Button variant="outline" onClick={onRetry}>
          {t("Try again")}
        </Button>
      )}
    </div>
  );
}
