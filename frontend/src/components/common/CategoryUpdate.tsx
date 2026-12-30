import { useEffect, useRef } from "react";
import { Check, LoaderCircle, TriangleAlert } from "lucide-react";

import { useCategoryProgress } from "@/api/hooks/browse";
import { plural } from "@/lib/format";
import { useDebounced } from "@/lib/useDebounced";
import { useNote } from "@/lib/useNote";
import { cn } from "@/lib/utils";

const ICON = "mt-0.5 size-[18px] shrink-0";

/** After a change of the source filters: how far the categories that apply them are. Nothing the rest of the time. */
export function CategoryUpdate({ className }: { className?: string }) {
  const { data } = useCategoryProgress();
  const running = data?.in_progress ?? false;
  const failed = data?.failed ?? false;
  // Most updates are over at once: a line that only flashes tells nothing.
  const shown = useDebounced(running, 400) && running;
  const wasShown = useRef(false);
  const [ended, sayEnded] = useNote(5000);

  useEffect(() => {
    if (shown) wasShown.current = true;
    else if (!running && wasShown.current) {
      wasShown.current = false;
      if (!failed) sayEnded("Your categories follow your filters again.");
    }
  }, [shown, running, failed, sayEnded]);

  if (shown) {
    const { done = 0, total = 0 } = data ?? {};
    return (
      <div role="status" className={cn("flex items-start gap-2.5", className)}>
        <LoaderCircle className={cn(ICON, "animate-spin")} aria-hidden />
        <div className="min-w-0">
          <p className="font-semibold tabular-nums">
            {total > 1 ? `Updating your categories: ${done} of ${total} done` : "Updating your category"}
          </p>
          <p className="text-sm text-muted-foreground">
            Your filters have changed, and {plural(total, "category", "categories")} {total === 1 ? "applies" : "apply"}{" "}
            them. This can take a few minutes. You can leave this page: it goes on by itself.
          </p>
        </div>
      </div>
    );
  }
  if (running) return null;
  if (failed) {
    return (
      <div role="alert" className={cn("flex items-start gap-2.5 text-destructive", className)}>
        <TriangleAlert className={ICON} aria-hidden />
        <p className="min-w-0">
          Some categories could not follow your new filters. In Browse, open “Edit categories”, then choose “Update
          automatic ones”.
        </p>
      </div>
    );
  }
  if (!ended) return null;
  return (
    <div role="status" className={cn("flex items-start gap-2.5", className)}>
      <Check className={cn(ICON, "text-success")} aria-hidden />
      <p className="min-w-0">{ended}</p>
    </div>
  );
}
