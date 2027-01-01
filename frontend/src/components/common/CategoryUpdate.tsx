import { useEffect, useRef } from "react";
import { Check, ListRestart, LoaderCircle, TriangleAlert } from "lucide-react";
import { toast } from "sonner";

import { useCategoryProgress, useUpdateOutdatedCategories } from "@/api/hooks/browse";
import { Button } from "@/components/ui/button";
import { t, tn } from "@/i18n";
import { errorText } from "@/lib/format";
import { useNote } from "@/lib/useNote";
import { cn } from "@/lib/utils";

const ICON = "mt-0.5 size-[18px] shrink-0";
const LINE = "flex items-start gap-2.5";

/**
 * After a change of the source filters: the categories that apply them wait for a click, then tell how far they are.
 * Nothing the rest of the time. `saving`: a rule is on its way to the server, and must be there first.
 */
export function CategoryUpdate({ className, saving = false }: { className?: string; saving?: boolean }) {
  const { data } = useCategoryProgress();
  const update = useUpdateOutdatedCategories();
  const { in_progress: running = false, outdated = 0, failed = false, done = 0, total = 0 } = data ?? {};
  const wasRunning = useRef(false);
  const [ended, sayEnded] = useNote(5000);

  useEffect(() => {
    if (wasRunning.current && !running && !outdated) sayEnded(t("Your categories follow your filters again."));
    wasRunning.current = running;
  }, [running, outdated, sayEnded]);

  if (running) {
    return (
      <div role="status" className={cn(LINE, className)}>
        <LoaderCircle className={cn(ICON, "animate-spin")} aria-hidden />
        <div className="min-w-0">
          <p className="font-semibold tabular-nums">
            {total > 1
              ? t("Updating your categories: {done} of {total} done", { done, total })
              : t("Updating your category")}
          </p>
          <p className="text-sm text-muted-foreground">
            {t("This can take a few minutes. You can leave this page: it goes on by itself.")}
          </p>
        </div>
      </div>
    );
  }
  if (outdated) {
    const Icon = failed ? TriangleAlert : ListRestart;
    return (
      <div className={cn("flex flex-wrap items-center justify-between gap-x-6 gap-y-3", className)}>
        <div role={failed ? "alert" : "status"} className={cn(LINE, "min-w-0 flex-1 basis-72")}>
          <Icon className={cn(ICON, failed && "text-destructive")} aria-hidden />
          <div className="min-w-0">
            <p className={cn("font-semibold", failed && "text-destructive")}>
              {failed
                ? tn(outdated, "{n} category could not be updated", "{n} categories could not be updated")
                : tn(outdated, "{n} category needs an update", "{n} categories need an update")}
            </p>
            <p className="text-sm text-muted-foreground">
              {failed
                ? t("Try again, or leave it to the next refresh.")
                : t("Your filters have changed. Update once you are done, or leave it to the next refresh.")}
            </p>
          </div>
        </div>
        <Button
          disabled={saving || update.isPending}
          onClick={() => update.mutate(undefined, { onError: (error) => toast.error(errorText(error)) })}
        >
          {failed ? t("Try again") : outdated === 1 ? t("Update the category") : t("Update the categories")}
        </Button>
      </div>
    );
  }
  if (!ended) return null;
  return (
    <div role="status" className={cn(LINE, className)}>
      <Check className={cn(ICON, "text-success")} aria-hidden />
      <p className="min-w-0">{ended}</p>
    </div>
  );
}
