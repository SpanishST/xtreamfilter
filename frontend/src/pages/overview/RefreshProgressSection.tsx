import type { ReactNode } from "react";
import { Check, Clock, LoaderCircle, TriangleAlert } from "lucide-react";

import type { RefreshProgress, RefreshSourceResult, RefreshStepResult } from "@/api/types";
import { Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { formatBytes } from "@/lib/format";
import { cn } from "@/lib/utils";

const STEP_NAMES: Record<string, string> = {
  live_categories: "channel groups",
  vod_categories: "movie groups",
  series_categories: "series groups",
  live_streams: "channels",
  vod_streams: "movies",
  series: "series",
};

const sizeOf = (steps: RefreshStepResult[]) => steps.reduce((sum, step) => sum + (step.received ?? 0), 0);

/** What is going on, in one line and a detail. */
function describe(progress?: RefreshProgress): { label: string; sub: string } {
  const wait = "This takes a few minutes. You can keep using your current titles.";
  if (progress?.status === "waiting") return { label: "Waiting for the current download to finish", sub: wait };
  if (progress?.phase === "categories") return { label: "Updating your categories", sub: "Looking for the titles that belong in each one." };
  if (progress?.phase === "browse") {
    const name = progress.current_source_name;
    return { label: "Getting Browse ready", sub: `Sorting your ${name || "titles"}, so that they show at once.` };
  }
  if (progress?.phase === "saving") {
    const name = progress.current_source_name;
    return { label: "Saving your catalogue", sub: name ? `Sorting the titles of ${name}.` : "Everything is fetched." };
  }
  const results = progress?.source_results ?? [];
  if (progress?.phase === "guide") {
    const fetching = results.some((result) => ["pending", "running"].includes(result.guide?.status ?? ""));
    const size = results.reduce((sum, result) => sum + (result.guide?.received ?? 0), 0);
    return {
      label: fetching ? "Fetching the TV guide" : "Putting the TV guide together",
      sub: size > 0 ? `${formatBytes(size)} received.` : "Asking your sources.",
    };
  }
  const done = progress?.summary?.processed_steps ?? 0;
  const total = progress?.summary?.total_steps ?? 0;
  if (results.length === 0 || total === 0) return { label: "Getting ready", sub: wait };
  const size = sizeOf(results.flatMap((result) => result.steps ?? []));
  return {
    label: results.length === 1 ? `Fetching ${results[0].source_name}` : "Fetching your sources",
    sub: `${done} of ${total} lists fetched${size > 0 ? `, ${formatBytes(size)} received` : ""}.`,
  };
}

const ICON = "size-[18px] shrink-0";
const WORKING = <LoaderCircle className={cn(ICON, "animate-spin text-muted-foreground")} aria-hidden />;
const FETCHED = <Check className={cn(ICON, "text-success")} aria-hidden />;
const PROBLEM = <TriangleAlert className={cn(ICON, "text-destructive")} aria-hidden />;
const WAITING = <Clock className={cn(ICON, "text-muted-foreground")} aria-hidden />;

function Line({ icon, name, text, failed }: { icon: ReactNode; name: string; text: string; failed: boolean }) {
  return (
    <li className="flex min-h-7 items-center gap-2.5">
      {icon}
      <span className="min-w-0 truncate font-semibold">{name}</span>
      <span className={cn("ml-auto shrink-0 tabular-nums", failed ? "text-destructive" : "text-muted-foreground")}>
        {text}
      </span>
    </li>
  );
}

function GuideLine({ result }: { result: RefreshSourceResult }) {
  const { status, received = 0 } = result.guide ?? {};
  const failed = status === "failed";
  const [icon, text] = failed
    ? [PROBLEM, "No guide"]
    : status === "success"
      ? [FETCHED, `Fetched, ${formatBytes(received)}`]
      : [WORKING, received > 0 ? `Receiving the guide, ${formatBytes(received)}` : "Asking for the guide"];
  return <Line icon={icon} name={result.source_name ?? ""} text={text} failed={failed} />;
}

/** The sources are fetched at the same time: each one has its line. */
function SourceLine({ result }: { result: RefreshSourceResult }) {
  // Between two steps a source already carries the result of the last one, so
  // trust its steps rather than its own status.
  const steps = result.steps ?? [];
  const step = steps.find((item) => item.status === "running");
  const over = steps.every((item) => item.status === "success" || item.status === "failed");
  const failed = steps.filter((item) => item.status === "failed").length;

  let icon = WORKING;
  let text = "Next list";
  if (step) {
    const name = STEP_NAMES[step.key ?? ""] ?? step.label;
    text = step.received ? `Receiving ${name}, ${formatBytes(step.received)}` : `Asking for ${name}`;
  } else if (over && failed > 0) {
    icon = PROBLEM;
    text = failed === steps.length ? "Not answering" : "Answered only in part";
  } else if (over) {
    icon = FETCHED;
    text = `Fetched, ${formatBytes(sizeOf(steps))}`;
  } else if (steps.every((item) => item.status === "pending")) {
    icon = WAITING;
    text = "Waiting";
  }
  return <Line icon={icon} name={result.source_name ?? ""} text={text} failed={over && failed > 0} />;
}

export function RefreshProgressSection({
  progress: last,
  onStop,
  stopError,
}: {
  progress?: RefreshProgress;
  onStop: () => void;
  stopError: string | null;
}) {
  // Until the refresh that was just asked for starts, this is still the one before.
  const progress = last?.in_progress ? last : undefined;
  const percent = Math.max(2, Math.min(100, progress?.percent ?? 0));
  const { label, sub } = describe(progress);
  const phase = progress?.status === "waiting" ? undefined : progress?.phase;
  const SourceRow = phase === "sources" ? SourceLine : phase === "guide" ? GuideLine : undefined;
  const results = progress?.source_results ?? [];
  return (
    <section aria-label="Refresh progress" className="flex flex-col gap-3">
      <div className="flex items-center justify-between gap-3">
        <div className="flex min-w-0 items-start gap-3">
          <LoaderCircle className="mt-0.5 size-5 shrink-0 animate-spin text-primary" aria-hidden />
          <div className="min-w-0">
            <div className="font-semibold">{label}</div>
            <div className="text-sm text-muted-foreground tabular-nums">{sub}</div>
          </div>
        </div>
        <div className="flex shrink-0 items-center gap-4">
          <span className="text-xl font-semibold tabular-nums">{progress ? `${Math.round(percent)}%` : ""}</span>
          <Button variant="outline" onClick={onStop}>
            Stop
          </Button>
        </div>
      </div>
      <div
        role="progressbar"
        aria-label="Refresh"
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={Math.round(percent)}
        className="relative h-[22px] overflow-hidden rounded-[7px] bg-secondary"
      >
        <div
          className="h-full rounded-[7px] bg-primary transition-[width] duration-1000 ease-linear"
          style={{ width: `${percent}%` }}
        />
        <div
          aria-hidden
          className="absolute inset-y-0 -left-1/2 w-1/2 animate-sheen bg-linear-to-r from-transparent via-muted-foreground/60 to-transparent"
        />
      </div>
      {SourceRow && results.length > 0 && (
        <ul className="flex flex-col text-sm">
          {results.map((result) => (
            <SourceRow key={result.source_id} result={result} />
          ))}
        </ul>
      )}
      {stopError && <Problem error={stopError} />}
    </section>
  );
}
