import type { ReactNode } from "react";
import { Check, Clock, LoaderCircle, TriangleAlert } from "lucide-react";

import type { RefreshProgress, RefreshSourceResult, RefreshStepResult } from "@/api/types";
import { Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { phrase, t, type PlainText } from "@/i18n";
import { formatBytes, formatPercent } from "@/lib/format";
import { cn } from "@/lib/utils";

const STEP_NAMES: Record<string, PlainText> = {
  live_categories: phrase("channel groups"),
  vod_categories: phrase("movie groups"),
  series_categories: phrase("series groups"),
  live_streams: phrase("channels"),
  vod_streams: phrase("movies"),
  series: phrase("series"),
};

const sizeOf = (steps: RefreshStepResult[]) => steps.reduce((sum, step) => sum + (step.received ?? 0), 0);

/** What the server sorts for Browse, by the name it gives. */
const SORTING: Record<string, PlainText> = {
  channels: phrase("Sorting your channels, so that they show at once."),
  movies: phrase("Sorting your movies, so that they show at once."),
  series: phrase("Sorting your series, so that they show at once."),
  categories: phrase("Sorting your categories, so that they show at once."),
};

/** What is going on, in one line and a detail. */
function describe(progress?: RefreshProgress): { label: string; sub: string } {
  const wait = t("This takes a few minutes. You can keep using your current titles.");
  if (progress?.status === "waiting") return { label: t("Waiting for the current download to finish"), sub: wait };
  if (progress?.phase === "categories") {
    return { label: t("Updating your categories"), sub: t("Looking for the titles that belong in each one.") };
  }
  if (progress?.phase === "browse") {
    const sorting = SORTING[progress.current_source_name ?? ""] ?? phrase("Sorting your titles, so that they show at once.");
    return { label: t("Getting Browse ready"), sub: t(sorting) };
  }
  if (progress?.phase === "saving") {
    const name = progress.current_source_name;
    return {
      label: t("Saving your catalogue"),
      sub: name ? t("Sorting the titles of {name}.", { name }) : t("Everything is fetched."),
    };
  }
  const results = progress?.source_results ?? [];
  if (progress?.phase === "guide") {
    const fetching = results.some((result) => ["pending", "running"].includes(result.guide?.status ?? ""));
    const size = results.reduce((sum, result) => sum + (result.guide?.received ?? 0), 0);
    return {
      label: fetching ? t("Fetching the TV guide") : t("Putting the TV guide together"),
      sub: size > 0 ? t("{size} received.", { size: formatBytes(size) }) : t("Asking your sources."),
    };
  }
  const done = progress?.summary?.processed_steps ?? 0;
  const total = progress?.summary?.total_steps ?? 0;
  if (results.length === 0 || total === 0) return { label: t("Getting ready"), sub: wait };
  const size = sizeOf(results.flatMap((result) => result.steps ?? []));
  return {
    label:
      results.length === 1
        ? t("Fetching {name}", { name: results[0].source_name ?? "" })
        : t("Fetching your sources"),
    sub:
      size > 0
        ? t("{done} of {total} lists fetched, {size} received.", { done, total, size: formatBytes(size) })
        : t("{done} of {total} lists fetched.", { done, total }),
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
    ? [PROBLEM, t("No guide")]
    : status === "success"
      ? [FETCHED, t("Fetched, {size}", { size: formatBytes(received) })]
      : [
          WORKING,
          received > 0
            ? t("Receiving the guide, {size}", { size: formatBytes(received) })
            : t("Asking for the guide"),
        ];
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
  let text = t("Next list");
  if (step) {
    const known = STEP_NAMES[step.key ?? ""];
    const name = known ? t(known) : (step.label ?? "");
    text = step.received
      ? t("Receiving {name}, {size}", { name, size: formatBytes(step.received) })
      : t("Asking for {name}", { name });
  } else if (over && failed > 0) {
    icon = PROBLEM;
    text = failed === steps.length ? t("Not answering") : t("Answered only in part");
  } else if (over) {
    icon = FETCHED;
    text = t("Fetched, {size}", { size: formatBytes(sizeOf(steps)) });
  } else if (steps.every((item) => item.status === "pending")) {
    icon = WAITING;
    text = t("Waiting");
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
    <section aria-label={t("Refresh progress")} className="flex flex-col gap-3">
      <div className="flex items-center justify-between gap-3">
        <div className="flex min-w-0 items-start gap-3">
          <LoaderCircle className="mt-0.5 size-5 shrink-0 animate-spin text-primary" aria-hidden />
          <div className="min-w-0">
            <div className="font-semibold">{label}</div>
            <div className="text-sm text-muted-foreground tabular-nums">{sub}</div>
          </div>
        </div>
        <div className="flex shrink-0 items-center gap-4">
          <span className="text-xl font-semibold tabular-nums">{progress ? formatPercent(Math.round(percent)) : ""}</span>
          <Button variant="outline" onClick={onStop}>
            {t("Stop")}
          </Button>
        </div>
      </div>
      <div
        role="progressbar"
        aria-label={t("Refresh")}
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
