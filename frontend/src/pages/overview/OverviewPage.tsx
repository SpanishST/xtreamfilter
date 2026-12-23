import { useMemo, useState } from "react";
import { Copy, Plus, RefreshCw } from "lucide-react";
import { Link } from "react-router-dom";
import { toast } from "sonner";

import { useCacheStatusPanel, useSubscriptionInfos, useUpdateSource } from "@/api/hooks/settings";
import { useSources } from "@/api/hooks/sources";
import type { CacheStatusResponse, RefreshProgress, RefreshSourceResult, Source } from "@/api/types";
import { PageHeader } from "@/components/common/PageHeader";
import { Row, Section } from "@/components/common/Section";
import { Loading, Problem } from "@/components/common/states";
import { Logo } from "@/components/layout/Logo";
import { SourcePanel } from "@/components/panels/SourcePanel";
import { Button } from "@/components/ui/button";
import { copyText } from "@/lib/clipboard";
import { errorText, formatAgo, formatCount, formatSpan, joinNames, parseDate, plural } from "@/lib/format";
import { useNow } from "@/lib/useNow";
import { cn } from "@/lib/utils";

import { ConnectPlayer, PLAYER_ADDRESS } from "./ConnectPlayer";
import { FirstRun } from "./FirstRun";
import { failureReason, whenRefreshed } from "./refreshText";
import { SourcesTable } from "./SourcesTable";

const PARTS = [
  { key: "live_streams", label: "Live channels", short: "Live", bar: "bg-live" },
  { key: "vod_streams", label: "Movies", short: "Movies", bar: "bg-vod" },
  { key: "series", label: "Series", short: "Series", bar: "bg-series" },
] as const;

const STEP_NAMES: Record<string, string> = {
  live_categories: "channel groups",
  vod_categories: "movie groups",
  series_categories: "series groups",
  live_streams: "channels",
  vod_streams: "movies",
  series: "series",
};

function CatalogueSize({ status, sourceCount }: { status: CacheStatusResponse; sourceCount: number }) {
  const total = PARTS.reduce((sum, part) => sum + (status.counts[part.key] ?? 0), 0);
  const present = PARTS.filter((part) => (status.counts[part.key] ?? 0) > 0);
  return (
    <section aria-label="Catalogue size">
      <p className="flex flex-wrap items-baseline gap-x-3.5">
        <strong className="text-[46px] leading-none font-semibold tracking-[-0.04em] tabular-nums md:text-[60px]">
          {formatCount(total)}
        </strong>
        <span className="text-muted-foreground md:text-[17px]">titles from {plural(sourceCount, "source")}</span>
      </p>
      <div aria-hidden className="mt-4 flex h-[52px] gap-1 md:mt-5 md:h-[76px]">
        {present.map((part) => (
          <span
            key={part.key}
            className={cn("min-w-2 rounded-[3px] first:rounded-l-xl last:rounded-r-xl", part.bar)}
            style={{ flex: `${status.counts[part.key]} 1 0` }}
          />
        ))}
      </div>
      <dl className="mt-3.5 flex justify-between gap-x-12 gap-y-3 md:mt-5 md:justify-start">
        {PARTS.map((part) => (
          <div key={part.key} className="flex flex-col-reverse md:flex-row-reverse md:items-center md:gap-3">
            <dt className="flex items-center gap-2 text-muted-foreground">
              <span aria-hidden className={cn("size-2.5 rounded-[3px] md:hidden", part.bar)} />
              <span className="md:hidden">{part.short}</span>
              <span className="hidden md:inline">{part.label}</span>
            </dt>
            <dd className="flex items-center gap-[11px] text-[17px] font-semibold tabular-nums md:text-xl">
              <span aria-hidden className={cn("hidden size-3 rounded-[3px] md:block", part.bar)} />
              {formatCount(status.counts[part.key])}
            </dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

function RefreshProgressSection({
  progress,
  onStop,
  stopError,
}: {
  progress?: RefreshProgress;
  onStop: () => void;
  stopError: string | null;
}) {
  // Between two steps a source already carries the result of the last one, so
  // trust its steps rather than its own status.
  const running = progress?.source_results?.find((result) => result.steps?.some((item) => item.status === "running"));
  const step = running?.steps?.find((item) => item.status === "running");
  const done = progress?.summary?.processed_steps ?? 0;
  const total = progress?.summary?.total_steps ?? 0;
  const percent = Math.max(2, Math.min(100, progress?.percent ?? 0));
  let label = "Getting ready";
  if (progress?.status === "waiting") label = "Waiting for the current download to finish";
  else if (progress?.phase === "categories") label = "Updating your categories";
  else if (running) label = `Fetching ${running.source_name}`;
  return (
    <section aria-label="Refresh progress" className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <div className="font-semibold">{label}</div>
          <div className="text-sm text-muted-foreground tabular-nums">
            {step && total > 0
              ? `Step ${Math.min(done + 1, total)} of ${total}: ${STEP_NAMES[step.key ?? ""] ?? step.label}`
              : "This takes a few minutes. You can keep using your current titles."}
          </div>
        </div>
        <Button variant="outline" onClick={onStop}>
          Stop
        </Button>
      </div>
      <div
        role="progressbar"
        aria-label="Refresh"
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={Math.round(percent)}
        className="h-[22px] overflow-hidden rounded-[7px] bg-secondary"
      >
        <div className="h-full rounded-[7px] bg-primary transition-[width] duration-500" style={{ width: `${percent}%` }} />
      </div>
      {stopError && <Problem error={stopError} />}
    </section>
  );
}

function headline(
  status: CacheStatusResponse,
  failing: { source: Source; result: RefreshSourceResult }[],
  activeCount: number,
  now: number,
): { title: string; sub: string } {
  const last = status.last_refresh;
  if (failing.length > 0) {
    const names = joinNames(failing.map(({ source }) => source.name));
    const kept = failing.map(({ source }) => status.sources[source.id]?.last_refresh).find(Boolean);
    const others = activeCount > failing.length ? " The other sources are up to date." : "";
    const partial = failing.every(({ result }) => result.status === "partial");
    return {
      title: partial
        ? `${names} answered only in part`
        : `${names} ${failing.length === 1 ? "is" : "are"} not answering`,
      sub: kept
        ? partial
          ? `What could not be fetched keeps its previous copy.${others}`
          : `You still have the titles from ${whenRefreshed(kept)}.${others}`
        : `Nothing has been fetched from ${failing.length === 1 ? "it" : "them"} yet.${others}`,
    };
  }
  if (status.last_refresh_outcome === "failed") {
    const reason = (status.refresh_progress?.last_error ?? "").trim().replace(/\.$/, "");
    const why =
      activeCount === 0 ? "Every source is turned off." : reason ? `${reason}.` : "The log has the details.";
    return {
      title: "The last refresh failed",
      sub: `${why}${last ? ` You still have the titles from ${whenRefreshed(last)}.` : ""}`,
    };
  }
  if (!last) {
    return { title: "Your catalogue is empty", sub: "Refresh to fetch the channels, movies and series of your sources." };
  }
  if (status.last_refresh_outcome === "cancelled") {
    return { title: "The last refresh was stopped", sub: `Your titles were fetched ${formatAgo(last)}.` };
  }
  const next = parseDate(status.next_refresh);
  const wait = next ? (next.getTime() - now) / 1000 : null;
  const upcoming = wait === null ? "" : wait > 60 ? ` Next refresh in ${formatSpan(wait)}.` : " Next refresh in a moment.";
  return { title: "Your catalogue is up to date", sub: `Refreshed ${formatAgo(last)}.${upcoming}` };
}

export default function OverviewPage() {
  const sourcesQuery = useSources();
  const sources = useMemo(() => sourcesQuery.data?.sources ?? [], [sourcesQuery.data]);
  const cache = useCacheStatusPanel();
  const status = cache.query.data;
  const subscriptions = useSubscriptionInfos(sources);
  const updateSource = useUpdateSource();
  const now = useNow();
  const [editing, setEditing] = useState<Source | "new" | null>(null);

  if (sourcesQuery.isError) {
    return (
      <Problem
        error={sourcesQuery.error}
        fallback="Your sources could not be loaded."
        onRetry={() => void sourcesQuery.refetch()}
      />
    );
  }
  if (!sourcesQuery.data) return <Loading />;
  if (sources.every((source) => !source.host)) return <FirstRun onConnected={cache.refreshAfterChange} />;

  const active = sources.filter((source) => source.enabled !== false);
  const refreshing = Boolean(cache.triggered || status?.refresh_in_progress || status?.refresh_progress?.in_progress);
  const failing = refreshing
    ? []
    : (status?.refresh_progress?.source_results ?? []).flatMap((result) => {
        const source = active.find((item) => item.id === result.source_id);
        return source && (result.status === "failed" || result.status === "partial") ? [{ source, result }] : [];
      });
  const text = refreshing
    ? { title: "Refreshing your catalogue", sub: "Your current titles stay available meanwhile." }
    : status
      ? headline(status, failing, active.length, now)
      : { title: "Your catalogue", sub: "" };
  const hasTitles = PARTS.some((part) => (status?.counts[part.key] ?? 0) > 0);
  const failed = failing[0];
  const problem = Boolean(failed) || (!refreshing && status?.last_refresh_outcome === "failed");

  return (
    <>
      <div className="flex items-center justify-between md:hidden">
        <Logo />
        <Button
          variant="outline"
          size="icon"
          aria-label={problem ? "Try again" : "Refresh now"}
          disabled={refreshing}
          onClick={cache.requestRefresh}
        >
          <RefreshCw className={cn(refreshing && "animate-spin")} aria-hidden />
        </Button>
      </div>

      <PageHeader title={text.title} sub={text.sub}>
        {problem && (
          <Button variant="outline" asChild>
            <Link to="/logs">See the log</Link>
          </Button>
        )}
        <Button className="max-md:hidden" onClick={cache.requestRefresh} disabled={refreshing}>
          <RefreshCw className={cn(refreshing && "animate-spin")} aria-hidden />
          {refreshing ? "Refreshing" : problem ? "Try again" : "Refresh now"}
        </Button>
      </PageHeader>

      {cache.refreshError && <Problem error={cache.refreshError} />}
      {cache.query.isError && (
        <Problem error={cache.query.error} onRetry={() => void cache.query.refetch()} />
      )}
      {refreshing && (
        <RefreshProgressSection
          progress={status?.refresh_progress}
          onStop={cache.cancelRefresh}
          stopError={cache.cancelError}
        />
      )}
      {status && hasTitles && !failed && (
        <CatalogueSize
          status={status}
          sourceCount={active.filter((source) => status.sources[source.id]).length}
        />
      )}

      <div className="grid items-start gap-6 md:gap-8 wide:grid-cols-[1.45fr_1fr] wide:gap-x-16">
        <Section
          className="min-w-0"
          title="Sources"
          aside={
            <Button variant="outline" onClick={() => setEditing("new")}>
              <Plus aria-hidden />
              Add source
            </Button>
          }
        >
          <SourcesTable
            sources={sources}
            status={status}
            subscriptions={subscriptions.data}
            subscriptionsPending={subscriptions.isLoading}
            failures={Object.fromEntries(failing.map(({ source, result }) => [source.id, result]))}
            onEdit={setEditing}
          />
        </Section>

        {failed && (
          <section>
            <h2 className="mb-3.5 text-xl font-semibold">If it keeps failing</h2>
            <div className="border-b">
              <Row
                title="Check the account"
                sub={`${failureReason(failed.result)}. The subscription may have ended, or the password may have changed.`}
              >
                <Button variant="outline" onClick={() => setEditing(failed.source)}>
                  Edit {failed.source.name}
                </Button>
              </Row>
              {failed.result?.errors?.some((error) => error.type === "empty_response") && (
                <Row
                  title="Accept the empty list"
                  sub="If the provider really has nothing left there, clear the cache in Settings."
                >
                  <Button variant="outline" asChild>
                    <Link to="/settings">Open settings</Link>
                  </Button>
                </Row>
              )}
              <Row title="Hide it for now" sub="Turns the source off without deleting its filters">
                <Button
                  variant="outline"
                  disabled={updateSource.isPending}
                  onClick={() =>
                    updateSource.mutate(
                      { sourceId: failed.source.id, payload: { enabled: false } },
                      {
                        onSuccess: () => toast.success(`${failed.source.name} is off`),
                        onError: (error) => toast.error(errorText(error)),
                      },
                    )
                  }
                >
                  Turn off
                </Button>
              </Row>
            </div>
          </section>
        )}

        {!failed && (
          <div className="flex min-w-0 flex-col gap-6">
            <Button
              className="min-h-[50px] w-full md:hidden"
              onClick={async () => {
                if (await copyText(PLAYER_ADDRESS)) toast.success("Player address copied");
                else toast.error("Your browser blocked the copy. The address is written below.");
              }}
            >
              <Copy aria-hidden />
              Copy player address
            </Button>
            <ConnectPlayer sources={sources} />
          </div>
        )}
      </div>

      {editing && (
        <SourcePanel
          source={editing === "new" ? undefined : editing}
          sources={sources}
          onClose={() => setEditing(null)}
          onAccountChange={cache.refreshAfterChange}
        />
      )}
    </>
  );
}
