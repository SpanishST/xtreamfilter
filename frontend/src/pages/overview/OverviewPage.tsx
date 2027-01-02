import { useMemo, useState } from "react";
import { Copy, LoaderCircle, Plus, RefreshCw } from "lucide-react";
import { Link } from "react-router-dom";
import { toast } from "sonner";

import { useCacheStatusPanel, useSubscriptionInfos, useUpdateSource } from "@/api/hooks/settings";
import { useSources } from "@/api/hooks/sources";
import type { CacheStatusResponse, RefreshSourceResult, Source } from "@/api/types";
import { PageHeader } from "@/components/common/PageHeader";
import { Row, Section } from "@/components/common/Section";
import { Loading, Placeholder, Problem } from "@/components/common/states";
import { Logo } from "@/components/layout/Logo";
import { SourcePanel } from "@/components/panels/SourcePanel";
import { Button } from "@/components/ui/button";
import { phrase, t, tn } from "@/i18n";
import { serverText } from "@/i18n/server";
import { copyText } from "@/lib/clipboard";
import { errorText, formatAgo, formatCount, formatSpan, joinNames, parseDate } from "@/lib/format";
import { useNow } from "@/lib/useNow";
import { cn } from "@/lib/utils";

import { ConnectPlayer, PLAYER_ADDRESS } from "./ConnectPlayer";
import { FirstRun } from "./FirstRun";
import { RefreshProgressSection } from "./RefreshProgressSection";
import { failureReason, whenRefreshed } from "./refreshText";
import { SourcesTable } from "./SourcesTable";

const PARTS = [
  { key: "live_streams", label: phrase("Live channels"), short: phrase("Live"), bar: "bg-live" },
  { key: "vod_streams", label: phrase("Movies"), short: phrase("Movies"), bar: "bg-vod" },
  { key: "series", label: phrase("Series"), short: phrase("Series"), bar: "bg-series" },
] as const;

/** Without *titles*, they are still being counted: the section already takes its place. */
function CatalogueSize({ titles, sourceCount }: { titles?: CacheStatusResponse["titles"]; sourceCount: number }) {
  const total = PARTS.reduce((sum, part) => sum + (titles?.[part.key] ?? 0), 0);
  const present = PARTS.filter((part) => (titles?.[part.key] ?? 0) > 0);
  return (
    <section aria-label={t("Catalogue size")} aria-busy={!titles}>
      <p className="flex flex-wrap items-baseline gap-x-3.5">
        <strong className="text-[46px] leading-none font-semibold tracking-[-0.04em] tabular-nums md:text-[60px]">
          {titles ? formatCount(total) : <Placeholder width={3.6} />}
        </strong>
        {titles ? (
          <span className="text-muted-foreground md:text-[17px]">
            {tn(sourceCount, "titles from {n} source", "titles from {n} sources")}
          </span>
        ) : (
          <span role="status" className="flex items-center gap-2.5 text-muted-foreground md:text-[17px]">
            <LoaderCircle className="size-[18px] animate-spin" aria-hidden />
            <span className="self-baseline">{t("Counting your titles")}</span>
          </span>
        )}
      </p>
      <div aria-hidden className="mt-4 flex h-[52px] gap-1 md:mt-5 md:h-[76px]">
        {!titles && <span className="flex-1 animate-pulse rounded-xl bg-secondary" />}
        {present.map((part) => (
          <span
            key={part.key}
            className={cn("min-w-2 rounded-[3px] first:rounded-l-xl last:rounded-r-xl", part.bar)}
            style={{ flex: `${titles?.[part.key] ?? 0} 1 0` }}
          />
        ))}
      </div>
      <dl className="mt-3.5 flex justify-between gap-x-12 gap-y-3 md:mt-5 md:justify-start">
        {PARTS.map((part) => (
          <div key={part.key} className="flex flex-col-reverse md:flex-row-reverse md:items-center md:gap-3">
            <dt className="flex items-center gap-2 text-muted-foreground">
              <span aria-hidden className={cn("size-2.5 rounded-[3px] md:hidden", part.bar)} />
              <span className="md:hidden">{t(part.short)}</span>
              <span className="hidden md:inline">{t(part.label)}</span>
            </dt>
            <dd className="flex items-center gap-[11px] text-[17px] font-semibold tabular-nums md:text-xl">
              <span aria-hidden className={cn("hidden size-3 rounded-[3px] md:block", part.bar)} />
              {titles ? formatCount(titles[part.key]) : <Placeholder width={3} />}
            </dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

const sentences = (...parts: (string | false | null | undefined)[]) => parts.filter(Boolean).join(" ");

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
    const others = activeCount > failing.length && t("The other sources are up to date.");
    const partial = failing.every(({ result }) => result.status === "partial");
    let state = tn(failing.length, "Nothing has been fetched from it yet.", "Nothing has been fetched from them yet.");
    if (kept && partial) state = t("What could not be fetched keeps its previous copy.");
    else if (kept) state = t("You still have the titles from {when}.", { when: whenRefreshed(kept) });
    return {
      title: partial
        ? t("{names} answered only in part", { names })
        : tn(failing.length, "{names} is not answering", "{names} are not answering", { names }),
      sub: sentences(state, others),
    };
  }
  if (status.last_refresh_outcome === "failed") {
    const reason = (status.refresh_progress?.last_error ?? "").trim().replace(/\.$/, "");
    let why = reason ? `${serverText(reason)}.` : t("The log has the details.");
    if (activeCount === 0) why = t("Every source is turned off.");
    return {
      title: t("The last refresh failed"),
      sub: sentences(why, last && t("You still have the titles from {when}.", { when: whenRefreshed(last) })),
    };
  }
  if (!last) {
    return {
      title: t("Your catalogue is empty"),
      sub: t("Refresh to fetch the channels, movies and series of your sources."),
    };
  }
  if (status.last_refresh_outcome === "cancelled") {
    return {
      title: t("The last refresh was stopped"),
      sub: t("Your titles were fetched {ago}.", { ago: formatAgo(last) }),
    };
  }
  const next = parseDate(status.next_refresh);
  const wait = next ? (next.getTime() - now) / 1000 : null;
  let upcoming = "";
  if (wait !== null) {
    upcoming = wait > 60 ? t("Next refresh in {span}.", { span: formatSpan(wait) }) : t("Next refresh in a moment.");
  }
  return {
    title: t("Your catalogue is up to date"),
    sub: sentences(t("Refreshed {when}", { when: formatAgo(last) }) + ".", upcoming),
  };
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
        fallback={t("Your sources could not be loaded.")}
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
  const onlyGuide = Boolean(status?.refresh_progress?.in_progress) && status?.refresh_progress?.phase === "guide";
  const text = refreshing
    ? onlyGuide
      ? { title: t("Updating your TV guide"), sub: t("Your catalogue is already up to date.") }
      : { title: t("Refreshing your catalogue"), sub: t("Your current titles stay available meanwhile.") }
    : status
      ? headline(status, failing, active.length, now)
      : { title: t("Your catalogue"), sub: cache.query.isPending ? t("Checking when it was last refreshed.") : "" };
  const hasTitles = PARTS.some((part) => (status?.titles[part.key] ?? 0) > 0);
  const failed = failing[0];
  const problem = Boolean(failed) || (!refreshing && status?.last_refresh_outcome === "failed");

  return (
    <>
      <div className="flex items-center justify-between md:hidden">
        <Logo />
        <Button
          variant="outline"
          size="icon"
          aria-label={problem ? t("Try again") : t("Refresh now")}
          disabled={refreshing}
          onClick={cache.requestRefresh}
        >
          <RefreshCw className={cn(refreshing && "animate-spin")} aria-hidden />
        </Button>
      </div>

      <PageHeader title={text.title} sub={text.sub}>
        {problem && (
          <Button variant="outline" asChild>
            <Link to="/logs">{t("See the log")}</Link>
          </Button>
        )}
        <Button className="max-md:hidden" onClick={cache.requestRefresh} disabled={refreshing}>
          <RefreshCw className={cn(refreshing && "animate-spin")} aria-hidden />
          {refreshing ? t("Refreshing") : problem ? t("Try again") : t("Refresh now")}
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
      {(cache.query.isPending || (hasTitles && !failed)) && (
        <CatalogueSize
          titles={status?.titles}
          sourceCount={active.filter((source) => status?.sources[source.id]).length}
        />
      )}

      <div className="grid items-start gap-6 md:gap-8 wide:grid-cols-[1.45fr_1fr] wide:gap-x-16">
        <Section
          className="min-w-0"
          title={t("Sources")}
          aside={
            <Button variant="outline" onClick={() => setEditing("new")}>
              <Plus aria-hidden />
              {t("Add source")}
            </Button>
          }
        >
          <SourcesTable
            sources={sources}
            status={status}
            statusPending={cache.query.isPending}
            subscriptions={subscriptions.data}
            subscriptionsPending={subscriptions.isLoading}
            failures={Object.fromEntries(failing.map(({ source, result }) => [source.id, result]))}
            onEdit={setEditing}
          />
        </Section>

        {failed && (
          <section>
            <h2 className="mb-3.5 text-xl font-semibold">{t("If it keeps failing")}</h2>
            <div className="border-b">
              <Row
                title={t("Check the account")}
                sub={`${failureReason(failed.result)}. ${t("The subscription may have ended, or the password may have changed.")}`}
              >
                <Button variant="outline" onClick={() => setEditing(failed.source)}>
                  {t("Edit {name}", { name: failed.source.name })}
                </Button>
              </Row>
              {failed.result?.errors?.some((error) => error.type === "empty_response") && (
                <Row
                  title={t("Accept the empty list")}
                  sub={t("If the provider really has nothing left there, clear the cache in Settings.")}
                >
                  <Button variant="outline" asChild>
                    <Link to="/settings">{t("Open settings")}</Link>
                  </Button>
                </Row>
              )}
              <Row title={t("Hide it for now")} sub={t("Turns the source off without deleting its filters")}>
                <Button
                  variant="outline"
                  disabled={updateSource.isPending}
                  onClick={() =>
                    updateSource.mutate(
                      { sourceId: failed.source.id, payload: { enabled: false } },
                      {
                        onSuccess: () => toast.success(t("{name} is off", { name: failed.source.name })),
                        onError: (error) => toast.error(errorText(error)),
                      },
                    )
                  }
                >
                  {t("Turn off")}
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
                if (await copyText(PLAYER_ADDRESS)) toast.success(t("Player address copied"));
                else toast.error(t("Your browser blocked the copy. The address is written below."));
              }}
            >
              <Copy aria-hidden />
              {t("Copy player address")}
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
