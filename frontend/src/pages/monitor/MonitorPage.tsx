import { useEffect, useState, type ReactNode } from "react";
import { Plus, RefreshCw } from "lucide-react";
import { Link } from "react-router-dom";
import { toast } from "sonner";

import { ApiError } from "@/api/client";
import { useCartStatus } from "@/api/hooks/system";
import {
  useMonitoredMovies,
  useMonitoredSeries,
  useSeriesLookup,
  useTriggerCheck,
  useUpdateMovie,
  useUpdateSeries,
} from "@/api/hooks/monitor";
import type { MonitoredMovie, MonitoredSeries } from "@/api/types";
import { PageHeader } from "@/components/common/PageHeader";
import { Poster } from "@/components/common/Poster";
import { Segmented } from "@/components/common/Segmented";
import { Empty, Loading, Problem } from "@/components/common/states";
import { EpisodesPanel } from "@/components/panels/EpisodesPanel";
import { MonitorPanel } from "@/components/panels/MonitorPanel";
import { actionText } from "@/components/panels/monitorOptions";
import { WaitForMoviePanel } from "@/components/panels/WaitForMoviePanel";
import { Panel } from "@/components/common/Panel";
import { Player } from "@/components/player/Player";
import { Button } from "@/components/ui/button";
import { NativeSelect } from "@/components/ui/input";
import { Switch } from "@/components/ui/switch";
import { phrase, t, tn, type PlainText } from "@/i18n";
import { dayKey, errorText, formatAgo, formatDate, joinNames, parseDate } from "@/lib/format";
import { monitorName, monitorSources, monitorToTitle, movieName, shortName, type PlayTarget } from "@/lib/titles";
import { useNow } from "@/lib/useNow";
import { cn } from "@/lib/utils";

type Tab = "series" | "movies";
type Sort = "recent" | "asc" | "desc";

const SORT_KEY = "monitor-sort-order";
const SORTS: [Sort, PlainText][] = [
  ["recent", phrase("Latest activity")],
  ["asc", phrase("Name, A to Z")],
  ["desc", phrase("Name, Z to A")],
];
const MOVIE_STATUS: Record<string, { label: PlainText; color: string }> = {
  watching: { label: phrase("Watching"), color: "text-muted-foreground" },
  found: { label: phrase("Found"), color: "text-live" },
  downloaded: { label: phrase("Downloaded"), color: "text-success" },
};
/** A movie that was queued, but is not on disk yet or will not be. */
const MOVIE_DOWNLOAD: Record<string, { label: PlainText; color: string }> = {
  queued: { label: phrase("In your cart"), color: "text-live" },
  downloading: { label: phrase("Downloading"), color: "text-live" },
  failed: { label: phrase("Download failed"), color: "text-destructive" },
  move_failed: { label: phrase("Not moved yet"), color: "text-destructive" },
  cancelled: { label: phrase("Download cancelled"), color: "text-muted-foreground" },
  removed: { label: phrase("Removed from the cart"), color: "text-muted-foreground" },
};

function readSort(): Sort {
  const saved = localStorage.getItem(SORT_KEY);
  return saved === "asc" || saved === "desc" ? saved : "recent";
}

const isToday = (value?: string | null) => dayKey(value) !== "" && dayKey(value) === dayKey(Date.now());
/** New episodes found today. The server adds up the checks of one day. */
const newToday = (entry: MonitoredSeries) => (isToday(entry.last_checked) ? (entry.last_new_count ?? 0) : 0);
const time = (value?: string | null) => parseDate(value)?.getTime() ?? 0;

function sortBy<T>(items: T[], sort: Sort, name: (item: T) => string, activity: (item: T) => number): T[] {
  const byName = (a: T, b: T) => name(a).localeCompare(name(b), undefined, { sensitivity: "base", numeric: true });
  return [...items].sort((a, b) => {
    if (sort === "asc") return byName(a, b);
    if (sort === "desc") return byName(b, a);
    return activity(b) - activity(a) || byName(a, b);
  });
}

/** The sources searched, or null for every one. */
function sourcesLine(names: string[]): string | null {
  const unique = [...new Set(names)];
  if (unique.length === 0) return null;
  return unique.length > 2 ? tn(unique.length, "{n} source", "{n} sources") : joinNames(unique);
}

function MonitorRow({
  poster,
  type,
  name,
  badge,
  lines,
  middle,
  buttons,
  enabled,
  onToggle,
}: {
  poster?: string;
  type: "series" | "vod";
  name: string;
  badge?: string;
  lines: string[];
  middle: ReactNode;
  buttons: ReactNode;
  enabled: boolean;
  onToggle: (enabled: boolean) => void;
}) {
  return (
    <li className="flex min-h-[96px] items-center gap-3.5 border-t py-3 md:min-h-[123px] md:gap-5.5 md:py-4">
      <Poster
        src={poster}
        type={type}
        className={cn("h-18 w-12 rounded-md md:h-[90px] md:w-15", !enabled && "opacity-40")}
      />
      <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-5.5 gap-y-2">
        <div className="min-w-0 flex-[1.2_1_230px]">
          <div className="flex flex-wrap items-center gap-x-2.5 gap-y-1">
            <span className="min-w-0 text-base font-semibold break-words md:text-[17px]">{name}</span>
            {badge && (
              <span className="rounded-md bg-series px-2 py-0.5 text-[13px] font-semibold text-primary-foreground">
                {badge}
              </span>
            )}
          </div>
          {lines.map((line) => (
            <div key={line} className="text-sm text-muted-foreground">
              {line}
            </div>
          ))}
        </div>
        <div className="min-w-0 flex-[1_1_200px]">{middle}</div>
        <div className="flex flex-wrap gap-2">{buttons}</div>
      </div>
      <Switch checked={enabled} onCheckedChange={onToggle} aria-label={t("Monitor {name}", { name })} />
    </li>
  );
}

function SeriesRow({
  entry,
  onEpisodes,
  onEdit,
}: {
  entry: MonitoredSeries;
  onEpisodes: () => void;
  onEdit: () => void;
}) {
  const update = useUpdateSeries();
  const name = shortName(monitorName(entry));
  const fresh = newToday(entry);
  const done = entry.downloaded_total ?? 0;
  const total = entry.episode_total ?? 0;
  let scope = t("New episodes only");
  if (entry.scope === "all") scope = t("Every episode");
  else if (entry.scope === "season") scope = t("Season {season}", { season: String(entry.season_filter) });
  let progress = tn(total, "{done} of {n} episode downloaded", "{done} of {n} episodes downloaded", { done });
  if (total === 0) progress = entry.last_checked ? t("No episode seen yet") : t("Not checked yet");
  else if (done >= total) progress = tn(total, "{n} episode downloaded", "All {n} episodes downloaded");
  const sources = sourcesLine(monitorSources(entry).map((source) => source.source_name || source.source_id));
  let origin = sources ? t("From {source}", { source: sources }) : t("From every source");
  if (!entry.enabled) origin = t("Paused");
  return (
    <MonitorRow
      type="series"
      poster={entry.cover}
      name={name}
      badge={fresh > 0 ? tn(fresh, "{n} new", "{n} new") : undefined}
      lines={[`${scope}, ${actionText(entry.action)}`, origin]}
      middle={
        <>
          <div className="text-sm">{progress}</div>
          <div aria-hidden className="mt-1.5 h-1.5 overflow-hidden rounded-[4px] bg-secondary md:mt-2.5 md:h-2">
            <div
              className="h-full bg-series"
              style={{ width: total > 0 ? `${Math.min(100, (done / total) * 100)}%` : 0 }}
            />
          </div>
        </>
      }
      buttons={
        <>
          <Button variant="outline" aria-label={t("Episodes of {name}", { name })} onClick={onEpisodes}>
            {t("Episodes")}
          </Button>
          <Button variant="outline" aria-label={t("Edit {name}", { name })} onClick={onEdit}>
            {t("Edit")}
          </Button>
        </>
      }
      enabled={entry.enabled}
      onToggle={(enabled) =>
        update.mutate(
          { id: entry.id, payload: { enabled } },
          { onError: (error) => toast.error(errorText(error, t("The monitoring could not be changed."))) },
        )
      }
    />
  );
}

function MovieRow({ movie, onEdit }: { movie: MonitoredMovie; onEdit: () => void }) {
  const update = useUpdateMovie();
  const name = shortName(movieName(movie));
  const status =
    (movie.status === "downloaded" && MOVIE_DOWNLOAD[movie.download_status ?? ""]) ||
    (MOVIE_STATUS[movie.status] ?? MOVIE_STATUS.watching);
  const sources = sourcesLine((movie.monitor_sources ?? []).map((source) => source.source_name || source.source_id));
  let detail = movie.last_checked ? t("Not out yet") : t("Not checked yet");
  if (movie.status !== "watching") detail = movie.last_checked ? formatDate(movie.last_checked) : "";
  const change = (payload: { enabled?: boolean; status?: "watching" }) =>
    update.mutate(
      { id: movie.id, payload },
      { onError: (error) => toast.error(errorText(error, t("The monitoring could not be changed."))) },
    );
  return (
    <MonitorRow
      type="vod"
      poster={movie.cover}
      name={name}
      lines={[
        `${sources ?? t("Every source")}, ${actionText(movie.action)}`,
        ...(movie.enabled ? [] : [t("Paused")]),
      ]}
      middle={
        <>
          <div className={cn("font-semibold", status.color)}>{t(status.label)}</div>
          {detail && <div className="text-sm text-muted-foreground">{detail}</div>}
        </>
      }
      buttons={
        <>
          {movie.status !== "watching" && (
            <Button
              variant="outline"
              aria-label={t("Watch for {name} again", { name })}
              disabled={update.isPending}
              onClick={() => change({ status: "watching", enabled: true })}
            >
              {t("Watch again")}
            </Button>
          )}
          <Button variant="outline" aria-label={t("Edit {name}", { name })} onClick={onEdit}>
            {t("Edit")}
          </Button>
        </>
      }
      enabled={movie.enabled}
      onToggle={(enabled) => change({ enabled })}
    />
  );
}

/** Episodes of a monitored series; without fixed sources, look for it first. */
function MonitoredEpisodes({
  entry,
  onPlay,
  onEdit,
  onClose,
}: {
  entry: MonitoredSeries;
  onPlay: (target: PlayTarget) => void;
  onEdit: () => void;
  onClose: () => void;
}) {
  const saved = monitorSources(entry);
  const lookup = useSeriesLookup(
    saved.length > 0
      ? null
      : { name: monitorName(entry), tmdbId: entry.tmdb_id ?? undefined, imdbId: entry.imdb_id ?? undefined },
  );
  const sources =
    saved.length > 0
      ? saved
      : (lookup.data?.results ?? []).map((result) => ({ ...result, series_name: result.name }));
  const title = monitorToTitle(entry, sources);
  if (title.variants.length > 0) {
    return <EpisodesPanel title={title} onPlay={onPlay} onMonitor={onEdit} onClose={onClose} />;
  }
  return (
    <Panel title={shortName(monitorName(entry))} onClose={onClose}>
      {lookup.isLoading ? (
        <Loading label={t("Looking for this series on your sources")} />
      ) : lookup.isError ? (
        <Problem error={lookup.error} onRetry={() => void lookup.refetch()} />
      ) : (
        <Empty title={t("Not in your catalogue")} sub={t("None of your sources has this series right now. Monitoring goes on.")} />
      )}
    </Panel>
  );
}

type OpenPanel =
  | { kind: "episodes" | "series"; id: string }
  | { kind: "movie"; movie?: MonitoredMovie }
  | null;

export default function MonitorPage() {
  useNow();
  const [tab, setTab] = useState<Tab>("series");
  const [sort, setSort] = useState<Sort>(readSort);
  const [status, setStatus] = useState("all");
  const [panel, setPanel] = useState<OpenPanel>(null);
  const [playing, setPlaying] = useState<PlayTarget | null>(null);
  /** Last check of each entry when "Check now" was pressed; null when idle. */
  const [before, setBefore] = useState<Map<string, string> | null>(null);
  const seriesQuery = useMonitoredSeries();
  const moviesQuery = useMonitoredMovies();
  const cartStatus = useCartStatus();
  const check = useTriggerCheck();

  const series = seriesQuery.data?.series ?? [];
  const movies = moviesQuery.data?.movies ?? [];
  const checks = [...series, ...movies].map((item) => time(item.last_checked));
  const lastCheck = Math.max(0, ...checks);
  const fresh = series.reduce((sum, entry) => sum + newToday(entry), 0);

  // A movie that was found is not looked for any more: its last check is the day it was found.
  const awaited = movies.filter((movie) => movie.status === "watching" && movie.enabled);
  const foundToday = movies.filter((movie) => movie.status !== "watching" && isToday(movie.last_checked)).length;
  const active = [...series.filter((entry) => entry.enabled), ...awaited];
  // The check runs on the server; it is over once every active entry has a new date. The lists follow on their own.
  const waiting = before !== null && active.some((item) => before.get(item.id) === (item.last_checked ?? ""));
  useEffect(() => {
    if (!waiting) return;
    const giveUp = window.setTimeout(() => setBefore(null), 180_000);
    return () => window.clearTimeout(giveUp);
  }, [waiting]);

  const startCheck = () => {
    const follow = () => setBefore(new Map(active.map((item) => [item.id, item.last_checked ?? ""])));
    check.mutate(undefined, {
      onSuccess: follow,
      onError: (error) => {
        // Already running: follow that one.
        if (error instanceof ApiError && error.status === 409) follow();
        else toast.error(errorText(error, t("The check could not start.")));
      },
    });
  };

  const loaded = seriesQuery.data && moviesQuery.data;
  let title = t("Monitor");
  if (loaded && active.length + series.length + movies.length > 0) {
    const news: string[] = [];
    if (fresh > 0) news.push(tn(fresh, "{n} new episode", "{n} new episodes"));
    if (foundToday > 0) news.push(tn(foundToday, "{n} movie found", "{n} movies found"));
    title = news.length > 0 ? t("{news} today", { news: joinNames(news) }) : t("Nothing new today");
  }
  const busy = check.isPending || waiting;
  let sub: string | undefined;
  if (busy && cartStatus.data?.is_running) sub = t("Checking between two downloads. This can take a while.");
  else if (loaded && series.length + movies.length > 0) {
    const what = t("Monitoring {series} and {movies}.", {
      series: tn(series.filter((entry) => entry.enabled).length, "{n} series", "{n} series"),
      movies: tn(awaited.length, "{n} movie", "{n} movies"),
    });
    const when = lastCheck > 0 ? t("Checked {ago}.", { ago: formatAgo(lastCheck) }) : `${t("Not checked yet")}.`;
    sub = `${what} ${when}`;
  } else if (loaded) sub = t("New episodes and awaited movies go to your cart by themselves.");

  const shownSeries = sortBy(series, sort, monitorName, (entry) => newToday(entry) * 1e15 + time(entry.last_checked));
  const shownMovies = sortBy(
    movies.filter((movie) => status === "all" || movie.status === status),
    sort,
    movieName,
    (movie) => (movie.status === "watching" ? 0 : 1e15) + time(movie.last_checked || movie.created_at),
  );
  const query = tab === "series" ? seriesQuery : moviesQuery;
  const opened = panel && panel.kind !== "movie" ? series.find((entry) => entry.id === panel.id) : undefined;

  return (
    <>
      <PageHeader title={title} sub={sub}>
        <Button disabled={busy || active.length === 0} onClick={startCheck}>
          <RefreshCw className={cn(busy && "animate-spin")} aria-hidden />
          {busy ? t("Checking") : t("Check now")}
        </Button>
      </PageHeader>

      <section className="flex flex-col gap-4 md:gap-8">
        <div className="flex flex-wrap items-center justify-between gap-x-5 gap-y-3.5">
          <Segmented<Tab>
            label={t("What to show")}
            className="max-md:w-full"
            value={tab}
            onChange={setTab}
            options={[
              { value: "series", label: t("Series"), dot: "bg-series" },
              { value: "movies", label: t("Movies"), dot: "bg-vod" },
            ]}
          />
          <div className="flex flex-wrap gap-2.5 max-md:w-full">
            {tab === "movies" && (
              <NativeSelect
                aria-label={t("Status")}
                className="max-md:flex-1"
                value={status}
                onChange={(event) => setStatus(event.target.value)}
              >
                <option value="all">{t("Every status")}</option>
                {Object.entries(MOVIE_STATUS).map(([value, { label }]) => (
                  <option key={value} value={value}>
                    {t(label)}
                  </option>
                ))}
              </NativeSelect>
            )}
            <NativeSelect
              aria-label={t("Order")}
              className="max-md:flex-1"
              value={sort}
              onChange={(event) => {
                setSort(event.target.value as Sort);
                localStorage.setItem(SORT_KEY, event.target.value);
              }}
            >
              {SORTS.map(([value, label]) => (
                <option key={value} value={value}>
                  {t(label)}
                </option>
              ))}
            </NativeSelect>
            {tab === "series" ? (
              <Button variant="outline" asChild>
                <Link to="/browse?type=series">
                  <Plus aria-hidden />
                  {t("Find a series")}
                </Link>
              </Button>
            ) : (
              <Button variant="outline" onClick={() => setPanel({ kind: "movie" })}>
                <Plus aria-hidden />
                {t("Wait for a movie")}
              </Button>
            )}
          </div>
        </div>

        {query.isLoading && <Loading />}
        {query.isError && <Problem error={query.error} onRetry={() => void query.refetch()} />}

        {tab === "series" && seriesQuery.data && (
          <>
            {shownSeries.length === 0 ? (
              <Empty title={t("No series yet")} sub={t("Open a series in Browse and choose “Monitor series”.")} />
            ) : (
              <ul className="border-b min-[131.25rem]:grid min-[131.25rem]:grid-cols-2 min-[131.25rem]:gap-x-14">
                {shownSeries.map((entry) => (
                  <SeriesRow
                    key={entry.id}
                    entry={entry}
                    onEpisodes={() => setPanel({ kind: "episodes", id: entry.id })}
                    onEdit={() => setPanel({ kind: "series", id: entry.id })}
                  />
                ))}
              </ul>
            )}
          </>
        )}
        {tab === "movies" && moviesQuery.data && (
          <>
            {shownMovies.length === 0 ? (
              <Empty
                title={movies.length > 0 ? t("No movie with this status") : t("Not waiting for any movie")}
                sub={
                  movies.length > 0
                    ? undefined
                    : t("Name a film that is not out yet. It is found as soon as a source adds it.")
                }
              />
            ) : (
              <ul className="border-b min-[131.25rem]:grid min-[131.25rem]:grid-cols-2 min-[131.25rem]:gap-x-14">
                {shownMovies.map((movie) => (
                  <MovieRow key={movie.id} movie={movie} onEdit={() => setPanel({ kind: "movie", movie })} />
                ))}
              </ul>
            )}
          </>
        )}
      </section>

      {panel?.kind === "episodes" && opened && (
        <MonitoredEpisodes
          entry={opened}
          onPlay={setPlaying}
          onEdit={() => setPanel({ kind: "series", id: opened.id })}
          onClose={() => setPanel(null)}
        />
      )}
      {panel?.kind === "series" && opened && (
        <MonitorPanel
          title={monitorToTitle(opened, monitorSources(opened))}
          entry={opened}
          onClose={() => setPanel(null)}
        />
      )}
      {panel?.kind === "movie" && <WaitForMoviePanel movie={panel.movie} onClose={() => setPanel(null)} />}
      {playing && <Player target={playing} onClose={() => setPlaying(null)} />}
    </>
  );
}
