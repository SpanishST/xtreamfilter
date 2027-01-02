import { useEffect, useMemo, useState } from "react";
import { LoaderCircle, Search, Settings2 } from "lucide-react";
import { Link, useNavigate, useSearchParams } from "react-router-dom";

import { useBrowse, useBrowseGroups, useCategoriesSummary } from "@/api/hooks/browse";
import { useCacheStatusPanel } from "@/api/hooks/settings";
import { useSources } from "@/api/hooks/sources";
import { isCatalogueRefreshing } from "@/api/live";
import type { ContentType } from "@/api/types";
import { CategoryUpdate } from "@/components/common/CategoryUpdate";
import { PageHeader } from "@/components/common/PageHeader";
import { Pager } from "@/components/common/Pager";
import { Segmented } from "@/components/common/Segmented";
import { Empty, Loading, Problem } from "@/components/common/states";
import { BulkPanel } from "@/components/panels/BulkPanel";
import { CategoriesPanel } from "@/components/panels/CategoriesPanel";
import { MoviePanel } from "@/components/panels/MoviePanel";
import { SeriesPanels } from "@/components/panels/SeriesPanels";
import { WaitForMoviePanel } from "@/components/panels/WaitForMoviePanel";
import { Player } from "@/components/player/Player";
import { Button } from "@/components/ui/button";
import { NativeSelect } from "@/components/ui/input";
import { Switch } from "@/components/ui/switch";
import { t, tn, type PlainText } from "@/i18n";
import { CONTENT_TYPES } from "@/lib/contentTypes";
import { formatCount } from "@/lib/format";
import { playTarget, toTitle, type PlayTarget, type Title } from "@/lib/titles";
import { useDebounced } from "@/lib/useDebounced";
import { useIsPhone } from "@/lib/useIsPhone";
import { cn } from "@/lib/utils";

import {
  activeCount,
  ADDED,
  DEFAULTS,
  loadFilters,
  PER_PAGE,
  RATINGS,
  saveFilters,
  SORTS,
  STATUSES,
  toParams,
  type Filters,
} from "./browseState";
import { ChannelRow, TitleCard } from "./Results";

const TYPES: ContentType[] = ["vod", "series", "live"];

type OpenPanel = { kind: "title"; title: Title } | { kind: "bulk" } | { kind: "categories" } | { kind: "wait" } | null;

export default function BrowsePage() {
  const [url] = useSearchParams();
  const navigate = useNavigate();
  const [initial] = useState(() => loadFilters(url));
  const [filters, setFilters] = useState<Filters>(initial.filters);
  const [search, setSearch] = useState(initial.search);
  const [page, setPage] = useState(1);
  const [filtersOpen, setFiltersOpen] = useState(false);
  const [selecting, setSelecting] = useState(false);
  const [selection, setSelection] = useState<Map<string, Title>>(new Map());
  const [panel, setPanel] = useState<OpenPanel>(null);
  const [playing, setPlaying] = useState<PlayTarget | null>(null);
  const isPhone = useIsPhone();

  // The link has done its job; a reload must not bring its search back.
  const fromLink = url.size > 0;
  useEffect(() => {
    if (fromLink) navigate("/browse", { replace: true });
  }, [fromLink, navigate]);
  useEffect(() => {
    saveFilters(filters, search);
  }, [filters, search]);

  const settledSearch = useDebounced(search);
  const sources = useSources();
  const status = useCacheStatusPanel();
  const summary = useCategoriesSummary(filters.follow);
  const categories = summary.data?.categories ?? [];
  const category = categories.find((item) => item.id === filters.category);

  // A deleted category must not leave an empty list behind.
  const categoryLost = Boolean(filters.category && summary.data && !category);
  // Nor must a source that was turned off or deleted.
  const enabled = (sources.data?.sources ?? []).filter((source) => source.enabled);
  const sourceLost = Boolean(filters.source && sources.data && !enabled.some(({ id }) => id === filters.source));
  // Only a series can be downloaded in part.
  const withSeries = category ? category.content_types.some((type) => type === "series") : filters.type === "series";
  // Only a movie can be awaited.
  const withMovies = category ? category.content_types.some((type) => type === "vod") : filters.type === "vod";
  const shownFilters = {
    ...filters,
    ...(categoryLost && { category: "" }),
    ...(sourceLost && { source: "", group: "" }),
    ...(filters.status === "partial" && !withSeries && { status: "all" }),
  };
  const types = category?.content_types ?? [filters.type];
  const oneType = types.length === 1 ? types[0] : null;
  const live = oneType === "live";

  const browse = useBrowse(toParams(shownFilters, settledSearch, page));
  const groups = useBrowseGroups(oneType ?? filters.type, shownFilters.source, filters.follow);
  const titles = useMemo(
    () => (browse.data?.items ?? []).map((item) => toTitle(item, oneType ?? filters.type)),
    [browse.data, oneType, filters.type],
  );
  const posters = titles.filter((title) => title.type !== "live");
  const channels = titles.filter((title) => title.type === "live");

  const change = (patch: Partial<Filters>) => {
    setFilters((previous) => ({ ...previous, ...patch }));
    setPage(1);
  };
  const changeSearch = (text: string) => {
    setSearch(text);
    setPage(1);
    // TMDB numbers only exist on movies and series.
    if (/^tmdb:/i.test(text.trim()) && filters.type === "live") change({ type: "vod", group: "", category: "" });
  };
  const goTo = (next: number) => {
    setPage(next);
    window.scrollTo({ top: 0 });
  };
  const clearFilters = () => {
    setSearch("");
    change({ ...DEFAULTS, type: filters.type, sort: filters.sort, follow: filters.follow, perPage: filters.perPage });
  };
  const toggle = (title: Title) =>
    setSelection((previous) => {
      const next = new Map(previous);
      if (!next.delete(title.key)) next.set(title.key, title);
      return next;
    });
  const stopSelecting = () => {
    setSelecting(false);
    setSelection(new Map());
  };

  const counts = status.query.data?.titles;
  const total = counts ? counts.live_streams + counts.vod_streams + counts.series : 0;
  const refreshing = isCatalogueRefreshing(status.query.data?.refresh_progress);
  // Nothing to show meanwhile: the titles come all together at the end.
  const firstRefresh = refreshing && counts !== undefined && total === 0;
  const active = activeCount(shownFilters);
  const dirty = active > 0 || search !== "";
  const hasRules = enabled.some((source) =>
    TYPES.some((type) => (source.filters?.[type]?.groups?.length ?? 0) + (source.filters?.[type]?.channels?.length ?? 0) > 0),
  );
  const emptyText = filters.follow && hasRules && total > 0
    ? dirty
      ? t("Your source filters may hide it. Turn them off here, use fewer words, or clear the search options.")
      : t("Your source filters may hide everything of this kind.")
    : dirty
      ? t("Try fewer words, or clear the filters.")
      : t("Titles show up after the first catalogue refresh.");
  const isId = /^tmdb:/i.test(settledSearch.trim());
  const found = browse.data?.total ?? 0;
  const foundText = oneType && !isId ? CONTENT_TYPES[oneType].count(found) : tn(found, "{n} title", "{n} titles");
  // The server sorts a view the first time it is asked for, and remembers it.
  const waiting = browse.isLoading || browse.isPlaceholderData;
  const slow = useDebounced(waiting, 1000) && waiting;
  const byWords = settledSearch.trim() !== "" && !isId;
  const sort = live ? undefined : SORTS.find((item) => item.value === filters.sort);
  const sortText = byWords ? t("best matches first") : sort ? t(sort.text) : "";
  const filtersShown = !isPhone || filtersOpen;

  const select = (key: "rating" | "added" | "status", label: string, options: [string, PlainText][]) => (
    <NativeSelect
      aria-label={label}
      className="flex-[1_1_130px] wide:w-[168px] wide:flex-none"
      value={shownFilters[key]}
      onChange={(event) => change({ [key]: event.target.value })}
    >
      {options.map(([value, text]) => (
        <option key={value} value={value}>
          {t(text)}
        </option>
      ))}
    </NativeSelect>
  );

  if (sources.data && sources.data.sources.length === 0) {
    return (
      <>
        <PageHeader title={t("Browse")} />
        <Empty title={t("No source yet")} sub={t("Add your provider first. Its movies, series and channels then show up here.")}>
          <Button asChild>
            <Link to="/">{t("Add a source")}</Link>
          </Button>
        </Empty>
      </>
    );
  }

  return (
    <>
      <PageHeader
        title={t("Browse")}
        sub={
          total > 0 && !isPhone
            ? tn(
                enabled.length,
                "Movies, series and channels from {n} source. Pick one to play it, download it or monitor it.",
                "Movies, series and channels from {n} sources. Pick one to play it, download it or monitor it.",
              )
            : undefined
        }
      >
        {isPhone && (
          <Button
            variant="outline"
            size="icon"
            aria-expanded={filtersOpen}
            aria-label={active > 0 ? tn(active, "Filters, {n} active", "Filters, {n} active") : t("Filters")}
            onClick={() => setFiltersOpen(!filtersOpen)}
            className="relative"
          >
            <Settings2 aria-hidden />
            {active > 0 && (
              <span
                aria-hidden
                className="absolute -top-2 -right-2 h-[18px] min-w-[18px] rounded-[9px] bg-primary px-1 text-center text-xs leading-[18px] text-primary-foreground"
              >
                {active}
              </span>
            )}
          </Button>
        )}
      </PageHeader>

      <div className="flex flex-col gap-4">
        <div className="flex flex-wrap items-center gap-x-4 gap-y-3.5">
          <label className="relative block min-w-0 flex-[1_1_300px]">
            <Search
              className="pointer-events-none absolute top-1/2 left-4 size-[18px] -translate-y-1/2 text-muted-foreground"
              aria-hidden
            />
            <input
              type="search"
              aria-label={t("Search the catalogue")}
              placeholder={t("Title, channel or tmdb:12345")}
              value={search}
              onChange={(event) => changeSearch(event.target.value)}
              className="min-h-12 w-full rounded-[10px] border border-input bg-background pr-3 pl-12 text-base placeholder:text-muted-foreground md:min-h-[52px] md:text-[17px]"
            />
          </label>
          <Segmented<ContentType | "">
            label={t("Content type")}
            className="max-md:w-full"
            value={category ? (oneType ?? "") : filters.type}
            onChange={(type) => {
              if (type) change({ type, group: "", category: "" });
              if (type === "live") stopSelecting();
            }}
            options={TYPES.map((type) => ({ value: type, label: CONTENT_TYPES[type].label, dot: CONTENT_TYPES[type].dot }))}
          />
        </div>

        {filtersShown && (
          <div className="flex flex-col gap-4 wide:flex-row wide:flex-wrap wide:items-start wide:justify-between wide:gap-x-10">
            <div role="group" aria-label={t("Your categories")} className="flex flex-wrap items-center gap-1.5">
              {[{ id: "", name: t("Everything"), count: null }, ...categories.map((item) => ({ id: item.id, name: item.name, count: item.title_count ?? 0 }))].map(
                (chip) => (
                  <button
                    key={chip.id}
                    type="button"
                    aria-pressed={shownFilters.category === chip.id}
                    onClick={() => change({ category: chip.id, group: "" })}
                    className={cn(
                      "min-h-11 max-w-full truncate rounded-lg border px-3",
                      shownFilters.category === chip.id ? "border-primary bg-secondary" : "border-input hover:bg-accent",
                    )}
                  >
                    {chip.name}
                    {chip.count !== null && <span className="text-muted-foreground"> {formatCount(chip.count)}</span>}
                  </button>
                ),
              )}
              <Button variant="link" size="inline" className="ml-1" onClick={() => setPanel({ kind: "categories" })}>
                {t("Edit categories")}
              </Button>
            </div>

            <div className="flex flex-wrap gap-2.5 wide:shrink-0 wide:flex-nowrap">
              <NativeSelect
                aria-label={t("Source")}
                className="flex-[1_1_130px] wide:w-[168px] wide:flex-none"
                value={shownFilters.source}
                onChange={(event) => change({ source: event.target.value, group: "" })}
              >
                <option value="">{t("Every source")}</option>
                {enabled.map((source) => (
                  <option key={source.id} value={source.id}>
                    {source.name}
                  </option>
                ))}
              </NativeSelect>
              {oneType && (
                <NativeSelect
                  aria-label={t("Group")}
                  className="flex-[1_1_130px] wide:w-[168px] wide:flex-none"
                  value={shownFilters.group}
                  onChange={(event) => change({ group: event.target.value })}
                >
                  <option value="">{t("Every group")}</option>
                  {shownFilters.group && !groups.data?.groups.some((group) => group.name === shownFilters.group) && (
                    <option value={shownFilters.group}>{shownFilters.group}</option>
                  )}
                  {groups.data?.groups.map((group) => (
                    <option key={group.name} value={group.name}>
                      {group.name} ({formatCount(group.count)})
                    </option>
                  ))}
                </NativeSelect>
              )}
              {!live && (
                <>
                  {select("rating", t("Rating"), RATINGS)}
                  {select("added", t("Added"), ADDED)}
                  {select("status", t("Download status"), withSeries ? STATUSES : STATUSES.filter(([value]) => value !== "partial"))}
                  <NativeSelect
                    aria-label={t("Order")}
                    className="flex-[1_1_130px] wide:w-[168px] wide:flex-none"
                    value={filters.sort}
                    onChange={(event) => change({ sort: event.target.value })}
                  >
                    {SORTS.map((sort) => (
                      <option key={sort.value} value={sort.value}>
                        {t(sort.label)}
                      </option>
                    ))}
                  </NativeSelect>
                </>
              )}
            </div>
          </div>
        )}
      </div>

      {firstRefresh && (
        <Empty
          title={t("Your catalogue is on its way")}
          sub={t("A refresh is running. Your titles show up here as soon as they are ready.")}
        >
          <Button variant="outline" asChild>
            <Link to="/">{t("See its progress")}</Link>
          </Button>
        </Empty>
      )}
      {refreshing && !firstRefresh && (
        <p role="status" className="flex items-center gap-2.5 text-muted-foreground">
          <LoaderCircle className="size-[18px] shrink-0 animate-spin" aria-hidden />
          {t("A refresh is running. You can keep browsing: the new titles show up here once they are ready.")}
        </p>
      )}

      <CategoryUpdate />

      <section
        aria-label={t("Results")}
        aria-busy={browse.isFetching}
        className={cn("flex flex-col gap-4", firstRefresh && "hidden")}
      >
        <div className="flex min-h-11 flex-wrap items-center justify-between gap-x-5 gap-y-2">
          <p aria-live="polite">
            {browse.data && slow && (
              <span className="flex items-center gap-2.5 text-muted-foreground">
                <LoaderCircle className="size-[18px] animate-spin" aria-hidden />
                {t("Sorting your titles. The first time takes a moment.")}
              </span>
            )}
            {browse.data && !slow && (
              <>
                <strong className="font-semibold">{foundText}</strong>{" "}
                <span className="text-muted-foreground">{sortText}</span>
              </>
            )}
          </p>
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
            {dirty && (
              <Button variant="link" size="inline" onClick={clearFilters}>
                {t("Clear filters")}
              </Button>
            )}
            {filtersShown && (
              <span className="flex min-h-11 flex-wrap items-center gap-x-3">
                {sources.data && !hasRules && (
                  <span className="text-muted-foreground">
                    {t("No rule yet.")}{" "}
                    <Link to="/filters" className="text-foreground underline underline-offset-4">
                      {t("Add one")}
                    </Link>
                  </span>
                )}
                <label
                  className="flex min-h-11 cursor-pointer items-center gap-3"
                  title={t("Shows only what your sources send to your players")}
                >
                  {t("Apply source filters")}
                  <Switch
                    checked={filters.follow && (hasRules || sources.data === undefined)}
                    disabled={sources.data !== undefined && !hasRules}
                    onCheckedChange={(follow) => change({ follow })}
                  />
                </label>
              </span>
            )}
            {!live && (
              <Button
                variant={isPhone ? "link" : "outline"}
                size={isPhone ? "inline" : "default"}
                onClick={() => (selecting ? stopSelecting() : setSelecting(true))}
              >
                {selecting ? t("Stop selecting") : isPhone ? t("Select") : t("Select several")}
              </Button>
            )}
          </div>
        </div>

        {browse.isError && <Problem error={browse.error} onRetry={() => void browse.refetch()} />}
        {browse.isLoading && (
          <div>
            <Loading label={slow ? t("Sorting your titles") : t("Loading the catalogue")} className={cn(slow && "pb-1")} />
            {slow && (
              <p className="text-sm text-muted-foreground">
                {t("The first time takes a moment. After that, this list opens at once.")}
              </p>
            )}
          </div>
        )}

        {browse.data && titles.length === 0 && !browse.isPlaceholderData && (
          <Empty
            title={dirty ? t("Nothing matches") : t("Nothing here yet")}
            sub={emptyText}
          >
            {filters.follow && hasRules && total > 0 && (
              <Button variant="outline" onClick={() => change({ follow: false })}>
                {t("Show hidden titles too")}
              </Button>
            )}
            {dirty && (
              <Button variant="outline" onClick={clearFilters}>
                {t("Clear filters")}
              </Button>
            )}
            {search.trim().length >= 2 && withMovies && (
              <Button variant="outline" onClick={() => setPanel({ kind: "wait" })}>
                {t("Monitor it instead")}
              </Button>
            )}
          </Empty>
        )}

        {posters.length > 0 && (
          <div
            className={cn(
              "grid grid-cols-3 gap-x-3 gap-y-4.5 transition-opacity md:grid-cols-[repeat(auto-fill,minmax(172px,1fr))] md:gap-x-5 md:gap-y-6.5 wide:grid-cols-[repeat(auto-fill,minmax(196px,1fr))]",
              browse.isPlaceholderData && "opacity-50",
            )}
          >
            {posters.map((title) => (
              <TitleCard
                key={title.key}
                title={title}
                selecting={selecting}
                selected={selection.has(title.key)}
                onOpen={() => (selecting ? toggle(title) : setPanel({ kind: "title", title }))}
              />
            ))}
          </div>
        )}
        {channels.length > 0 && (
          <ul className={cn("border-b transition-opacity wide:grid wide:grid-cols-2 wide:gap-x-12 min-[143.75rem]:grid-cols-3", browse.isPlaceholderData && "opacity-50")}>
            {channels.map((title) => (
              <ChannelRow
                key={title.key}
                title={title}
                onPlay={() => setPlaying(playTarget(title, title.variants[0]))}
              />
            ))}
          </ul>
        )}

        {found > PER_PAGE[0] && (
          <div className="flex flex-wrap items-center justify-between gap-4">
            <label className="flex items-center gap-2.5 text-muted-foreground">
              {t("Per page")}
              <NativeSelect value={filters.perPage} onChange={(event) => change({ perPage: Number(event.target.value) })}>
                {PER_PAGE.map((count) => (
                  <option key={count}>{count}</option>
                ))}
              </NativeSelect>
            </label>
            <Pager page={page} pages={Math.max(1, browse.data?.total_pages ?? 1)} onPage={goTo} />
          </div>
        )}
      </section>

      {selection.size > 0 && (
        <div className="sticky bottom-20 z-20 flex flex-wrap items-center justify-between gap-3 rounded-xl bg-primary py-3 pr-3.5 pl-5 text-primary-foreground md:bottom-4">
          <span role="status" className="font-semibold">
            {tn(selection.size, "{n} title selected", "{n} titles selected")}
          </span>
          <span className="flex gap-2.5">
            <Button
              variant="outline"
              className="border-control text-primary-foreground hover:bg-primary-foreground/10"
              onClick={() => setSelection(new Map())}
            >
              {t("Clear")}
            </Button>
            <Button
              className="bg-primary-foreground text-primary hover:bg-secondary"
              onClick={() => setPanel({ kind: "bulk" })}
            >
              {t("Review and add")}
            </Button>
          </span>
        </div>
      )}

      {panel?.kind === "title" && panel.title.type === "vod" && (
        <MoviePanel title={panel.title} onPlay={setPlaying} onClose={() => setPanel(null)} />
      )}
      {panel?.kind === "title" && panel.title.type === "series" && (
        <SeriesPanels title={panel.title} onPlay={setPlaying} onClose={() => setPanel(null)} />
      )}
      {panel?.kind === "categories" && <CategoriesPanel onClose={() => setPanel(null)} />}
      {panel?.kind === "wait" && <WaitForMoviePanel initialQuery={search.trim()} onClose={() => setPanel(null)} />}
      {panel?.kind === "bulk" && (
        <BulkPanel
          titles={[...selection.values()]}
          onRemove={(key) => {
            const next = new Map(selection);
            next.delete(key);
            setSelection(next);
            if (next.size === 0) setPanel(null);
          }}
          onDone={() => {
            setPanel(null);
            stopSelecting();
          }}
          onClose={() => setPanel(null)}
        />
      )}
      {playing && <Player target={playing} onClose={() => setPlaying(null)} />}
    </>
  );
}
