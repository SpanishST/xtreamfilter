import { useEffect, useMemo, useState } from "react";
import { Clapperboard, Film, History as HistoryIcon, Search, Tv } from "lucide-react";

import { useDownloadHistory, HISTORY_PAGE_SIZE } from "@/api/hooks/history";
import { useSources } from "@/api/hooks/sources";
import type { HistoryItem } from "@/api/types";
import { EmptyState } from "@/components/common/EmptyState";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Skeleton } from "@/components/ui/skeleton";
import { Link } from "react-router-dom";
import { formatBytes, formatDateTime, episodeLabel } from "@/lib/format";
import { cn } from "@/lib/utils";

const ALL = "all";

function HistoryThumb({ icon, isSeries }: { icon?: string; isSeries: boolean }) {
  const [failed, setFailed] = useState(false);
  if (icon && !failed) {
    return (
      <img
        src={icon}
        alt=""
        loading="lazy"
        onError={() => setFailed(true)}
        className="h-[76px] w-[54px] rounded-md object-cover"
      />
    );
  }
  return (
    <div className="flex h-[76px] w-[54px] items-center justify-center rounded-md bg-gradient-to-br from-primary/15 to-black/40">
      {isSeries ? (
        <Tv className="size-6 text-primary/50" aria-hidden />
      ) : (
        <Clapperboard className="size-6 text-primary/50" aria-hidden />
      )}
    </div>
  );
}

function HistoryEntry({ item }: { item: HistoryItem }) {
  const isSeries = item.content_type === "series";
  const title = isSeries
    ? item.series_name || item.name || "Unknown series"
    : item.name || "Unknown movie";
  let subtitle = "";
  if (isSeries) {
    subtitle = episodeLabel(item.season, item.episode_num);
    if (item.episode_title || item.name) {
      subtitle += ` · ${item.episode_title || item.name}`;
    }
  }
  return (
    <article className="grid grid-cols-[54px_minmax(0,1fr)] items-center gap-3.5 rounded-lg border bg-card/40 p-3 transition-colors hover:border-primary/25 hover:bg-card/70 sm:grid-cols-[54px_minmax(0,1fr)_auto] sm:gap-4 sm:p-4">
      <HistoryThumb icon={item.icon} isSeries={isSeries} />
      <div className="min-w-0">
        <h3 className="font-semibold leading-snug break-words">{title}</h3>
        {subtitle && (
          <p className="mt-0.5 text-sm break-words text-muted-foreground">{subtitle}</p>
        )}
        <div className="mt-1.5 flex flex-wrap gap-1.5">
          <span
            className={cn(
              "inline-flex items-center gap-1 rounded px-2 py-0.5 text-xs font-medium",
              isSeries
                ? "bg-violet-500/15 text-violet-300"
                : "bg-sky-500/15 text-sky-300",
            )}
          >
            {isSeries ? <Tv className="size-3" aria-hidden /> : <Film className="size-3" aria-hidden />}
            {isSeries ? "Series episode" : "Film"}
          </span>
          <span className="inline-flex items-center rounded bg-muted px-2 py-0.5 text-xs text-muted-foreground">
            {item.source_name || item.source_id || "Unknown source"}
          </span>
          <span className="inline-flex items-center rounded bg-muted px-2 py-0.5 text-xs text-muted-foreground">
            {formatBytes(item.file_size)}
          </span>
          {item.grp && (
            <span className="inline-flex items-center rounded bg-muted px-2 py-0.5 text-xs text-muted-foreground">
              {item.grp}
            </span>
          )}
        </div>
        {item.file_path && (
          <p
            className="mt-1.5 max-w-[420px] truncate text-xs text-muted-foreground/70"
            title={item.file_path}
          >
            {item.file_path}
          </p>
        )}
      </div>
      <time className="col-start-2 text-xs whitespace-nowrap text-muted-foreground sm:col-start-3 sm:text-sm">
        {formatDateTime(item.completed_at)}
      </time>
    </article>
  );
}

export default function HistoryPage() {
  const [page, setPage] = useState(1);
  const [type, setType] = useState(ALL);
  const [source, setSource] = useState(ALL);
  const [searchInput, setSearchInput] = useState("");
  const [search, setSearch] = useState("");

  // Debounce the search box so typing doesn't refetch on every keystroke.
  useEffect(() => {
    const timer = setTimeout(() => setSearch(searchInput.trim()), 400);
    return () => clearTimeout(timer);
  }, [searchInput]);

  const { data: sourcesData } = useSources();
  const sources = useMemo(() => sourcesData?.sources ?? [], [sourcesData]);

  const { data, isLoading, isError, refetch, isFetching } = useDownloadHistory({
    page,
    type: type === ALL ? "" : type,
    source: source === ALL ? "" : source,
    search,
  });

  const items = data?.items ?? [];
  const total = data?.total ?? 0;
  const totalPages = Math.max(1, Math.ceil(total / HISTORY_PAGE_SIZE));
  const rangeStart = total ? (page - 1) * HISTORY_PAGE_SIZE + 1 : 0;
  const rangeEnd = total ? (page - 1) * HISTORY_PAGE_SIZE + items.length : 0;

  const changeFilter = (setter: (value: string) => void) => (value: string) => {
    setter(value);
    setPage(1);
  };

  if (isError) {
    return (
      <div className="space-y-5">
        <PageHeader />
        <div className="rounded-lg border border-destructive/30 bg-destructive/10 p-6 text-center">
          <p className="text-sm text-destructive">Failed to load download history.</p>
          <Button size="sm" variant="outline" className="mt-3" onClick={() => void refetch()}>
            Retry
          </Button>
        </div>
      </div>
    );
  }

  return (
    <div className="space-y-5">
      <PageHeader />

      <div className="flex flex-wrap items-center gap-2.5 rounded-lg border bg-card/40 p-3">
        <div className="relative min-w-[200px] flex-1">
          <Search
            className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-muted-foreground"
            aria-hidden
          />
          <Input
            type="search"
            placeholder="Search downloaded titles..."
            value={searchInput}
            onChange={(event) => {
              setSearchInput(event.target.value);
              setPage(1);
            }}
            className="pl-9"
            aria-label="Search downloaded titles"
          />
        </div>
        <Select value={type} onValueChange={changeFilter(setType)}>
          <SelectTrigger className="w-[140px]" aria-label="Filter by type">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ALL}>All Types</SelectItem>
            <SelectItem value="vod">Films</SelectItem>
            <SelectItem value="series">Series</SelectItem>
          </SelectContent>
        </Select>
        <Select value={source} onValueChange={changeFilter(setSource)}>
          <SelectTrigger className="w-[160px]" aria-label="Filter by source">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ALL}>All Sources</SelectItem>
            {sources.map((item) => (
              <SelectItem key={item.id} value={item.id}>
                {item.name || item.id}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <Button variant="outline" size="icon" onClick={() => void refetch()} aria-label="Refresh">
          <HistoryIcon className={cn("size-4", isFetching && "animate-spin")} aria-hidden />
        </Button>
      </div>

      <p className="text-sm text-muted-foreground" aria-live="polite">
        Showing{" "}
        <strong className="text-primary">
          {rangeStart}-{rangeEnd}
        </strong>{" "}
        of <strong className="text-primary">{total}</strong> downloads
      </p>

      {isLoading ? (
        <div className="space-y-2" role="status" aria-label="Loading history">
          {Array.from({ length: 6 }).map((_, index) => (
            <Skeleton key={index} className="h-[100px] w-full rounded-lg" />
          ))}
        </div>
      ) : items.length === 0 ? (
        <EmptyState
          icon={HistoryIcon}
          title="No downloads found"
          description="Completed downloads will appear here."
        />
      ) : (
        <div className="flex flex-col gap-2">
          {items.map((item) => (
            <HistoryEntry key={item.id} item={item} />
          ))}
        </div>
      )}

      {totalPages > 1 && (
        <nav
          className="flex flex-wrap items-center justify-center gap-2.5"
          aria-label="Download history pagination"
        >
          <Button
            variant="outline"
            size="sm"
            disabled={page <= 1}
            onClick={() => setPage((value) => Math.max(1, value - 1))}
          >
            Previous
          </Button>
          <span className="min-w-[110px] text-center text-sm text-muted-foreground">
            Page <strong className="text-foreground">{page}</strong> of{" "}
            <strong className="text-foreground">{totalPages}</strong>
          </span>
          <Button
            variant="outline"
            size="sm"
            disabled={page >= totalPages}
            onClick={() => setPage((value) => Math.min(totalPages, value + 1))}
          >
            Next
          </Button>
        </nav>
      )}
    </div>
  );
}

function PageHeader() {
  return (
    <div className="flex flex-wrap items-end justify-between gap-4">
      <div>
        <h1 className="text-2xl font-bold tracking-tight">Download History</h1>
        <p className="text-sm text-muted-foreground">Completed movie files and series episodes.</p>
      </div>
      <Button asChild>
        <Link to="/browse">
          <Search aria-hidden />
          Browse Catalog
        </Link>
      </Button>
    </div>
  );
}
