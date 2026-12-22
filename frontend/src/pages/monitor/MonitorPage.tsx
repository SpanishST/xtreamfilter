import { useEffect, useMemo, useRef, useState } from "react";
import { toast } from "sonner";
import {
  ArrowDownAZ,
  ArrowUpAZ,
  Clapperboard,
  LayoutGrid,
  List,
  Loader2,
  Plus,
  Radar,
  RefreshCw,
  type LucideIcon,
} from "lucide-react";

import {
  useDeleteMovie,
  useDeleteSeries,
  useMonitoredMovies,
  useMonitoredSeries,
  useTriggerCheck,
  useUpdateMovie,
  useUpdateSeries,
} from "@/api/hooks/monitor";
import { ApiError } from "@/api/client";
import type { MonitoredMovie, MonitoredSeries, PreviewEpisode } from "@/api/types";
import { ConfirmDialog } from "@/components/common/ConfirmDialog";
import { EmptyState } from "@/components/common/EmptyState";
import { AddMovieDialog } from "@/components/monitor/AddMovieDialog";
import { EditMovieDialog } from "@/components/monitor/EditMovieDialog";
import { EpisodesPreviewDialog } from "@/components/monitor/EpisodesPreviewDialog";
import { MovieCard } from "@/components/monitor/MovieCard";
import { RedownloadDialog } from "@/components/monitor/RedownloadDialog";
import { SeriesCard } from "@/components/monitor/SeriesCard";
import { SeriesEditDialog } from "@/components/monitor/SeriesEditDialog";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Link } from "react-router-dom";
import { cn } from "@/lib/utils";

type Tab = "series" | "movies";
type ViewMode = "card" | "list";
type SortOrder = "none" | "asc" | "desc";

const VIEW_MODE_KEY = "monitor-view-mode";
const SORT_ORDER_KEY = "monitor-sort-order";

const SORT_LABEL: Record<SortOrder, string> = {
  none: "A↕Z",
  asc: "A→Z",
  desc: "Z→A",
};

function readStored<T extends string>(key: string, allowed: readonly T[], fallback: T): T {
  try {
    const value = window.localStorage.getItem(key);
    return allowed.includes(value as T) ? (value as T) : fallback;
  } catch {
    return fallback;
  }
}

function sortByName<T>(
  items: T[],
  order: SortOrder,
  getName: (item: T) => string,
): T[] {
  if (order === "none") return items;
  return [...items].sort((a, b) =>
    getName(a).toLowerCase().localeCompare(getName(b).toLowerCase()),
  );
}

function ViewToggle({
  viewMode,
  onChange,
}: {
  viewMode: ViewMode;
  onChange: (mode: ViewMode) => void;
}) {
  return (
    <div className="flex overflow-hidden rounded-md border">
      {(
        [
          { mode: "card" as const, icon: LayoutGrid, label: "Card view" },
          { mode: "list" as const, icon: List, label: "List view" },
        ]
      ).map(({ mode, icon: Icon, label }) => (
        <button
          key={mode}
          type="button"
          title={label}
          aria-label={label}
          aria-pressed={viewMode === mode}
          onClick={() => onChange(mode)}
          className={cn(
            "flex h-8 w-9 items-center justify-center transition-colors",
            viewMode === mode
              ? "bg-primary/15 text-primary"
              : "text-muted-foreground hover:bg-muted hover:text-foreground",
          )}
        >
          <Icon className="size-4" aria-hidden />
        </button>
      ))}
    </div>
  );
}

function SortButton({ order, onToggle }: { order: SortOrder; onToggle: () => void }) {
  const Icon: LucideIcon = order === "asc" ? ArrowUpAZ : order === "desc" ? ArrowDownAZ : ArrowDownAZ;
  return (
    <Button
      size="sm"
      variant="outline"
      onClick={onToggle}
      title="Sort by name"
      aria-label={`Sort by name: ${SORT_LABEL[order]}`}
    >
      <Icon aria-hidden />
      {SORT_LABEL[order]}
    </Button>
  );
}

function ListSkeleton() {
  return (
    <div className="space-y-3" role="status" aria-label="Loading monitored items">
      {Array.from({ length: 4 }).map((_, index) => (
        <Skeleton key={index} className="h-24 w-full" />
      ))}
    </div>
  );
}

export default function MonitorPage() {
  const [tab, setTab] = useState<Tab>("series");
  const [viewMode, setViewMode] = useState<ViewMode>(() =>
    readStored<ViewMode>(VIEW_MODE_KEY, ["card", "list"], "card"),
  );
  const [sortOrder, setSortOrder] = useState<SortOrder>(() =>
    readStored<SortOrder>(SORT_ORDER_KEY, ["none", "asc", "desc"], "none"),
  );

  useEffect(() => {
    try {
      window.localStorage.setItem(VIEW_MODE_KEY, viewMode);
    } catch {
      /* storage unavailable — ignore */
    }
  }, [viewMode]);
  useEffect(() => {
    try {
      window.localStorage.setItem(SORT_ORDER_KEY, sortOrder);
    } catch {
      /* storage unavailable — ignore */
    }
  }, [sortOrder]);

  const seriesQuery = useMonitoredSeries();
  const moviesQuery = useMonitoredMovies();
  const updateSeries = useUpdateSeries();
  const deleteSeries = useDeleteSeries();
  const updateMovie = useUpdateMovie();
  const deleteMovie = useDeleteMovie();
  const triggerCheck = useTriggerCheck();

  const [checking, setChecking] = useState(false);
  const checkTimer = useRef<number | null>(null);
  useEffect(
    () => () => {
      if (checkTimer.current !== null) window.clearTimeout(checkTimer.current);
    },
    [],
  );

  // Dialog / confirm state.
  const [editEntry, setEditEntry] = useState<MonitoredSeries | null>(null);
  const [previewEntry, setPreviewEntry] = useState<MonitoredSeries | null>(null);
  const [redownload, setRedownload] = useState<{
    entry: MonitoredSeries;
    episodes: PreviewEpisode[];
  } | null>(null);
  const [addMovieOpen, setAddMovieOpen] = useState(false);
  const [editMovie, setEditMovie] = useState<MonitoredMovie | null>(null);
  const [confirmSeries, setConfirmSeries] = useState<MonitoredSeries | null>(null);
  const [confirmMovie, setConfirmMovie] = useState<MonitoredMovie | null>(null);
  const [movieStatusFilter, setMovieStatusFilter] = useState("all");

  const seriesData = seriesQuery.data;
  const moviesData = moviesQuery.data;
  const series = useMemo(() => seriesData?.series ?? [], [seriesData]);
  const movies = useMemo(() => moviesData?.movies ?? [], [moviesData]);

  const visibleSeries = useMemo(
    () =>
      sortByName(
        series,
        sortOrder,
        (entry) => entry.canonical_name || entry.series_name || "",
      ),
    [series, sortOrder],
  );
  const visibleMovies = useMemo(() => {
    const filtered =
      movieStatusFilter === "all"
        ? movies
        : movies.filter((movie) => movie.status === movieStatusFilter);
    return sortByName(
      filtered,
      sortOrder,
      (movie) => movie.canonical_name || movie.movie_name || "",
    );
  }, [movies, movieStatusFilter, sortOrder]);

  const cycleSort = () =>
    setSortOrder((order) => (order === "none" ? "asc" : order === "asc" ? "desc" : "none"));

  const onCheckNow = async () => {
    try {
      await triggerCheck.mutateAsync();
      toast.info("Monitoring check started");
      setChecking(true);
      if (checkTimer.current !== null) window.clearTimeout(checkTimer.current);
      checkTimer.current = window.setTimeout(() => setChecking(false), 30_000);
    } catch (error) {
      if (error instanceof ApiError && error.status === 409) {
        toast.info("Monitoring check already in progress");
      } else {
        toast.error("Failed to trigger check");
      }
    }
  };

  const onToggleSeries = (entry: MonitoredSeries, enabled: boolean) => {
    updateSeries.mutate(
      { id: entry.id, payload: { enabled } },
      {
        onSuccess: () =>
          toast.info(enabled ? "Monitoring enabled" : "Monitoring paused"),
        onError: () => toast.error("Error updating"),
      },
    );
  };

  const onToggleMovie = (movie: MonitoredMovie, enabled: boolean) => {
    updateMovie.mutate(
      { id: movie.id, payload: { enabled } },
      {
        onSuccess: () =>
          toast.info(enabled ? "Monitoring enabled" : "Monitoring paused"),
        onError: () => toast.error("Error updating"),
      },
    );
  };

  const onReWatch = (movie: MonitoredMovie) => {
    updateMovie.mutate(
      { id: movie.id, payload: { status: "watching" } },
      {
        onSuccess: () =>
          toast.info("Reset to watching — will check on next refresh"),
        onError: () => toast.error("Error resetting"),
      },
    );
  };

  const confirmDeleteSeries = async () => {
    if (!confirmSeries) return;
    const name = confirmSeries.canonical_name || confirmSeries.series_name;
    try {
      await deleteSeries.mutateAsync(confirmSeries.id);
      toast.info(`Removed: ${name}`);
    } catch {
      toast.error("Error removing");
    }
  };

  const confirmDeleteMovie = async () => {
    if (!confirmMovie) return;
    const name = confirmMovie.canonical_name || confirmMovie.movie_name;
    try {
      await deleteMovie.mutateAsync(confirmMovie.id);
      toast.info(`Removed: ${name}`);
    } catch {
      toast.error("Error removing");
    }
  };

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-2xl font-bold tracking-tight">Monitor</h1>
        <p className="text-sm text-muted-foreground">
          Watch series and movies for new episodes or releases.
        </p>
      </div>

      <Tabs value={tab} onValueChange={(value) => setTab(value as Tab)}>
        <div className="flex flex-wrap items-center gap-3">
          <TabsList>
            <TabsTrigger value="series">
              <Radar className="size-4" aria-hidden />
              Series
            </TabsTrigger>
            <TabsTrigger value="movies">
              <Clapperboard className="size-4" aria-hidden />
              Movies
            </TabsTrigger>
          </TabsList>

          <div className="ml-auto flex flex-wrap items-center gap-2">
            {tab === "series" ? (
              <>
                <Button size="sm" onClick={onCheckNow} disabled={checking}>
                  {checking ? (
                    <Loader2 className="animate-spin" aria-hidden />
                  ) : (
                    <RefreshCw aria-hidden />
                  )}
                  Check Now
                </Button>
                {checking && (
                  <span className="text-xs text-muted-foreground">
                    Checking for new episodes…
                  </span>
                )}
              </>
            ) : (
              <>
                <Button size="sm" onClick={() => setAddMovieOpen(true)}>
                  <Plus aria-hidden />
                  Add Movie
                </Button>
                <Select value={movieStatusFilter} onValueChange={setMovieStatusFilter}>
                  <SelectTrigger className="h-8 w-[140px]" aria-label="Filter by status">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="all">All</SelectItem>
                    <SelectItem value="watching">Watching</SelectItem>
                    <SelectItem value="found">Found</SelectItem>
                    <SelectItem value="downloaded">Downloaded</SelectItem>
                  </SelectContent>
                </Select>
              </>
            )}
            <ViewToggle viewMode={viewMode} onChange={setViewMode} />
            <SortButton order={sortOrder} onToggle={cycleSort} />
          </div>
        </div>
      </Tabs>

      {tab === "series" ? (
        seriesQuery.isLoading ? (
          <ListSkeleton />
        ) : seriesQuery.isError ? (
          <div className="rounded-lg border border-destructive/30 bg-destructive/10 p-6 text-center">
            <p className="text-sm text-destructive">Failed to load monitored series.</p>
            <Button
              size="sm"
              variant="outline"
              className="mt-3"
              onClick={() => void seriesQuery.refetch()}
            >
              Retry
            </Button>
          </div>
        ) : visibleSeries.length === 0 ? (
          <EmptyState
            icon={Radar}
            title="No monitored series"
            description={
              <>
                Go to the{" "}
                <Link to="/browse" className="text-primary hover:underline">
                  Browse page
                </Link>
                , find a series, and start monitoring it.
              </>
            }
          />
        ) : viewMode === "list" ? (
          <div className="flex flex-col gap-3">
            {visibleSeries.map((entry) => (
              <SeriesCard
                key={entry.id}
                entry={entry}
                viewMode="list"
                onToggleEnabled={onToggleSeries}
                onPreview={setPreviewEntry}
                onEdit={setEditEntry}
                onDelete={setConfirmSeries}
              />
            ))}
          </div>
        ) : (
          <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-3">
            {visibleSeries.map((entry) => (
              <SeriesCard
                key={entry.id}
                entry={entry}
                viewMode="card"
                onToggleEnabled={onToggleSeries}
                onPreview={setPreviewEntry}
                onEdit={setEditEntry}
                onDelete={setConfirmSeries}
              />
            ))}
          </div>
        )
      ) : moviesQuery.isLoading ? (
        <ListSkeleton />
      ) : moviesQuery.isError ? (
        <div className="rounded-lg border border-destructive/30 bg-destructive/10 p-6 text-center">
          <p className="text-sm text-destructive">Failed to load monitored movies.</p>
          <Button
            size="sm"
            variant="outline"
            className="mt-3"
            onClick={() => void moviesQuery.refetch()}
          >
            Retry
          </Button>
        </div>
      ) : visibleMovies.length === 0 ? (
        <EmptyState
          icon={Clapperboard}
          title="No monitored movies"
          description="Click Add Movie to watch for a film that isn't in your catalogue yet. You can search by title or enter a TMDB ID — it will be downloaded automatically when it becomes available."
        />
      ) : viewMode === "list" ? (
        <div className="flex flex-col gap-3">
          {visibleMovies.map((movie) => (
            <MovieCard
              key={movie.id}
              movie={movie}
              viewMode="list"
              onToggleEnabled={onToggleMovie}
              onReWatch={onReWatch}
              onEdit={setEditMovie}
              onDelete={setConfirmMovie}
            />
          ))}
        </div>
      ) : (
        <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-3">
          {visibleMovies.map((movie) => (
            <MovieCard
              key={movie.id}
              movie={movie}
              viewMode="card"
              onToggleEnabled={onToggleMovie}
              onReWatch={onReWatch}
              onEdit={setEditMovie}
              onDelete={setConfirmMovie}
            />
          ))}
        </div>
      )}

      {editEntry && (
        <SeriesEditDialog
          key={editEntry.id}
          entry={editEntry}
          open={editEntry !== null}
          onOpenChange={(open) => {
            if (!open) setEditEntry(null);
          }}
        />
      )}

      {previewEntry && (
        <EpisodesPreviewDialog
          key={previewEntry.id}
          entry={previewEntry}
          open={previewEntry !== null}
          onOpenChange={(open) => {
            if (!open) setPreviewEntry(null);
          }}
          onReddownload={(episodes) => {
            setRedownload({ entry: previewEntry, episodes });
            setPreviewEntry(null);
          }}
        />
      )}

      {redownload && (
        <RedownloadDialog
          key={`${redownload.entry.id}-rd`}
          entry={redownload.entry}
          episodes={redownload.episodes}
          open={redownload !== null}
          onOpenChange={(open) => {
            if (!open) setRedownload(null);
          }}
        />
      )}

      <AddMovieDialog
        open={addMovieOpen}
        onOpenChange={setAddMovieOpen}
        onAdded={() => setTab("movies")}
      />

      {editMovie && (
        <EditMovieDialog
          key={editMovie.id}
          movie={editMovie}
          open={editMovie !== null}
          onOpenChange={(open) => {
            if (!open) setEditMovie(null);
          }}
        />
      )}

      <ConfirmDialog
        open={confirmSeries !== null}
        onOpenChange={(open) => {
          if (!open) setConfirmSeries(null);
        }}
        title="Remove monitoring?"
        description={
          confirmSeries
            ? `Remove monitoring for "${confirmSeries.canonical_name || confirmSeries.series_name}"?`
            : ""
        }
        confirmLabel="Remove"
        destructive
        onConfirm={() => void confirmDeleteSeries()}
      />

      <ConfirmDialog
        open={confirmMovie !== null}
        onOpenChange={(open) => {
          if (!open) setConfirmMovie(null);
        }}
        title="Remove monitoring?"
        description={
          confirmMovie
            ? `Remove monitoring for "${confirmMovie.canonical_name || confirmMovie.movie_name}"?`
            : ""
        }
        confirmLabel="Remove"
        destructive
        onConfirm={() => void confirmDeleteMovie()}
      />
    </div>
  );
}
