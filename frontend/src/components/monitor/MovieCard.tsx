import { ExternalLink, Film, Pencil, RotateCcw, Search, Trash2 } from "lucide-react";

import type { MonitoredMovie, MonitoredMovieSource } from "@/api/types";
import { Button } from "@/components/ui/button";
import { Switch } from "@/components/ui/switch";
import { formatRelativeTime } from "@/lib/format";
import { Link } from "react-router-dom";
import { cn } from "@/lib/utils";
import {
  actionLabel,
  MOVIE_STATUS_CLASS,
  MOVIE_STATUS_LABEL,
  SERIES_BADGE_CLASS,
} from "./shared";
import { CoverImage } from "@/components/common/CoverImage";

interface MovieCardProps {
  movie: MonitoredMovie;
  viewMode: "card" | "list";
  onToggleEnabled: (movie: MonitoredMovie, enabled: boolean) => void;
  onReWatch: (movie: MonitoredMovie) => void;
  onEdit: (movie: MonitoredMovie) => void;
  onDelete: (movie: MonitoredMovie) => void;
}

function movieSourceBadge(monitorSources: MonitoredMovieSource[] | undefined) {
  const sources = monitorSources ?? [];
  if (sources.length === 0) {
    return {
      label: "Any source",
      className: SERIES_BADGE_CLASS.anySource,
      title: "",
    };
  }
  if (sources.length === 1) {
    const only = sources[0]!;
    const cats = only.category_filter ?? [];
    const catLabel = cats.length > 0 ? ` (${cats.join(", ")})` : "";
    return {
      label: (only.source_name || only.source_id) + catLabel,
      className: SERIES_BADGE_CLASS.source,
      title: "",
    };
  }
  const title = sources
    .map((source) => source.source_name || source.source_id)
    .join(", ");
  return {
    label: `${sources.length} sources`,
    className: SERIES_BADGE_CLASS.anySource,
    title,
  };
}

export function MovieCard({
  movie,
  viewMode,
  onToggleEnabled,
  onReWatch,
  onEdit,
  onDelete,
}: MovieCardProps) {
  const title = movie.canonical_name || movie.movie_name;
  const source = movieSourceBadge(movie.monitor_sources);
  const status = String(movie.status || "watching");
  const canReWatch = movie.status === "found" || movie.status === "downloaded";
  const browseUrl = `/browse?type=vod&search=${encodeURIComponent(title)}`;

  const badges = (
    <>
      <span
        className={cn(
          "inline-flex items-center rounded px-2 py-0.5 text-xs font-medium",
          MOVIE_STATUS_CLASS[status] ?? MOVIE_STATUS_CLASS.watching,
        )}
      >
        {MOVIE_STATUS_LABEL[status] ?? status}
      </span>
      {movie.tmdb_id && (
        <a
          href={`https://www.themoviedb.org/movie/${movie.tmdb_id}`}
          target="_blank"
          rel="noopener"
          title="View on TMDB"
          className={cn(
            "inline-flex items-center gap-1 rounded px-2 py-0.5 text-xs font-medium hover:underline",
            SERIES_BADGE_CLASS.scope,
          )}
        >
          TMDB {movie.tmdb_id}
          <ExternalLink className="size-3" aria-hidden />
        </a>
      )}
      <span
        className={cn(
          "inline-flex items-center rounded px-2 py-0.5 text-xs font-medium",
          source.className,
        )}
        title={source.title || undefined}
      >
        {source.label}
      </span>
      <span
        className={cn(
          "inline-flex items-center rounded px-2 py-0.5 text-xs font-medium",
          SERIES_BADGE_CLASS.action,
        )}
      >
        {actionLabel(movie.action)}
      </span>
    </>
  );
  const stats = (
    <div className="text-xs text-muted-foreground">
      Last checked: {formatRelativeTime(movie.last_checked)}
    </div>
  );
  const toggle = (
    <Switch
      checked={movie.enabled}
      onCheckedChange={(checked) => onToggleEnabled(movie, checked)}
      aria-label={movie.enabled ? "Pause monitoring" : "Enable monitoring"}
    />
  );
  const actions = (
    <>
      <Link
        to={browseUrl}
        title="Find in Browse"
        className="inline-flex h-8 w-8 items-center justify-center rounded-md border text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
      >
        <Search className="size-4" aria-hidden />
      </Link>
      {canReWatch && (
        <Button
          size="sm"
          variant="outline"
          onClick={() => onReWatch(movie)}
          title="Reset to watching — will detect again on next check"
        >
          <RotateCcw aria-hidden />
          Re-watch
        </Button>
      )}
      <Button size="sm" variant="outline" onClick={() => onEdit(movie)} title="Edit monitor">
        <Pencil aria-hidden />
        {viewMode === "card" ? "Edit" : ""}
      </Button>
      <Button
        size="icon"
        variant="ghost"
        className="text-destructive hover:text-destructive"
        onClick={() => onDelete(movie)}
        title="Remove monitor"
      >
        <Trash2 className="size-4" aria-hidden />
      </Button>
    </>
  );

  if (viewMode === "list") {
    return (
      <article
        className={cn(
          "flex items-center gap-4 rounded-lg border bg-card/40 p-3 transition-colors hover:border-primary/25",
          !movie.enabled && "opacity-55",
        )}
      >
        <Link to={browseUrl} title="Search in Browse" className="block h-16 w-12 shrink-0 overflow-hidden rounded-md">
          <CoverImage src={movie.cover} alt="" icon={Film} />
        </Link>
        <div className="min-w-0 flex-1 space-y-1.5">
          <div className="flex flex-wrap items-center gap-2">
            <h3 className="min-w-0 font-semibold break-words">{title}</h3>
            <div className="flex flex-wrap gap-1.5">{badges}</div>
          </div>
          {stats}
        </div>
        <div className="flex shrink-0 items-center gap-3">
          {toggle}
          <div className="flex items-center gap-1.5">{actions}</div>
        </div>
      </article>
    );
  }

  return (
    <article
      className={cn(
        "flex flex-col overflow-hidden rounded-lg border bg-card/40 transition-colors hover:border-primary/25",
        !movie.enabled && "opacity-55",
      )}
    >
      <Link to={browseUrl} title="Search in Browse" className="block aspect-[16/9] w-full overflow-hidden">
        <CoverImage src={movie.cover} alt="" icon={Film} />
      </Link>
      <div className="flex flex-1 flex-col gap-2.5 p-4">
        <h3 className="font-semibold break-words">{title}</h3>
        <div className="flex flex-wrap gap-1.5">{badges}</div>
        {stats}
        <div className="mt-auto flex items-center justify-between gap-2 pt-1">
          {toggle}
          <div className="flex items-center gap-1.5">{actions}</div>
        </div>
      </div>
    </article>
  );
}
