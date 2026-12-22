import { Eye, Pencil, Search, Trash2, Tv } from "lucide-react";

import type { MonitoredSeries } from "@/api/types";
import { Button } from "@/components/ui/button";
import { Switch } from "@/components/ui/switch";
import { formatRelativeTime } from "@/lib/format";
import { Link } from "react-router-dom";
import { cn } from "@/lib/utils";
import {
  actionLabel,
  effectiveSeriesSources,
  scopeLabel,
  SERIES_BADGE_CLASS,
} from "./shared";
import { CoverImage } from "@/components/common/CoverImage";

interface SeriesCardProps {
  entry: MonitoredSeries;
  viewMode: "card" | "list";
  onToggleEnabled: (entry: MonitoredSeries, enabled: boolean) => void;
  onPreview: (entry: MonitoredSeries) => void;
  onEdit: (entry: MonitoredSeries) => void;
  onDelete: (entry: MonitoredSeries) => void;
}

function sourceBadge(entry: MonitoredSeries) {
  const sources = effectiveSeriesSources(entry);
  if (sources.length === 0) {
    return { label: "Any source", className: SERIES_BADGE_CLASS.anySource, title: "" };
  }
  if (sources.length === 1) {
    const only = sources[0]!;
    const label =
      (only.source_name || only.source_id) + (only.category ? ` (${only.category})` : "");
    return { label, className: SERIES_BADGE_CLASS.source, title: "" };
  }
  const title = sources
    .map((source) =>
      (source.source_name || source.source_id) +
      (source.category ? ` (${source.category})` : ""),
    )
    .join(", ");
  return {
    label: `${sources.length} sources`,
    className: SERIES_BADGE_CLASS.anySource,
    title,
  };
}

function ActionButtons({
  entry,
  compact,
  onPreview,
  onEdit,
  onDelete,
}: {
  entry: MonitoredSeries;
  compact: boolean;
  onPreview: (entry: MonitoredSeries) => void;
  onEdit: (entry: MonitoredSeries) => void;
  onDelete: (entry: MonitoredSeries) => void;
}) {
  const browseUrl = `/browse?type=series&search=${encodeURIComponent(
    entry.canonical_name || entry.series_name,
  )}`;
  return (
    <div className="flex items-center gap-1.5">
      <Link
        to={browseUrl}
        title="Find in Browse"
        className="inline-flex h-8 w-8 items-center justify-center rounded-md border text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
      >
        <Search className="size-4" aria-hidden />
      </Link>
      <Button
        size="sm"
        variant="outline"
        onClick={() => onPreview(entry)}
        title="Preview episodes"
      >
        <Eye aria-hidden />
        {compact ? "Preview" : ""}
      </Button>
      <Button size="sm" variant="outline" onClick={() => onEdit(entry)} title="Edit monitoring">
        <Pencil aria-hidden />
        {compact ? "Edit" : ""}
      </Button>
      <Button
        size="icon"
        variant="ghost"
        className="text-destructive hover:text-destructive"
        onClick={() => onDelete(entry)}
        title="Remove monitoring"
      >
        <Trash2 className="size-4" aria-hidden />
      </Button>
    </div>
  );
}

export function SeriesCard({
  entry,
  viewMode,
  onToggleEnabled,
  onPreview,
  onEdit,
  onDelete,
}: SeriesCardProps) {
  const source = sourceBadge(entry);
  const title = entry.canonical_name || entry.series_name;
  const badges = (
    <>
      <span
        className={cn(
          "inline-flex items-center rounded px-2 py-0.5 text-xs font-medium",
          SERIES_BADGE_CLASS.scope,
        )}
      >
        {scopeLabel(entry)}
      </span>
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
        {actionLabel(entry.action)}
      </span>
      {(entry.last_new_count ?? 0) > 0 && (
        <span
          className={cn(
            "inline-flex items-center gap-1 rounded px-2 py-0.5 text-xs font-semibold",
            SERIES_BADGE_CLASS.fresh,
          )}
        >
          {entry.last_new_count} new
        </span>
      )}
    </>
  );
  const stats = (
    <div className="flex flex-wrap gap-x-4 gap-y-0.5 text-xs text-muted-foreground">
      <span>Known: {(entry.known_episodes ?? []).length} eps</span>
      <span>Downloaded: {(entry.downloaded_episodes ?? []).length} eps</span>
      <span>Last checked: {formatRelativeTime(entry.last_checked)}</span>
    </div>
  );
  const toggle = (
    <Switch
      checked={entry.enabled}
      onCheckedChange={(checked) => onToggleEnabled(entry, checked)}
      aria-label={entry.enabled ? "Disable monitoring" : "Enable monitoring"}
    />
  );

  if (viewMode === "list") {
    return (
      <article
        className={cn(
          "flex items-center gap-4 rounded-lg border bg-card/40 p-3 transition-colors hover:border-primary/25",
          !entry.enabled && "opacity-55",
        )}
      >
        <Link
          to={`/browse?type=series&search=${encodeURIComponent(title)}`}
          title="Search in Browse"
          className="block h-16 w-12 shrink-0 overflow-hidden rounded-md"
        >
          <CoverImage src={entry.cover} alt="" icon={Tv} />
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
          <ActionButtons
            entry={entry}
            compact={false}
            onPreview={onPreview}
            onEdit={onEdit}
            onDelete={onDelete}
          />
        </div>
      </article>
    );
  }

  return (
    <article
      className={cn(
        "flex flex-col overflow-hidden rounded-lg border bg-card/40 transition-colors hover:border-primary/25",
        !entry.enabled && "opacity-55",
      )}
    >
      <Link
        to={`/browse?type=series&search=${encodeURIComponent(title)}`}
        title="Search in Browse"
        className="block aspect-[16/9] w-full overflow-hidden"
      >
        <CoverImage src={entry.cover} alt="" icon={Tv} />
      </Link>
      <div className="flex flex-1 flex-col gap-2.5 p-4">
        <h3 className="font-semibold break-words">{title}</h3>
        <div className="flex flex-wrap gap-1.5">{badges}</div>
        {stats}
        <div className="mt-auto flex items-center justify-between gap-2 pt-1">
          {toggle}
          <ActionButtons
            entry={entry}
            compact
            onPreview={onPreview}
            onEdit={onEdit}
            onDelete={onDelete}
          />
        </div>
      </div>
    </article>
  );
}
