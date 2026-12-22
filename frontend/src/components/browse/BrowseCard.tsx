import { useState } from "react";
import {
  Check,
  ChevronDown,
  ExternalLink,
  History,
  Play,
  SatelliteDish,
  ShoppingCart,
  Star,
} from "lucide-react";

import type { BrowseCategory, BrowseItem, ContentType } from "@/api/types";
import { useItemDownloadHistory } from "@/api/hooks/browse";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { cn } from "@/lib/utils";
import { formatBytes, formatDateTime } from "@/lib/format";

import type { BrowseCandidate, CartTarget, MonitorTarget, PlayTarget } from "./types";
import { candidateForGroup, candidateForItem, isRecentAdded, tmdbUrl } from "./selection";
import { categoryIconGlyph } from "./types";

interface BrowseCardProps {
  item: BrowseItem;
  /** True when the response uses grouped results. */
  grouped: boolean;
  /** Current tab — fallback content type for items without one. */
  fallbackType: ContentType;
  inCategoryView: boolean;
  categories: BrowseCategory[];
  selectionMode: boolean;
  selected: boolean;
  onToggleSelect: (candidate: BrowseCandidate) => void;
  onPlay: (target: PlayTarget) => void;
  onAddToCart: (target: CartTarget) => void;
  onMonitor: (target: MonitorTarget) => void;
  onToggleCategory: (category: BrowseCategory, item: BrowseItem, contentType: ContentType) => void;
}

function typeLabel(contentType: string): string {
  return contentType === "live" ? "Live" : contentType === "vod" ? "Film" : "Series";
}

function PosterImage({ src, placeholder, live }: { src?: string; placeholder: string; live: boolean }) {
  const [failed, setFailed] = useState(false);
  if (src && !failed) {
    return (
      <img
        src={src}
        alt=""
        loading="lazy"
        decoding="async"
        onError={() => setFailed(true)}
        className={cn("h-full w-full object-cover", live && "object-contain bg-black/60 p-2")}
      />
    );
  }
  return (
    <div
      className={cn(
        "flex h-full w-full items-center justify-center text-4xl",
        live ? "bg-gradient-to-br from-sky-950 to-black" : "bg-gradient-to-br from-card to-black/60",
      )}
      aria-hidden
    >
      {placeholder}
    </div>
  );
}

/** Categories an item belongs to (manual membership; summary lacks cached items). */
function itemCategories(item: BrowseItem, contentType: ContentType, categories: BrowseCategory[]): BrowseCategory[] {
  return categories.filter((cat) =>
    (cat.items ?? []).some(
      (entry) =>
        entry.source_id === item.source_id &&
        String(entry.id) === String(item.id) &&
        entry.content_type === contentType,
    ),
  );
}

/** Hover badge that lazily loads the newest download events for a title. */
function DownloadHistoryBadge({
  contentType,
  downloaded,
  episodeCount,
  keys,
}: {
  contentType: string;
  downloaded?: boolean;
  episodeCount?: number;
  keys: { source_id: string; content_type: string; stream_id: string }[];
}) {
  const [open, setOpen] = useState(false);
  const history = useItemDownloadHistory(open ? keys : []);
  const enabled = open && keys.length > 0;

  const showBadge =
    (contentType === "vod" && downloaded) ||
    (contentType === "series" && Number(episodeCount) > 0);
  if (!showBadge) return null;

  const count = Number(episodeCount ?? 0);
  const label =
    contentType === "vod"
      ? "Show recent downloads"
      : `${count} ${count === 1 ? "episode" : "episodes"} downloaded. Show recent downloads`;

  return (
    <span
      className="absolute right-2 top-2 z-10"
      onMouseEnter={() => setOpen(true)}
      onMouseLeave={() => setOpen(false)}
    >
      <button
        type="button"
        aria-label="Show recent downloads"
        title={label}
        onFocus={() => setOpen(true)}
        onBlur={() => setOpen(false)}
        onClick={(event) => event.stopPropagation()}
        className="flex items-center gap-1 rounded-full border border-primary/40 bg-black/70 px-2 py-0.5 text-xs text-primary"
      >
        <History className="size-3" aria-hidden />
        {contentType === "series" && count > 0 ? count : ""}
      </button>
      {open && (
        <span className="absolute right-0 top-full z-20 mt-1 block w-64 rounded-md border bg-popover p-2 text-left shadow-lg">
          {!enabled || history.isFetching ? (
            <span className="block px-1 py-2 text-xs text-muted-foreground">
              Loading recent downloads…
            </span>
          ) : history.isError ? (
            <span className="block px-1 py-2 text-xs text-destructive">
              Could not load download history.
            </span>
          ) : (history.data?.items ?? []).length === 0 ? (
            <span className="block px-1 py-2 text-xs text-muted-foreground">No recent downloads.</span>
          ) : (
            <span className="block space-y-2">
              {(history.data?.items ?? []).map((entry, index) => {
                const isSeries = entry.content_type === "series";
                let title = entry.name || "Unknown download";
                if (isSeries) {
                  const season = String(entry.season ?? 1).padStart(2, "0");
                  const episode = String(entry.episode_num ?? 0).padStart(2, "0");
                  title = `${entry.series_name || "Series"} S${season}E${episode}`;
                  if (entry.episode_title && entry.episode_title !== entry.name) {
                    title += ` - ${entry.episode_title}`;
                  }
                }
                return (
                  <span key={index} className="block border-b border-muted/40 pb-1 last:border-0 last:pb-0">
                    <span className="block truncate text-xs font-medium text-foreground">{title}</span>
                    <span className="mt-0.5 flex flex-wrap gap-x-2 text-[11px] text-muted-foreground">
                      <span>{entry.source_name || entry.source_id || "Unknown source"}</span>
                      <span>{formatDateTime(entry.completed_at)}</span>
                      {entry.file_size ? <span>{formatBytes(entry.file_size)}</span> : null}
                    </span>
                  </span>
                );
              })}
            </span>
          )}
        </span>
      )}
    </span>
  );
}

/** "+" button listing manual categories; toggles membership on click. */
function CategoryMenu({
  item,
  contentType,
  categories,
  hasCategories,
  onToggleCategory,
  inline = false,
}: {
  item: BrowseItem;
  contentType: ContentType;
  categories: BrowseCategory[];
  hasCategories: boolean;
  onToggleCategory: BrowseCardProps["onToggleCategory"];
  inline?: boolean;
}) {
  const manual = categories.filter((cat) => cat.mode === "manual");
  const memberIds = new Set(
    categories
      .filter((cat) => cat.mode === "manual")
      .filter((cat) =>
        (cat.items ?? []).some(
          (entry) =>
            entry.source_id === item.source_id &&
            String(entry.id) === String(item.id) &&
            entry.content_type === contentType,
        ),
      )
      .map((cat) => cat.id),
  );

  const trigger = (
    <button
      type="button"
      aria-label="Add to category"
      title="Add to custom category"
      onClick={(event) => event.stopPropagation()}
      className={cn(
        "flex items-center justify-center rounded-full border font-bold",
        inline ? "size-5 text-xs" : "absolute left-2 top-2 z-10 size-6 text-sm",
        hasCategories
          ? "border-primary/60 bg-primary/20 text-primary"
          : "border-muted-foreground/40 bg-black/60 text-muted-foreground hover:text-foreground",
      )}
    >
      +
    </button>
  );

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        {inline ? <span className="relative inline-flex">{trigger}</span> : trigger}
      </DropdownMenuTrigger>
      <DropdownMenuContent align="start" className="w-52">
        {manual.length === 0 && (
          <div className="px-2 py-1.5 text-sm text-muted-foreground">No manual categories</div>
        )}
        {manual.map((cat) => (
          <DropdownMenuItem
            key={cat.id}
            onSelect={(event) => {
              event.stopPropagation();
              onToggleCategory(cat, item, contentType);
            }}
          >
            <Check
              className={cn("size-4", memberIds.has(cat.id) ? "text-primary" : "text-transparent")}
              aria-hidden
            />
            <span aria-hidden>{categoryIconGlyph(cat.icon)}</span>
            <span className="truncate">{cat.name}</span>
          </DropdownMenuItem>
        ))}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

export function BrowseCard({
  item,
  grouped,
  fallbackType,
  inCategoryView,
  categories,
  selectionMode,
  selected,
  onToggleSelect,
  onPlay,
  onAddToCart,
  onMonitor,
  onToggleCategory,
}: BrowseCardProps) {
  const isGroup = grouped && Number(item.count ?? 1) > 1;
  const groupType = (isGroup ? item.items?.[0]?.content_type : item.content_type) ?? fallbackType;
  const displayItem = isGroup ? { ...item, name: item.name, icon: item.icon } : item;
  const contentType = (isGroup ? groupType : (item.content_type ?? fallbackType)) as ContentType;
  const selectable = contentType === "vod" || contentType === "series";

  const candidate = isGroup
    ? candidateForGroup(item, fallbackType)
    : candidateForItem(item, fallbackType);

  const cats = itemCategories(displayItem, contentType, categories);
  const isNew = isRecentAdded(displayItem.added, 7);
  const poster = displayItem.icon || displayItem.cover || undefined;
  const placeholderIcon = contentType === "live" ? "📡" : contentType === "series" ? "📺" : "🎬";
  const tmdbHref = tmdbUrl(contentType, displayItem.tmdb_id);
  const sourceName = displayItem.source_name ?? "Unknown";

  const playTarget = (): PlayTarget => ({
    contentType,
    sourceId: String(isGroup ? item.items?.[0]?.source_id ?? item.source_id : item.source_id),
    itemId: String(isGroup ? item.items?.[0]?.id ?? item.id : item.id),
    name: displayItem.name,
    icon: poster ?? "",
    group: displayItem.group ?? "",
    ext:
      (isGroup ? item.items?.[0]?.container_extension : item.container_extension) ??
      (contentType === "live" ? "ts" : "mp4"),
  });

  const cartTarget = (): CartTarget => ({
    sourceId: String(item.source_id),
    itemId: String(item.id),
    contentType: contentType as "vod" | "series",
    name: displayItem.name,
    icon: poster ?? "",
    group: displayItem.group ?? "",
    ext: item.container_extension ?? "mp4",
    allSources: isGroup
      ? (item.items ?? []).map((sub) => ({
          source_id: sub.source_id,
          source_name: sub.source_name || "Unknown",
          item_id: String(sub.id),
          name: sub.name,
          icon: sub.icon || sub.cover || "",
          group: sub.group || "",
          container_extension: sub.container_extension || "mp4",
        }))
      : undefined,
  });

  const monitorTarget = (): MonitorTarget => ({
    sourceId: String(item.source_id),
    seriesId: String(item.id),
    seriesName: displayItem.name,
    icon: poster ?? "",
    sourceName,
    allSources: isGroup
      ? (() => {
          const seen = new Set<string>();
          const out: MonitorTarget["allSources"] = [];
          for (const sub of item.items ?? []) {
            const key = `${sub.source_id}|${sub.id}`;
            if (seen.has(key)) continue;
            seen.add(key);
            out?.push({
              source_id: sub.source_id,
              source_name: sub.source_name || "Unknown",
              series_id: String(sub.id),
              category: sub.group || "",
              series_name: sub.name || "",
            });
          }
          return out;
        })()
      : undefined,
  });

  const [sourcesOpen, setSourcesOpen] = useState(false);

  const handlePrimaryClick = () => {
    if (!selectionMode && contentType === "series" && !isGroup) {
      // Legacy: clicking a series card opens the episode picker.
      onAddToCart(cartTarget());
    }
  };

  return (
    <div
      onClick={handlePrimaryClick}
      className={cn(
        "group relative flex flex-col overflow-hidden rounded-lg border bg-card text-card-foreground shadow-sm transition-colors",
        selected ? "border-primary ring-2 ring-primary/60" : "border-border hover:border-primary/50",
        !selectionMode && contentType === "series" && !isGroup && "cursor-pointer",
      )}
    >
      {selectionMode && selectable && (
        <label
          className="absolute left-2 top-2 z-20 flex size-6 cursor-pointer items-center justify-center rounded bg-black/70"
          onClick={(event) => event.stopPropagation()}
        >
          <input
            type="checkbox"
            checked={selected}
            onChange={() => onToggleSelect(candidate)}
            aria-label="Select for download"
            className="size-4 accent-[#00d4ff]"
          />
        </label>
      )}

      {isNew && (
        <span className="absolute left-2 top-2 z-10 rounded bg-emerald-500/90 px-1.5 py-0.5 text-[10px] font-bold text-black">
          NEW
        </span>
      )}

      {!selectionMode && selectable && (
        <Button
          type="button"
          size="icon"
          variant="secondary"
          title="Add to download cart"
          aria-label="Add to download cart"
          className="absolute right-2 top-2 z-10 size-7 opacity-0 transition-opacity group-hover:opacity-100 focus-visible:opacity-100"
          onClick={(event) => {
            event.stopPropagation();
            onAddToCart(cartTarget());
          }}
        >
          <ShoppingCart className="size-3.5" aria-hidden />
        </Button>
      )}

      {!selectionMode && contentType === "series" && (
        <Button
          type="button"
          size="icon"
          variant="secondary"
          title="Monitor this series"
          aria-label="Monitor this series"
          className="absolute right-10 top-2 z-10 size-7 opacity-0 transition-opacity group-hover:opacity-100 focus-visible:opacity-100"
          onClick={(event) => {
            event.stopPropagation();
            onMonitor(monitorTarget());
          }}
        >
          <SatelliteDish className="size-3.5" aria-hidden />
        </Button>
      )}

      {selectable && (
        <div onClick={(event) => event.stopPropagation()}>
          <CategoryMenu
            item={displayItem}
            contentType={contentType}
            categories={categories}
            hasCategories={cats.length > 0}
            onToggleCategory={onToggleCategory}
          />
        </div>
      )}

      <DownloadHistoryBadge
        contentType={contentType}
        downloaded={displayItem.downloaded}
        episodeCount={displayItem.downloaded_episode_count}
        keys={
          selectable
            ? isGroup
              ? (item.items ?? [])
                  .filter((sub) => (sub.content_type ?? contentType) !== "live")
                  .map((sub) => ({
                    source_id: sub.source_id,
                    content_type: sub.content_type ?? contentType,
                    stream_id: String(sub.id),
                  }))
              : [{ source_id: String(item.source_id), content_type: contentType, stream_id: String(item.id) }]
            : []
        }
      />

      <div className="relative aspect-[2/3] w-full overflow-hidden bg-black/40">
        <PosterImage src={poster} placeholder={placeholderIcon} live={contentType === "live"} />
        {contentType !== "series" || isGroup ? (
          <Button
            type="button"
            size="icon"
            className="absolute inset-0 m-auto size-12 rounded-full bg-black/60 opacity-0 transition-opacity group-hover:opacity-100 focus-visible:opacity-100"
            title={isGroup && contentType === "series" ? "Browse episodes" : "Play in browser"}
            aria-label="Play"
            onClick={(event) => {
              event.stopPropagation();
              if (contentType === "series") {
                onAddToCart(cartTarget());
              } else {
                onPlay(playTarget());
              }
            }}
          >
            <Play className="size-5" aria-hidden />
          </Button>
        ) : (
          <Button
            type="button"
            size="icon"
            className="absolute inset-0 m-auto size-12 rounded-full bg-black/60 opacity-0 transition-opacity group-hover:opacity-100 focus-visible:opacity-100"
            title="Browse episodes"
            aria-label="Browse episodes"
            onClick={(event) => {
              event.stopPropagation();
              onAddToCart(cartTarget());
            }}
          >
            <Play className="size-5" aria-hidden />
          </Button>
        )}
      </div>

      <div className="flex flex-1 flex-col gap-1.5 p-3">
        <div className="flex items-start gap-1.5">
          <h3 className="line-clamp-2 flex-1 text-sm font-semibold leading-tight" title={displayItem.name}>
            {displayItem.name}
          </h3>
          {inCategoryView && (
            <span className="shrink-0 rounded border border-primary/40 px-1 text-[10px] uppercase text-primary">
              {typeLabel(contentType)}
            </span>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-1.5 text-xs text-muted-foreground">
          <span className="rounded bg-primary/15 px-1.5 py-0.5 text-primary">{sourceName}</span>
          {displayItem.group && <span className="truncate">{displayItem.group}</span>}
          {displayItem.rating ? (
            <span className="flex items-center gap-0.5 text-amber-400">
              <Star className="size-3 fill-amber-400" aria-hidden />
              {displayItem.rating.toFixed(1)}
            </span>
          ) : null}
          {tmdbHref && (
            <a
              href={tmdbHref}
              target="_blank"
              rel="noopener noreferrer"
              onClick={(event) => event.stopPropagation()}
              title="View on TMDB"
              className="flex items-center gap-0.5 text-primary/80 hover:text-primary"
            >
              TMDB <ExternalLink className="size-3" aria-hidden />
            </a>
          )}
        </div>

        {isGroup && (
          <span className="w-fit rounded border border-muted-foreground/30 px-1.5 py-0.5 text-[11px] text-muted-foreground">
            {item.count} sources
          </span>
        )}

        {cats.length > 0 && (
          <div className="flex flex-wrap gap-1">
            {cats.slice(0, 3).map((cat) => (
              <span
                key={cat.id}
                className="rounded-full border border-primary/30 bg-primary/10 px-1.5 py-0.5 text-[10px] text-primary/90"
              >
                {categoryIconGlyph(cat.icon)} {cat.name}
              </span>
            ))}
          </div>
        )}

        {displayItem.added && (
          <span className="text-[11px] text-muted-foreground/70">
            Added: {new Date(displayItem.added * 1000).toLocaleDateString()}
          </span>
        )}

        {isGroup && (
          <div className="mt-auto border-t pt-1.5">
            <button
              type="button"
              onClick={(event) => {
                event.stopPropagation();
                setSourcesOpen((open) => !open);
              }}
              className="flex w-full items-center gap-1 text-xs text-muted-foreground hover:text-foreground"
            >
              <ChevronDown
                className={cn("size-3.5 transition-transform", sourcesOpen && "rotate-180")}
                aria-hidden
              />
              {sourcesOpen ? "Hide" : "Show"} {item.count} sources
            </button>
            {sourcesOpen && (
              <ul className="mt-1.5 space-y-1.5">
                {(item.items ?? []).map((sub) => {
                  const subType = (sub.content_type ?? contentType) as ContentType;
                  const subCats = itemCategories(sub, subType, categories);
                  const subPlayExt =
                    sub.container_extension ?? (subType === "live" ? "ts" : "mp4");
                  return (
                    <li
                      key={`${sub.source_id}-${sub.id}`}
                      className="flex items-center gap-1.5 rounded border border-muted/50 bg-black/20 px-1.5 py-1 text-xs"
                    >
                      <button
                        type="button"
                        title={subType === "series" ? "Browse episodes" : "Play"}
                        aria-label={subType === "series" ? "Browse episodes" : "Play"}
                        className="flex size-5 shrink-0 items-center justify-center rounded-full bg-primary/20 text-primary hover:bg-primary/30"
                        onClick={(event) => {
                          event.stopPropagation();
                          if (subType === "series") {
                            onAddToCart({
                              sourceId: sub.source_id,
                              itemId: String(sub.id),
                              contentType: "series",
                              name: sub.name,
                              icon: sub.icon || sub.cover || "",
                              group: sub.group || "",
                              ext: subPlayExt,
                            });
                          } else {
                            onPlay({
                              contentType: subType,
                              sourceId: sub.source_id,
                              itemId: String(sub.id),
                              name: sub.name,
                              icon: sub.icon || sub.cover || "",
                              group: sub.group || "",
                              ext: subPlayExt,
                            });
                          }
                        }}
                      >
                        <Play className="size-3" aria-hidden />
                      </button>
                      <span className="min-w-0 flex-1 truncate" title={sub.name}>
                        {sub.name}
                      </span>
                      <span className="shrink-0 rounded bg-primary/15 px-1 text-[10px] text-primary">
                        {sub.source_name || "Unknown"}
                      </span>
                      {sub.group && (
                        <span className="shrink-0 truncate text-[10px] text-muted-foreground">
                          {sub.group}
                        </span>
                      )}
                      {selectable && (
                        <div onClick={(event) => event.stopPropagation()}>
                          <CategoryMenu
                            item={sub}
                            contentType={subType}
                            categories={categories}
                            hasCategories={subCats.length > 0}
                            onToggleCategory={onToggleCategory}
                            inline
                          />
                        </div>
                      )}
                    </li>
                  );
                })}
              </ul>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
