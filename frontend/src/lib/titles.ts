import type { BrowseItem, CartItem, ContentType, MonitoredMovie, MonitoredSeries, MonitorSourceRef, SeriesEpisode } from "@/api/types";
import { t, tn } from "@/i18n";

/** One copy of a title on one source. */
export interface TitleVariant {
  sourceId: string;
  sourceName: string;
  itemId: string;
  name: string;
  icon: string;
  group: string;
  ext: string;
}

/** A movie, series or channel, with every copy of it. */
export interface Title {
  key: string;
  type: ContentType;
  name: string;
  icon: string;
  year?: string;
  rating?: number;
  tmdbId?: string;
  isNew: boolean;
  /** The movie, or every episode of the series. */
  downloaded: boolean;
  downloadedEpisodes: number;
  /** 0 when nobody opened the series yet. */
  episodeTotal: number;
  variants: TitleVariant[];
}

export interface PlayTarget {
  type: ContentType;
  sourceId: string;
  sourceName: string;
  itemId: string;
  name: string;
  ext: string;
}

const NEW_DAYS = 7;
const YEAR = /\s*\((\d{4})\)\s*$/;

function toVariant(item: BrowseItem, type: ContentType): TitleVariant {
  return {
    sourceId: String(item.source_id ?? ""),
    sourceName: item.source_name ?? t("Unknown source"),
    itemId: String(item.id ?? ""),
    name: item.name ?? "",
    icon: item.icon || item.cover || "",
    group: item.group ?? "",
    ext: item.container_extension || (type === "live" ? "ts" : "mp4"),
  };
}

export function toTitle(item: BrowseItem, fallbackType: ContentType): Title {
  const copies = item.items?.length ? item.items : [item];
  const type = copies[0].content_type ?? item.content_type ?? fallbackType;
  const variants = copies.map((copy) => toVariant(copy, type));
  const rating = Number(item.rating ?? copies[0].rating);
  const added = Number(item.added ?? copies[0].added) || 0;
  const done = Number(item.downloaded_episode_count ?? copies[0].downloaded_episode_count) || 0;
  const episodeTotal = Number(item.episode_total ?? copies[0].episode_total) || 0;
  const tmdb = String(item.tmdb_id ?? copies[0].tmdb_id ?? "").replace(/^tmdb:/, "");
  return {
    key: `${type}|${variants.map((variant) => `${variant.sourceId}:${variant.itemId}`).join(",")}`,
    type,
    name: item.name || variants[0].name,
    icon: item.icon || item.cover || variants[0].icon,
    year: (item.name || variants[0].name).match(YEAR)?.[1],
    rating: Number.isFinite(rating) && rating > 0 ? rating : undefined,
    tmdbId: /^[1-9]\d*$/.test(tmdb) ? tmdb : undefined,
    isNew: added > 0 && Date.now() / 1000 - added <= NEW_DAYS * 86_400,
    downloaded:
      type === "series" ? episodeTotal > 0 && done >= episodeTotal : Boolean(item.downloaded ?? copies[0].downloaded),
    downloadedEpisodes: done,
    episodeTotal,
    variants,
  };
}

/** "The Salt Road (2025)" -> "The Salt Road"; the year is shown on its own. */
export function shortName(name: string): string {
  return name.replace(YEAR, "") || name;
}

/** "Strong", "Strong, 2 versions" or "3 sources". */
export function sourcesText(variants: TitleVariant[]): string {
  const names = [...new Set(variants.map((variant) => variant.sourceName))];
  if (names.length > 1) return tn(names.length, "{n} source", "{n} sources");
  return variants.length > 1 ? `${names[0]}, ${tn(variants.length, "{n} version", "{n} versions")}` : names[0];
}

/** "FR| DRAMA, MKV", with the copy's own name when copies differ. */
export function variantText(variant: TitleVariant, title: Title): string {
  const parts = [variant.group, title.type === "vod" ? variant.ext.toUpperCase() : ""];
  if (variant.name !== title.name) parts.unshift(variant.name);
  return parts.filter(Boolean).join(", ");
}

export function tmdbUrl(title: Title): string | null {
  if (!title.tmdbId || title.type === "live") return null;
  return `https://www.themoviedb.org/${title.type === "vod" ? "movie" : "tv"}/${title.tmdbId}`;
}

export function playTarget(title: Title, variant: TitleVariant): PlayTarget {
  return {
    type: title.type,
    sourceId: variant.sourceId,
    sourceName: variant.sourceName,
    itemId: variant.itemId,
    name: shortName(title.name),
    ext: variant.ext,
  };
}

/** What the cart knows of the episodes of one source. */
export function episodesInCart(items: CartItem[], sourceId: string) {
  const ids = (...statuses: string[]) =>
    new Set(
      items
        .filter((item) => item.source_id === sourceId && statuses.includes(item.status))
        .map((item) => String(item.stream_id)),
    );
  const finished = ids("completed");
  return {
    waiting: ids("queued", "downloading"),
    isDownloaded: (episode: SeriesEpisode) => Boolean(episode.downloaded) || finished.has(String(episode.stream_id)),
  };
}

// ---- Monitored series --------------------------------------------------------

export function monitorName(entry: MonitoredSeries): string {
  return entry.canonical_name || entry.series_name;
}

/** Sources of a monitor, including entries saved before several were allowed. */
export function monitorSources(entry: MonitoredSeries): MonitorSourceRef[] {
  if (entry.monitor_sources?.length) return entry.monitor_sources;
  if (!entry.source_id) return [];
  return [
    {
      source_id: entry.source_id,
      series_ref: entry.series_id ?? "",
      source_name: entry.source_name ?? entry.source_id,
      category: entry.source_category ?? "",
    },
  ];
}

export function findMonitor(entries: MonitoredSeries[], title: Title): MonitoredSeries | undefined {
  const refs = new Set(title.variants.map((variant) => `${variant.sourceId}|${variant.itemId}`));
  const name = title.name.toLowerCase().trim();
  return (
    entries.find((entry) => monitorSources(entry).some((ref) => refs.has(`${ref.source_id}|${ref.series_ref}`))) ??
    entries.find((entry) => (entry.series_name || "").toLowerCase().trim() === name)
  );
}

export function monitorToTitle(entry: MonitoredSeries, sources: MonitorSourceRef[]): Title {
  const name = monitorName(entry);
  return {
    key: `monitor|${entry.id}`,
    type: "series",
    name,
    icon: entry.cover ?? "",
    year: name.match(YEAR)?.[1],
    tmdbId: entry.tmdb_id ?? undefined,
    isNew: false,
    downloaded: false,
    downloadedEpisodes: entry.downloaded_total ?? 0,
    episodeTotal: entry.episode_total ?? 0,
    variants: sources
      .filter((ref) => ref.series_ref)
      .map((ref) => ({
        sourceId: ref.source_id,
        sourceName: ref.source_name || ref.source_id,
        itemId: String(ref.series_ref),
        name: ref.series_name || name,
        icon: entry.cover ?? "",
        group: ref.category ?? "",
        ext: "mp4",
      })),
  };
}

export function movieName(movie: MonitoredMovie): string {
  return (movie.canonical_name || movie.movie_name).replace(/^TMDB:\s*/i, "TMDB ");
}
