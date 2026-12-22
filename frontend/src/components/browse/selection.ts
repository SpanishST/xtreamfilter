import type { BrowseItem, ContentType } from "@/api/types";

import type { BrowseCandidate, BrowseVariant } from "./types";

function leafKey(item: BrowseItem, fallbackType: ContentType): string {
  const type = item.content_type ?? fallbackType;
  return `${type}|${item.source_id ?? ""}|${item.id ?? ""}`;
}

function variantFor(item: BrowseItem, fallbackType: ContentType): BrowseVariant {
  const type = item.content_type ?? fallbackType;
  return {
    source_id: item.source_id ?? "",
    source_name: item.source_name ?? "Unknown",
    stream_id: String(item.id ?? ""),
    series_id: type === "series" ? String(item.id ?? "") : undefined,
    name: item.name ?? "",
    icon: item.icon ?? item.cover ?? "",
    group: item.group ?? "",
    container_extension: item.container_extension ?? "mp4",
  };
}

/** Candidate for a single (ungrouped) card. */
export function candidateForItem(item: BrowseItem, fallbackType: ContentType): BrowseCandidate {
  const type = (item.content_type ?? fallbackType) as "vod" | "series";
  return {
    selectionKey: leafKey(item, fallbackType),
    content_type: type,
    name: item.name ?? "",
    icon: item.icon ?? "",
    group: item.group ?? "",
    variants: [variantFor(item, fallbackType)],
  };
}

/** Candidate for a grouped card — one entry per source variant. */
export function candidateForGroup(group: BrowseItem, fallbackType: ContentType): BrowseCandidate {
  const type = (group.items?.[0]?.content_type ?? fallbackType) as "vod" | "series";
  const tmdb = group.tmdb_id ? String(group.tmdb_id) : "";
  const selectionKey = `group|${type}|${tmdb || String(group.name ?? "").toLowerCase().trim()}`;
  return {
    selectionKey,
    content_type: type,
    name: group.name ?? "",
    icon: group.icon ?? "",
    group: group.items?.[0]?.group ?? "",
    variants: (group.items ?? []).map((item) => variantFor(item, fallbackType)),
  };
}

export function isRecentAdded(added: number | null | undefined, days: number): boolean {
  if (!added) return false;
  const date = new Date(added * 1000);
  const diffDays = (Date.now() - date.getTime()) / (1000 * 60 * 60 * 24);
  return diffDays <= days;
}

export function tmdbUrl(contentType: string, rawId?: string | number | null): string | null {
  if (!rawId) return null;
  const value = String(rawId).trim();
  const id = value.startsWith("tmdb:") ? value.slice(5) : value;
  if (!id) return null;
  const path = contentType === "vod" ? "movie" : "tv";
  return `https://www.themoviedb.org/${path}/${id}`;
}
