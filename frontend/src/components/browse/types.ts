import type { ContentType } from "@/api/types";

/** Emoji shown for a category icon key (legacy iconMap). */
const CATEGORY_ICON_MAP: Record<string, string> = {
  folder: "📁",
  heart: "❤️",
  star: "⭐",
  fire: "🔥",
  clock: "🕐",
  film: "🎬",
  tv: "📺",
  music: "🎵",
  sports: "⚽",
  news: "📰",
  kids: "👶",
  bookmark: "🔖",
  tag: "🏷️",
  check: "✅",
  play: "▶️",
  list: "📋",
  game: "🎮",
};

/** Ordered icon options offered by the category editor. */
export const CATEGORY_ICON_KEYS = Object.keys(CATEGORY_ICON_MAP);

export function categoryIconGlyph(icon?: string | null): string {
  if (!icon) return "📁";
  return CATEGORY_ICON_MAP[icon] ?? icon;
}

/** One source variant of a selectable title (same title on multiple sources). */
export interface BrowseVariant {
  source_id: string;
  source_name: string;
  stream_id: string;
  /** Same as stream_id for series; used by the batch cart payload. */
  series_id?: string;
  name: string;
  icon: string;
  group: string;
  container_extension: string;
}

/** A selectable title: one card (or grouped card) with its source variants. */
export interface BrowseCandidate {
  selectionKey: string;
  content_type: "vod" | "series";
  name: string;
  icon: string;
  group: string;
  variants: BrowseVariant[];
}

/** What to play when the user hits the play button. */
export interface PlayTarget {
  contentType: ContentType;
  sourceId: string;
  itemId: string;
  name: string;
  icon: string;
  group: string;
  ext: string;
}

/** Source variant offered by the "add to cart" flow for grouped titles. */
export interface CartSourceOption {
  source_id: string;
  source_name: string;
  item_id: string;
  name: string;
  icon: string;
  group: string;
  container_extension: string;
}

/** What to add to the cart when the user hits the cart button. */
export interface CartTarget {
  sourceId: string;
  itemId: string;
  contentType: "vod" | "series";
  name: string;
  icon: string;
  group: string;
  ext: string;
  /** Present for grouped cards — lets the modal pick another source. */
  allSources?: CartSourceOption[];
}

/** Source variant offered by the series monitor modal. */
export interface MonitorSourceOption {
  source_id: string;
  source_name: string;
  series_id: string;
  category: string;
  series_name: string;
}

/** What to monitor when the user hits the monitor button. */
export interface MonitorTarget {
  sourceId: string | null;
  seriesId: string | null;
  seriesName: string;
  icon: string;
  sourceName: string;
  allSources?: MonitorSourceOption[];
}
