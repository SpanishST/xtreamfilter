import type { ContentType } from "@/api/types";

export interface ContentTypeInfo {
  value: ContentType;
  label: string;
  /** Unit after a number: "12 channels". */
  one: string;
  many: string;
  /** Background class of the identifying colour. */
  dot: string;
}

export const CONTENT_TYPES: Record<ContentType, ContentTypeInfo> = {
  live: { value: "live", label: "Live TV", one: "channel", many: "channels", dot: "bg-live" },
  vod: { value: "vod", label: "Movies", one: "movie", many: "movies", dot: "bg-vod" },
  series: { value: "series", label: "Series", one: "series", many: "series", dot: "bg-series" },
};
