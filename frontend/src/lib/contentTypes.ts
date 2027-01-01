import type { ContentType } from "@/api/types";
import { t, tn } from "@/i18n";

export interface ContentTypeInfo {
  value: ContentType;
  readonly label: string;
  /** "12 channels" */
  count: (n: number) => string;
  /** Background class of the identifying colour. */
  dot: string;
}

export const CONTENT_TYPES: Record<ContentType, ContentTypeInfo> = {
  live: {
    value: "live",
    get label() {
      return t("Live TV");
    },
    count: (n) => tn(n, "{n} channel", "{n} channels"),
    dot: "bg-live",
  },
  vod: {
    value: "vod",
    get label() {
      return t("Movies");
    },
    count: (n) => tn(n, "{n} movie", "{n} movies"),
    dot: "bg-vod",
  },
  series: {
    value: "series",
    get label() {
      return t("Series");
    },
    count: (n) => tn(n, "{n} series", "{n} series"),
    dot: "bg-series",
  },
};
