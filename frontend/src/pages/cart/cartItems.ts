import type { CartItem, DownloadDestinations } from "@/api/types";
import { t } from "@/i18n";
import { serverText } from "@/i18n/server";
import { episodeText } from "@/lib/format";

export function itemTitle(item: CartItem): string {
  return (item.content_type === "series" && item.series_name) || item.name || t("Unnamed file");
}

export function itemSub(item: CartItem): string {
  if (item.content_type !== "series") return t("Movie");
  return episodeText(item.season, item.episode_num, item.episode_title) || t("Episode");
}

/** Why a file is not here, in words. */
export function failureText(error?: string | null): string {
  const status = Number(/^HTTP (\d{3})$/.exec(error ?? "")?.[1]);
  if (!status) return error ? serverText(error) : t("The download failed.");
  if (status === 401 || status === 403) return t("The source refused this file (error {code}).", { code: status });
  if (status === 404) return t("The source no longer has this file.");
  return t("The source answered with error {code}.", { code: status });
}

/** Folder the file goes to, relative to the download folder ("" is that folder itself). */
export function itemFolder(item: CartItem, defaults?: DownloadDestinations): string {
  const own = item.destination;
  if (own !== undefined && own !== null) return own;
  return (item.content_type === "series" ? defaults?.series : defaults?.movie) ?? "";
}

export function folderName(path: string): string {
  return path || t("Download folder");
}

/** The list with one entry moved to another place. */
export function moveTo(ids: string[], id: string, index: number): string[] {
  const rest = ids.filter((item) => item !== id);
  rest.splice(Math.max(0, Math.min(index, rest.length)), 0, id);
  return rest;
}
