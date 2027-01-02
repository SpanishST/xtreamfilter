/** Display formatting helpers shared across pages, in the language of the page. */

import { currentLanguage, locales, phrase, t, tn } from "@/i18n";
import { serverText } from "@/i18n/server";

const UNITS = [phrase("B"), phrase("KB"), phrase("MB"), phrase("GB"), phrase("TB")];

export function formatBytes(bytes?: number | null): string {
  if (!bytes || bytes < 0) return `0 ${t("B")}`;
  const index = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), UNITS.length - 1);
  const size = bytes / Math.pow(1024, index);
  return `${size.toLocaleString(locales().numbers, { maximumFractionDigits: 1, useGrouping: false })} ${t(UNITS[index])}`;
}

export function formatSpeed(bytesPerSecond?: number | null): string {
  return `${formatBytes(bytesPerSecond)}/s`;
}

/** 845894 -> "845,894" in English, "845 894" in French */
export function formatCount(value?: number | null): string {
  return (value ?? 0).toLocaleString(locales().numbers);
}

/** 8.24 -> "8.2" */
export function formatRating(value: number): string {
  return value.toLocaleString(locales().numbers, { minimumFractionDigits: 1, maximumFractionDigits: 1 });
}

/** 45.3 -> "45%" */
export function formatPercent(value: number): string {
  return (value / 100).toLocaleString(locales().numbers, { style: "percent" });
}

/** ["A", "B", "C"] -> "A, B and C" */
export function joinNames(names: string[]): string {
  if (names.length <= 1) return names[0] ?? "";
  if (currentLanguage() === "gl") return `${names.slice(0, -1).join(", ")} e ${names[names.length - 1]}`;
  return new Intl.ListFormat(locales().dates, { type: "conjunction" }).format(names);
}

export function parseDate(value?: string | number | null): Date | null {
  if (value === undefined || value === null || value === "") return null;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

/** Chrome cannot write dates in Galician, and would use another language. Sunday and January come first. */
const GALICIAN = {
  weekdays: "domingo luns martes mércores xoves venres sábado".split(" "),
  months: "xaneiro febreiro marzo abril maio xuño xullo agosto setembro outubro novembro decembro".split(" "),
  shortMonths: "xan. feb. mar. abr. maio xuño xul. ago. set. out. nov. dec.".split(" "),
};

/** "20 December", "Sunday 20 December" or "Sunday, 20 December 2025" */
function writeDay(date: Date, { weekday = false, year = false } = {}): string {
  if (currentLanguage() === "gl") {
    const day = `${date.getDate()} de ${GALICIAN.months[date.getMonth()]}`;
    const start = weekday ? `${GALICIAN.weekdays[date.getDay()]}, ` : "";
    return `${start}${day}${year ? ` de ${date.getFullYear()}` : ""}`;
  }
  return date.toLocaleDateString(locales().dates, {
    weekday: weekday ? "long" : undefined,
    day: "numeric",
    month: "long",
    year: year ? "numeric" : undefined,
  });
}

const capitalise = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);

/** Monday is 0. As written in a sentence: "Monday", but "lundi". */
export function weekdayName(index: number): string {
  if (currentLanguage() === "gl") return GALICIAN.weekdays[(index + 1) % 7];
  // 1 January 2024 was a Monday.
  return new Date(2024, 0, index + 1).toLocaleDateString(locales().dates, { weekday: "long" });
}

/** The same at the start of a line: "Monday", "Lundi". */
export const weekdayLabel = (index: number): string => capitalise(weekdayName(index));

/** "14:56" */
export function formatClock(value?: string | number | null, seconds = false): string {
  const date = parseDate(value);
  if (!date) return "";
  return date.toLocaleTimeString(locales().dates, {
    hour: "2-digit",
    minute: "2-digit",
    second: seconds ? "2-digit" : undefined,
  });
}

/** "23 Jan 2027" */
export function formatDate(value?: string | number | Date | null): string {
  const date = value instanceof Date ? value : parseDate(value);
  if (!date) return "";
  if (currentLanguage() === "gl") {
    return `${date.getDate()} ${GALICIAN.shortMonths[date.getMonth()]} ${date.getFullYear()}`;
  }
  return date.toLocaleDateString(locales().dates, { day: "numeric", month: "short", year: "numeric" });
}

/** Stable key for grouping by local calendar day. */
export function dayKey(value?: string | number | null): string {
  const date = parseDate(value);
  return date ? `${date.getFullYear()}-${date.getMonth()}-${date.getDate()}` : "";
}

/** "Today, 22 December", "Yesterday, 21 December", "Sunday 20 December" */
export function dayLabel(value?: string | number | null): string {
  const date = parseDate(value);
  if (!date) return t("Unknown date");
  const now = new Date();
  if (dayKey(value) === dayKey(now.getTime())) return t("Today, {day}", { day: writeDay(date) });
  const yesterday = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 1);
  if (dayKey(value) === dayKey(yesterday.getTime())) return t("Yesterday, {day}", { day: writeDay(date) });
  return capitalise(writeDay(date, { weekday: true, year: date.getFullYear() !== now.getFullYear() }));
}

/** Whole days in a duration, 0 under 24 hours. */
const wholeDays = (totalSeconds: number) => Math.floor(Math.round(totalSeconds / 60) / 1440);

/** Duration in words: "42 s", "33 min", "3 h 27 min", "2 days". */
export function formatSpan(totalSeconds: number): string {
  const seconds = Math.max(0, Math.round(totalSeconds));
  if (seconds < 60) return `${seconds} s`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes} min`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return minutes % 60 ? `${hours} h ${minutes % 60} min` : `${hours} h`;
  return tn(wholeDays(seconds), "{n} day", "{n} days");
}

/** "just now", "33 min ago", "2 days ago" */
export function formatAgo(value?: string | number | null): string {
  const date = parseDate(value);
  if (!date) return t("never");
  const seconds = (Date.now() - date.getTime()) / 1000;
  if (seconds < 60) return t("just now");
  const days = wholeDays(seconds);
  // Days have their own text: "2 Tage" becomes "vor 2 Tagen".
  return days > 0 ? tn(days, "{n} day ago", "{n} days ago") : t("{span} ago", { span: formatSpan(seconds) });
}

/** "Season 2, episode 4: Thaw" */
export function episodeText(
  season?: string | number | null,
  episode?: string | number | null,
  title?: string | null,
): string {
  const given = (value?: string | number | null) => (value === undefined || value === null ? "" : String(value));
  const [inSeason, number] = [given(season), given(episode)];
  let text = "";
  if (inSeason && number) text = t("Season {season}, episode {episode}", { season: inSeason, episode: number });
  else if (inSeason) text = t("Season {season}", { season: inSeason });
  else if (number) text = t("Episode {episode}", { episode: number });
  return title ? (text ? t("{episode}: {title}", { episode: text, title }) : title) : text;
}

export interface ExpiryInfo {
  /** "32 days left", "Ended", "No end date" */
  label: string;
  /** "Ends 23 Jan 2027" */
  detail: string;
  /** "23 Jan 2027", when the end is still to come. */
  until?: string;
  /** Expired or expiring within 7 days. */
  urgent: boolean;
}

/** Describe a subscription expiry (unix seconds; "0"/null means unlimited). */
export function describeExpiry(raw: unknown): ExpiryInfo | null {
  if (raw === undefined || raw === "") return null;
  const stamp = Number.parseInt(String(raw ?? ""), 10);
  if (raw === null || stamp === 0) {
    return { label: t("No end date"), detail: t("Unlimited subscription"), urgent: false };
  }
  if (Number.isNaN(stamp) || stamp < 0) return null;
  const end = new Date(stamp * 1000);
  const date = formatDate(end);
  if (end.getTime() <= Date.now()) {
    return { label: t("Ended"), detail: t("Ended {date}", { date }), urgent: true };
  }
  const days = Math.floor((end.getTime() - Date.now()) / 86_400_000);
  return {
    label: days < 1 ? t("Ends today") : tn(days, "{n} day left", "{n} days left"),
    detail: t("Ends {date}", { date }),
    until: date,
    urgent: days < 7,
  };
}

/** Human message for anything thrown by the API layer. */
export function errorText(error: unknown, fallback = t("Something went wrong. Try again.")): string {
  return error instanceof Error && error.message ? serverText(error.message) : fallback;
}
