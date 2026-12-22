/** Display formatting helpers shared across pages. The UI copy is English. */

const DATE_LOCALE = "en-GB";

export function formatBytes(bytes?: number | null): string {
  if (!bytes || bytes < 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const index = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  return `${parseFloat((bytes / Math.pow(1024, index)).toFixed(1))} ${units[index]}`;
}

export function formatSpeed(bytesPerSecond?: number | null): string {
  return `${formatBytes(bytesPerSecond)}/s`;
}

/** 845894 -> "845,894" */
export function formatCount(value?: number | null): string {
  return (value ?? 0).toLocaleString("en-US");
}

/** plural(1, "file") -> "1 file"; plural(3, "file") -> "3 files" */
export function plural(count: number, one: string, many = `${one}s`): string {
  return `${formatCount(count)} ${count === 1 ? one : many}`;
}

/** ["A", "B", "C"] -> "A, B and C" */
export function joinNames(names: string[]): string {
  if (names.length <= 1) return names[0] ?? "";
  return `${names.slice(0, -1).join(", ")} and ${names[names.length - 1]}`;
}

export function parseDate(value?: string | number | null): Date | null {
  if (value === undefined || value === null || value === "") return null;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

/** "14:56" */
export function formatClock(value?: string | number | null, seconds = false): string {
  const date = parseDate(value);
  if (!date) return "";
  return date.toLocaleTimeString(DATE_LOCALE, {
    hour: "2-digit",
    minute: "2-digit",
    second: seconds ? "2-digit" : undefined,
  });
}

/** "23 Jan 2027" */
export function formatDate(value?: string | number | Date | null): string {
  const date = value instanceof Date ? value : parseDate(value);
  if (!date) return "";
  return date.toLocaleDateString(DATE_LOCALE, { day: "numeric", month: "short", year: "numeric" });
}

/** Stable key for grouping by local calendar day. */
export function dayKey(value?: string | number | null): string {
  const date = parseDate(value);
  return date ? `${date.getFullYear()}-${date.getMonth()}-${date.getDate()}` : "";
}

/** "Today, 22 December", "Yesterday, 21 December", "Sunday 20 December" */
export function dayLabel(value?: string | number | null): string {
  const date = parseDate(value);
  if (!date) return "Unknown date";
  const now = new Date();
  const day = date.toLocaleDateString(DATE_LOCALE, { day: "numeric", month: "long" });
  if (dayKey(value) === dayKey(now.getTime())) return `Today, ${day}`;
  const yesterday = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 1);
  if (dayKey(value) === dayKey(yesterday.getTime())) return `Yesterday, ${day}`;
  const weekday = date.toLocaleDateString(DATE_LOCALE, { weekday: "long" });
  const year = date.getFullYear() === now.getFullYear() ? "" : ` ${date.getFullYear()}`;
  return `${weekday} ${day}${year}`;
}

/** Duration in words: "42 s", "33 min", "3 h 27 min", "2 days". */
export function formatSpan(totalSeconds: number): string {
  const seconds = Math.max(0, Math.round(totalSeconds));
  if (seconds < 60) return `${seconds} s`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes} min`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return minutes % 60 ? `${hours} h ${minutes % 60} min` : `${hours} h`;
  return plural(Math.floor(hours / 24), "day");
}

/** "just now", "33 min ago", "2 days ago" */
export function formatAgo(value?: string | number | null): string {
  const date = parseDate(value);
  if (!date) return "never";
  const seconds = (Date.now() - date.getTime()) / 1000;
  if (seconds < 60) return "just now";
  return `${formatSpan(seconds)} ago`;
}

/** "Season 2, episode 4: Thaw" */
export function episodeText(
  season?: string | number | null,
  episode?: string | number | null,
  title?: string | null,
): string {
  const parts: string[] = [];
  if (season !== undefined && season !== null && season !== "") parts.push(`Season ${season}`);
  if (episode !== undefined && episode !== null && episode !== "") {
    parts.push(parts.length > 0 ? `episode ${episode}` : `Episode ${episode}`);
  }
  const text = parts.join(", ");
  return title ? (text ? `${text}: ${title}` : title) : text;
}

export interface ExpiryInfo {
  /** "32 days left", "Ended", "No end date" */
  label: string;
  /** "Ends 23 Jan 2027" */
  detail: string;
  /** Expired or expiring within 7 days. */
  urgent: boolean;
}

/** Describe a subscription expiry (unix seconds; "0"/null means unlimited). */
export function describeExpiry(raw: unknown): ExpiryInfo | null {
  if (raw === undefined || raw === "") return null;
  const stamp = Number.parseInt(String(raw ?? ""), 10);
  if (raw === null || stamp === 0) {
    return { label: "No end date", detail: "Unlimited subscription", urgent: false };
  }
  if (Number.isNaN(stamp) || stamp < 0) return null;
  const end = new Date(stamp * 1000);
  const days = Math.floor((end.getTime() - Date.now()) / 86_400_000);
  if (end.getTime() <= Date.now()) {
    return { label: "Ended", detail: `Ended ${formatDate(end)}`, urgent: true };
  }
  return {
    label: days < 1 ? "Ends today" : `${plural(days, "day")} left`,
    detail: `Ends ${formatDate(end)}`,
    urgent: days < 7,
  };
}

/** Human message for anything thrown by the API layer. */
export function errorText(error: unknown, fallback = "Something went wrong. Try again."): string {
  return error instanceof Error && error.message ? error.message : fallback;
}
