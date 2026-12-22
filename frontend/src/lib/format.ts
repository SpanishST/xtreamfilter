/** Display formatting helpers shared across pages. */

export function formatBytes(bytes?: number | null): string {
  if (!bytes) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const index = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  return `${parseFloat((bytes / Math.pow(1024, index)).toFixed(1))} ${units[index]}`;
}

export function formatDateTime(value?: string | number | null): string {
  if (value === undefined || value === null || value === "") return "";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? String(value) : date.toLocaleString();
}

export function formatSpeed(bytesPerSecond?: number | null): string {
  if (!bytesPerSecond) return "0 B/s";
  return `${formatBytes(bytesPerSecond)}/s`;
}

export function pad2(value: number): string {
  return String(value).padStart(2, "0");
}

/** "S01E02" style label for series episodes. */
export function episodeLabel(season?: number | null, episodeNum?: number | null): string {
  return `S${pad2(season ?? 1)}E${pad2(episodeNum ?? 0)}`;
}

/** "1h 05m" / "42s" style duration for ETAs. */
export function formatDuration(totalSeconds: number): string {
  if (!Number.isFinite(totalSeconds) || totalSeconds <= 0) return "0s";
  const seconds = Math.round(totalSeconds);
  if (seconds < 60) return `${seconds}s`;
  const h = Math.floor(seconds / 3600);
  const m = Math.floor((seconds % 3600) / 60);
  const s = seconds % 60;
  if (h > 0) return `${h}h ${pad2(m)}m`;
  return `${m}m ${pad2(s)}s`;
}

/** Compact "5 min ago" / "2h 14m ago" style timestamp. */
export function formatRelativeTime(value?: string | number | null): string {
  if (!value) return "Never";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "Unknown";
  const diffMinutes = Math.floor((Date.now() - date.getTime()) / 60_000);
  if (diffMinutes < 1) return "Just now";
  if (diffMinutes < 60) return `${diffMinutes} min ago`;
  const diffHours = Math.floor(diffMinutes / 60);
  if (diffHours < 24) return `${diffHours}h ${diffMinutes % 60}m ago`;
  const diffDays = Math.floor(diffHours / 24);
  return `${diffDays}d ${diffHours % 24}h ago`;
}

/** Human remaining time until a future moment: "3d 4h", "42m" or "expired". */
export function formatRemaining(ms: number): string {
  if (ms <= 0) return "expired";
  const sec = Math.floor(ms / 1000);
  const days = Math.floor(sec / 86400);
  const hours = Math.floor((sec % 86400) / 3600);
  const minutes = Math.floor((sec % 3600) / 60);
  if (days > 0) return `${days}d ${hours}h`;
  if (hours > 0) return `${hours}h ${minutes}m`;
  return `${minutes}m`;
}

/** Parse a provider unix-seconds timestamp; null when invalid or non-positive. */
export function parseUnixTimestamp(raw: unknown): Date | null {
  const n = parseInt(String(raw ?? ""), 10);
  if (!n || Number.isNaN(n) || n <= 0) return null;
  return new Date(n * 1000);
}

export interface ExpiryInfo {
  /** "unlimited" when the provider reports no expiry (0 / null). */
  kind: "limited" | "unlimited";
  /** Remaining time, e.g. "3d 4h"; empty for unlimited. */
  remaining: string;
  /** True when expired or expiring within 7 days. */
  urgent: boolean;
  /** True when already expired. */
  expired: boolean;
  /** Expiry date for tooltips; null for unlimited. */
  expiresAt: Date | null;
}

/** Describe a subscription expiry (unix seconds; "0"/null means unlimited). */
export function describeExpiry(raw: unknown): ExpiryInfo | null {
  const ts = parseInt(String(raw ?? ""), 10);
  if (!ts || Number.isNaN(ts) || ts <= 0) {
    if (raw === null || raw === "0" || raw === 0) {
      return { kind: "unlimited", remaining: "", urgent: false, expired: false, expiresAt: null };
    }
    return null;
  }
  const remainingMs = ts * 1000 - Date.now();
  return {
    kind: "limited",
    remaining: formatRemaining(remainingMs),
    urgent: remainingMs < 7 * 86400 * 1000,
    expired: remainingMs <= 0,
    expiresAt: new Date(ts * 1000),
  };
}