import type {
  GroupFilterRule,
  MonitoredSeries,
  MonitorSourceRef,
} from "@/api/types";

/**
 * Flatten a series monitor's sources: prefer the explicit `monitor_sources`
 * list, fall back to the legacy single-source fields. Mirrors the legacy
 * `_buildEditSourceList` / `openRedownloadModal` helpers.
 */
export function effectiveSeriesSources(entry: MonitoredSeries): MonitorSourceRef[] {
  const sources = entry.monitor_sources ?? [];
  if (sources.length > 0) return sources;
  if (entry.source_id) {
    return [
      {
        source_id: entry.source_id,
        series_ref: entry.series_id ?? "",
        source_name: entry.source_name ?? entry.source_id,
        category: entry.source_category ?? "",
        series_name: "",
      },
    ];
  }
  return [];
}

export function scopeLabel(entry: MonitoredSeries): string {
  if (entry.scope === "all") return "All episodes";
  if (entry.scope === "season") return `Season ${entry.season_filter ?? "?"}`;
  return "New only";
}

export function actionLabel(action?: string | null): string {
  switch (action) {
    case "notify":
      return "Notify only";
    case "download":
      return "Download only";
    default:
      return "Download + Notify";
  }
}

export const SERIES_BADGE_CLASS = {
  scope: "bg-sky-500/15 text-sky-300",
  source: "bg-violet-500/15 text-violet-300",
  anySource: "bg-muted text-muted-foreground",
  action: "bg-emerald-500/15 text-emerald-300",
  fresh: "bg-primary/15 text-primary",
} as const;

export const MOVIE_STATUS_CLASS: Record<string, string> = {
  watching: "bg-sky-500/15 text-sky-300",
  found: "bg-emerald-500/15 text-emerald-300",
  downloaded: "bg-violet-500/15 text-violet-300",
};

export const MOVIE_STATUS_LABEL: Record<string, string> = {
  watching: "Watching",
  found: "Found",
  downloaded: "Downloaded",
};

/** Icon names stored on custom categories (legacy glyph names). */
export const CATEGORY_ICON_MAP: Record<string, string> = {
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

/** Single filter-rule evaluation, mirroring the backend matcher semantics. */
export function matchesFilterRule(value: string, rule: GroupFilterRule): boolean {
  const match = rule.match ?? "contains";
  if (match === "all") return true;
  const pattern = rule.value ?? "";
  if (!pattern) return false;
  const caseSensitive = rule.case_sensitive ?? false;
  const v = caseSensitive ? value : value.toLowerCase();
  const p = caseSensitive ? pattern : pattern.toLowerCase();
  switch (match) {
    case "exact":
      return v === p;
    case "starts_with":
      return v.startsWith(p);
    case "ends_with":
      return v.endsWith(p);
    case "contains":
      return v.includes(p);
    case "not_contains":
      return !v.includes(p);
    case "regex":
      try {
        return new RegExp(pattern, caseSensitive ? "" : "i").test(value);
      } catch {
        return false;
      }
    default:
      return false;
  }
}

/** Include/exclude rule set evaluation (used to pre-filter VOD category lists). */
export function shouldIncludeByRules(value: string, rules?: GroupFilterRule[]): boolean {
  if (!rules || rules.length === 0) return true;
  const includes = rules.filter((rule) => rule.type === "include");
  const excludes = rules.filter((rule) => rule.type === "exclude");
  if (includes.length > 0 && !includes.some((rule) => matchesFilterRule(value, rule))) {
    return false;
  }
  if (excludes.some((rule) => matchesFilterRule(value, rule))) return false;
  return true;
}
