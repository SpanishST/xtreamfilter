import type { Source } from "@/api/types";

/** First path segments the server keeps for itself. */
const RESERVED_ROUTES = ["full", "live", "movie", "series", "api", "static", "assets", "merged"];

/** Turn free text into something usable as `/{route}/player_api.php`. */
export function toRoute(text: string): string {
  return text
    .normalize("NFD")
    .replace(/\p{Mn}/gu, "")
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, "");
}

/** Why a route cannot be used, or null when it can. */
export function routeProblem(route: string, sources: Source[], sourceId?: string): string | null {
  if (!route) return "Enter an address for this source.";
  if (!/^[A-Za-z0-9._-]+$/.test(route)) return "Use letters, digits, dashes and underscores only.";
  if (RESERVED_ROUTES.includes(route.toLowerCase())) return `“${route}” is reserved. Choose another address.`;
  if (sources.some((source) => source.id !== sourceId && source.route === route)) {
    return "Another source already uses this address.";
  }
  return null;
}

/** A free route derived from the source name. */
export function suggestRoute(name: string, sources: Source[]): string {
  const base = toRoute(name) || "source";
  let candidate = base;
  for (let suffix = 2; routeProblem(candidate, sources) !== null; suffix += 1) {
    candidate = `${base}${suffix}`;
  }
  return candidate;
}

/** Providers hand out addresses without a scheme; plain HTTP is their norm. */
export function normaliseHost(host: string): string {
  const trimmed = host.trim().replace(/\/+$/, "");
  return !trimmed || /^https?:\/\//i.test(trimmed) ? trimmed : `http://${trimmed}`;
}

/** The player API addresses a source by its position among the enabled ones. */
export function playerSourceIndex(sources: Source[], sourceId: string): number {
  return sources.filter((source) => source.enabled !== false).findIndex((source) => source.id === sourceId);
}
