import type { BrowseParams } from "@/api/hooks/browse";
import type { ContentType } from "@/api/types";
import { phrase, type PlainText } from "@/i18n";

const STORAGE_KEY = "browseFilters";

export const PER_PAGE = [50, 100, 200];

export const RATINGS: [string, PlainText][] = [
  ["0", phrase("Any rating")],
  ["6", phrase("6 and up")],
  ["7", phrase("7 and up")],
  ["8", phrase("8 and up")],
];
export const ADDED: [string, PlainText][] = [
  ["0", phrase("Added any time")],
  ["1", phrase("Last 24 hours")],
  ["7", phrase("Last 7 days")],
  ["30", phrase("Last 30 days")],
  ["365", phrase("Last year")],
];
export const STATUSES: [string, PlainText][] = [
  ["all", phrase("Any status")],
  ["not_downloaded", phrase("Not downloaded")],
  ["partial", phrase("Partly downloaded")],
  ["downloaded", phrase("Downloaded")],
];
export const SORTS = [
  { value: "added", label: phrase("Newest first"), text: phrase("newest first"), order: "desc" },
  { value: "name", label: phrase("Name, A to Z"), text: phrase("from A to Z"), order: "asc" },
  { value: "rating", label: phrase("Best rated"), text: phrase("best rated first"), order: "desc" },
] as const;

export interface Filters {
  type: ContentType;
  source: string;
  group: string;
  category: string;
  rating: string;
  added: string;
  status: string;
  sort: string;
  follow: boolean;
  perPage: number;
}

export const DEFAULTS: Filters = {
  type: "vod",
  source: "",
  group: "",
  category: "",
  rating: "0",
  added: "0",
  status: "all",
  sort: "added",
  follow: true,
  perPage: 50,
};

const oneOf = (value: unknown, allowed: readonly string[], fallback: string) =>
  allowed.includes(String(value)) ? String(value) : fallback;
const values = (options: [string, PlainText][]) => options.map(([value]) => value);
const isType = (value: unknown): value is ContentType => ["live", "vod", "series"].includes(String(value));

/** Saved filters; a link such as /browse?type=series&search=… starts from scratch. */
export function loadFilters(url: URLSearchParams): { filters: Filters; search: string } {
  const type = url.get("type");
  const search = url.get("search");
  if (type || search) {
    return { filters: { ...DEFAULTS, type: isType(type) ? type : DEFAULTS.type }, search: search ?? "" };
  }
  try {
    const saved = JSON.parse(localStorage.getItem(STORAGE_KEY) ?? "{}") as Record<string, unknown>;
    return {
      filters: {
        type: isType(saved.contentType) ? saved.contentType : DEFAULTS.type,
        source: String(saved.sourceId ?? ""),
        group: String(saved.groupName ?? ""),
        category: String(saved.categoryId ?? ""),
        rating: oneOf(saved.minRating, values(RATINGS), "0"),
        added: oneOf(saved.maxAddedDays, values(ADDED), "0"),
        status: oneOf(saved.downloadStatus, values(STATUSES), "all"),
        sort: oneOf(saved.sortBy, SORTS.map((sort) => sort.value), DEFAULTS.sort),
        follow: typeof saved.useSourceFilters === "boolean" ? saved.useSourceFilters : DEFAULTS.follow,
        perPage: PER_PAGE.includes(Number(saved.perPage)) ? Number(saved.perPage) : DEFAULTS.perPage,
      },
      search: String(saved.search ?? ""),
    };
  } catch {
    return { filters: DEFAULTS, search: "" };
  }
}

export function saveFilters(filters: Filters, search: string): void {
  try {
    localStorage.setItem(
      STORAGE_KEY,
      JSON.stringify({
        search,
        contentType: filters.type,
        sourceId: filters.source,
        groupName: filters.group,
        categoryId: filters.category || null,
        minRating: filters.rating,
        maxAddedDays: filters.added,
        downloadStatus: filters.status,
        sortBy: filters.sort,
        useSourceFilters: filters.follow,
        perPage: filters.perPage,
      }),
    );
  } catch {
    // Private windows may refuse storage; filters then last as long as the page.
  }
}

/** Filters that narrow the list, apart from the search text and the type. */
export function activeCount(filters: Filters): number {
  const live = filters.type === "live" && !filters.category;
  return [
    filters.source,
    filters.group,
    filters.category,
    !live && filters.rating !== "0",
    !live && filters.added !== "0",
    !live && filters.status !== "all",
  ].filter(Boolean).length;
}

export function toParams(filters: Filters, search: string, page: number): BrowseParams {
  const live = filters.type === "live" && !filters.category;
  const sort = SORTS.find((item) => item.value === filters.sort) ?? SORTS[0];
  return {
    type: filters.type,
    search: search.trim() || undefined,
    source: filters.source || undefined,
    group: filters.group || undefined,
    categoryId: filters.category || undefined,
    useSourceFilters: filters.follow,
    ...(live
      ? {}
      : {
          sortBy: sort.value,
          sortOrder: sort.order,
          minRating: filters.rating,
          maxAddedDays: filters.added,
          downloadStatus: filters.status,
        }),
    page,
    perPage: filters.perPage,
  };
}
