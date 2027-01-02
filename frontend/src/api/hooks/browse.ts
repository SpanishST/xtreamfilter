import { queryOptions, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend, buildQuery } from "../client";
import type {
  BatchCartResponse,
  BatchSelection,
  BrowseResponse,
  CategoriesSummaryResponse,
  CartAddResponse,
  CategoryPayload,
  CategoryProgress,
  CategoryResponse,
  ItemDownloadHistoryResponse,
  SeasonDetails,
  SeriesEpisodesResponse,
  SeriesMeta,
  TitleDetails,
} from "../types";
import { useLanguage } from "@/i18n";
import type { Title } from "@/lib/titles";

// ---- Content browsing ---------------------------------------------------------

export interface BrowseParams {
  type: string;
  search?: string;
  source?: string;
  group?: string;
  categoryId?: string;
  useSourceFilters?: boolean;
  sortBy?: string;
  sortOrder?: string;
  minRating?: string;
  maxAddedDays?: string;
  downloadStatus?: string;
  page?: number;
  perPage?: number;
}

/** Mirror the legacy URL builder so query keys stay stable across renders. */
export function browseQueryString(params: BrowseParams): string {
  const query: Record<string, string | number> = {
    page: params.page ?? 1,
    per_page: params.perPage ?? 50,
    // The groups have their own question: see useBrowseGroups().
    facets: "false",
  };
  if (params.categoryId) {
    // Category view: the API derives the content type from the category.
    query.category_id = params.categoryId;
  } else {
    query.type = params.type;
  }
  if (params.search) query.search = params.search;
  if (params.source) query.source = params.source;
  if (params.group) query.group = params.group;
  if (params.useSourceFilters) query.use_source_filters = "true";
  if (params.sortBy) query.sort_by = params.sortBy;
  if (params.sortOrder && params.sortOrder !== "desc") query.sort_order = params.sortOrder;
  if (params.minRating && params.minRating !== "0") query.min_rating = params.minRating;
  if (params.maxAddedDays && params.maxAddedDays !== "0") query.max_added_days = params.maxAddedDays;
  if (params.downloadStatus && params.downloadStatus !== "all") {
    query.download_status = params.downloadStatus;
  }
  return buildQuery(query);
}

export function useBrowse(params: BrowseParams | null) {
  return useQuery({
    queryKey: ["browse", "results", browseQueryString(params ?? { type: "" })],
    queryFn: ({ signal }) =>
      apiGet<BrowseResponse>(`/api/browse${browseQueryString(params as BrowseParams)}`, signal),
    enabled: params !== null,
    // Filters can change rapidly; keep stale data visible while refetching.
    placeholderData: (previous) => previous,
    retry: 1,
  });
}

/** Groups with their number of titles; with useSourceFilters, only what the rules keep. */
export function useBrowseGroups(type: string, source: string, useSourceFilters = false) {
  return useQuery({
    queryKey: ["browse", "groups", type, source, useSourceFilters],
    queryFn: ({ signal }) =>
      apiGet<{ groups: { name: string; count: number }[] }>(
        `/api/browse/groups${buildQuery({ type, source: source || undefined, use_source_filters: useSourceFilters ? "true" : undefined })}`,
        signal,
      ),
    staleTime: 60_000,
    retry: 1,
  });
}

/** How many titles a source has, and how many its rules let through, as Browse and the players see them. */
export function useKeptTotals(type: string, source: string) {
  return useQuery({
    queryKey: ["browse", "kept", type, source],
    queryFn: async () => {
      const count = async (useSourceFilters: boolean) =>
        (await apiGet<BrowseResponse>(`/api/browse${browseQueryString({ type, source, useSourceFilters, perPage: 1 })}`))
          .total;
      const [total, kept] = await Promise.all([count(false), count(true)]);
      return { total, kept };
    },
    enabled: Boolean(source),
    retry: 1,
  });
}

// ---- Custom categories ---------------------------------------------------------

function useCategoryInvalidation() {
  const queryClient = useQueryClient();
  /** The promise ends once the lists of categories on screen are up to date. */
  return () => {
    void queryClient.invalidateQueries({ queryKey: ["browse"] });
    void queryClient.invalidateQueries({ queryKey: ["monitor", "custom-categories"] });
    void queryClient.invalidateQueries({ queryKey: ["category-progress"] });
    return queryClient.invalidateQueries({ queryKey: ["categories"] });
  };
}

/** With useSourceFilters, the number of titles leaves out what the rules hide. */
export function useCategoriesSummary(useSourceFilters = false) {
  return useQuery({
    queryKey: ["categories", "summary", useSourceFilters],
    queryFn: ({ signal }) =>
      apiGet<CategoriesSummaryResponse>(
        `/api/categories/summary${buildQuery({ use_source_filters: useSourceFilters ? "true" : undefined })}`,
        signal,
      ),
    placeholderData: (previous) => previous,
    staleTime: 30_000,
    retry: 1,
  });
}

/** Whether the categories follow the source filters, and how far their update is. Kept up to date by `live.ts`. */
export function useCategoryProgress() {
  return useQuery({
    queryKey: ["category-progress"],
    queryFn: () => apiGet<CategoryProgress>("/api/categories/progress"),
  });
}

/** Bring the categories in line with the source filters. Answers at once: see useCategoryProgress. */
export function useUpdateOutdatedCategories() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: () => apiSend<CategoryProgress>("POST", "/api/categories/update"),
    onSuccess: (progress) => queryClient.setQueryData(["category-progress"], progress),
  });
}

/** Pending until the category shows in the lists: counting its titles can take seconds. */
export function useSaveCategory() {
  const invalidate = useCategoryInvalidation();
  return useMutation({
    mutationFn: ({ id, payload }: { id?: string; payload: CategoryPayload }) =>
      id
        ? apiSend<CategoryResponse>("PUT", `/api/categories/${encodeURIComponent(id)}`, payload)
        : apiSend<CategoryResponse>("POST", "/api/categories", payload),
    onSuccess: () => invalidate(),
  });
}

export function useDeleteCategory() {
  const queryClient = useQueryClient();
  const invalidate = useCategoryInvalidation();
  return useMutation({
    mutationFn: (id: string) =>
      apiSend<{ status: string }>("DELETE", `/api/categories/${encodeURIComponent(id)}`),
    onSuccess: (_, id) => {
      queryClient.setQueriesData<CategoriesSummaryResponse>(
        { queryKey: ["categories", "summary"] },
        (old) => old && { ...old, categories: old.categories.filter((category) => category.id !== id) },
      );
      void invalidate();
    },
  });
}

export function useRefreshCategories() {
  const invalidate = useCategoryInvalidation();
  return useMutation({
    mutationFn: () => apiSend<{ status: string }>("POST", "/api/categories/refresh"),
    onSuccess: () => invalidate(),
  });
}

export function useAddItemToCategory() {
  const invalidate = useCategoryInvalidation();
  return useMutation({
    mutationFn: ({
      categoryId,
      sourceId,
      itemId,
      contentType,
    }: {
      categoryId: string;
      sourceId: string;
      itemId: string;
      contentType: string;
    }) =>
      apiSend<{ status: string }>(
        "POST",
        `/api/categories/${encodeURIComponent(categoryId)}/items`,
        { source_id: sourceId, id: String(itemId), content_type: contentType },
      ),
    onSuccess: () => void invalidate(),
  });
}

export function useRemoveItemFromCategory() {
  const invalidate = useCategoryInvalidation();
  return useMutation({
    mutationFn: ({
      categoryId,
      contentType,
      sourceId,
      itemId,
    }: {
      categoryId: string;
      contentType: string;
      sourceId: string;
      itemId: string;
    }) =>
      apiSend<{ status: string }>(
        "DELETE",
        `/api/categories/${encodeURIComponent(categoryId)}/items/${encodeURIComponent(contentType)}/${encodeURIComponent(sourceId)}/${encodeURIComponent(itemId)}`,
      ),
    onSuccess: () => void invalidate(),
  });
}

// ---- Cart additions from Browse -------------------------------------------------

export function useAddToCart() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: Record<string, unknown>) =>
      apiSend<CartAddResponse>("POST", "/api/cart", payload),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["cart"] });
      void queryClient.invalidateQueries({ queryKey: ["cart-status"] });
    },
  });
}

export function useBatchCart() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (selections: BatchSelection[]) =>
      apiSend<BatchCartResponse>("POST", "/api/cart/batch", { selections }),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["cart"] });
      void queryClient.invalidateQueries({ queryKey: ["cart-status"] });
      void queryClient.invalidateQueries({ queryKey: ["series-folder"] });
    },
  });
}

/** The folder name this series already has, null for a new one. */
export function useSeriesFolder(sourceId: string | null, seriesId: string | null) {
  return useQuery({
    queryKey: ["series-folder", sourceId, seriesId],
    queryFn: () =>
      apiGet<{ folder: string | null }>(
        `/api/cart/series-folder/${encodeURIComponent(sourceId as string)}/${encodeURIComponent(seriesId as string)}`,
      ),
    enabled: Boolean(sourceId && seriesId),
    retry: 1,
  });
}

export function seriesEpisodesQuery(sourceId: string, seriesId: string) {
  return queryOptions({
    queryKey: ["series-episodes", sourceId, seriesId],
    queryFn: () =>
      apiGet<SeriesEpisodesResponse>(
        `/api/cart/series-episodes/${encodeURIComponent(sourceId)}/${encodeURIComponent(seriesId)}`,
      ),
    staleTime: 60_000,
    retry: 1,
  });
}

export function useSeriesEpisodesForCart(sourceId: string, seriesId: string) {
  return useQuery(seriesEpisodesQuery(sourceId, seriesId));
}

// ---- What a title is about ---------------------------------------------------------

const DETAILS_KEPT = 3_600_000;

/** Plot, cast, trailer… from any copy of the title, and from TMDB when it is set up. */
export function useTitleDetails(title: Title) {
  const language = useLanguage();
  const query = {
    type: title.type,
    keys: JSON.stringify(title.variants.map((copy) => ({ source_id: copy.sourceId, stream_id: copy.itemId }))),
    tmdb_id: title.tmdbId,
    language,
  };
  return useQuery({
    queryKey: ["title-details", query],
    queryFn: ({ signal }) => apiGet<TitleDetails>(`/api/title-details${buildQuery(query)}`, signal),
    staleTime: DETAILS_KEPT,
    // The panel does without them.
    retry: false,
  });
}

/** Texts of the episodes in the language of the page. Asks nothing without the TMDB id of the series. */
export function useSeasonDetails(tmdbId: string | null, season: string) {
  const language = useLanguage();
  return useQuery({
    queryKey: ["title-details", "season", tmdbId, season, language],
    queryFn: ({ signal }) =>
      apiGet<SeasonDetails>(
        `/api/title-details/season${buildQuery({ tmdb_id: tmdbId as string, season, language })}`,
        signal,
      ),
    enabled: Boolean(tmdbId) && /^\d+$/.test(season),
    staleTime: DETAILS_KEPT,
    retry: false,
  });
}

// ---- Download history popups -----------------------------------------------------

export interface DownloadHistoryKey {
  source_id: string;
  content_type: string;
  stream_id: string;
}

export function useItemDownloadHistory(keys: DownloadHistoryKey[], enabled = true) {
  return useQuery({
    queryKey: ["download-history", "item", JSON.stringify(keys)],
    queryFn: () =>
      apiGet<ItemDownloadHistoryResponse>(
        `/api/download-history/item${buildQuery({ keys: JSON.stringify(keys), limit: 3 })}`,
      ),
    enabled: enabled && keys.length > 0,
    staleTime: 30_000,
    retry: 1,
  });
}

// ---- Series monitoring from Browse ------------------------------------------------

export function useSeriesMeta(sourceId: string | null, seriesId: string | null) {
  return useQuery({
    queryKey: ["monitor", "series-meta", sourceId, seriesId],
    queryFn: () =>
      apiGet<SeriesMeta>(
        `/api/monitor/series-meta/${encodeURIComponent(sourceId as string)}/${encodeURIComponent(seriesId as string)}`,
      ),
    enabled: sourceId !== null && seriesId !== null,
    staleTime: 300_000,
    retry: false,
  });
}
