import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend, buildQuery } from "../client";
import type {
  ActiveSourceDownloads,
  BatchCartResponse,
  BatchSelection,
  BrowseResponse,
  CategoriesSummaryResponse,
  CartAddResponse,
  CategoryPayload,
  CategoryResponse,
  ItemDownloadHistoryResponse,
  SeriesEpisodesResponse,
  SeriesMeta,
} from "../types";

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
  };
  if (params.categoryId) {
    // Category view: the API derives the content type from the category.
    query.category_id = params.categoryId;
  } else {
    query.type = params.type;
    if (params.search) query.search = params.search;
    if (params.source) query.source = params.source;
    if (params.group) query.group = params.group;
  }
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
    queryFn: () => apiGet<BrowseResponse>(`/api/browse${browseQueryString(params as BrowseParams)}`),
    enabled: params !== null,
    // Filters can change rapidly; keep stale data visible while refetching.
    placeholderData: (previous) => previous,
    retry: 1,
  });
}

export function useBrowseGroups(type: string, source: string) {
  return useQuery({
    queryKey: ["browse", "groups", type, source],
    queryFn: () =>
      apiGet<{ groups: { name: string; count: number }[] }>(
        `/api/browse/groups${buildQuery({ type, source: source || undefined })}`,
      ),
    staleTime: 60_000,
    retry: 1,
  });
}

// ---- Custom categories ---------------------------------------------------------

function useCategoryInvalidation() {
  const queryClient = useQueryClient();
  return () => {
    void queryClient.invalidateQueries({ queryKey: ["categories"] });
    void queryClient.invalidateQueries({ queryKey: ["browse"] });
    void queryClient.invalidateQueries({ queryKey: ["monitor", "custom-categories"] });
  };
}

export function useCategoriesSummary() {
  return useQuery({
    queryKey: ["categories", "summary"],
    queryFn: () => apiGet<CategoriesSummaryResponse>("/api/categories/summary"),
    staleTime: 30_000,
    retry: 1,
  });
}

export function useCategoryDetail(categoryId: string | null) {
  return useQuery({
    queryKey: ["categories", "detail", categoryId],
    queryFn: () =>
      apiGet<CategoryResponse>(`/api/categories/${encodeURIComponent(categoryId as string)}`),
    enabled: categoryId !== null,
    retry: 1,
  });
}

export function useSaveCategory() {
  const invalidate = useCategoryInvalidation();
  return useMutation({
    mutationFn: ({ id, payload }: { id?: string; payload: CategoryPayload }) =>
      id
        ? apiSend<CategoryResponse>("PUT", `/api/categories/${encodeURIComponent(id)}`, payload)
        : apiSend<CategoryResponse>("POST", "/api/categories", payload),
    onSuccess: invalidate,
  });
}

export function useDeleteCategory() {
  const invalidate = useCategoryInvalidation();
  return useMutation({
    mutationFn: (id: string) =>
      apiSend<{ status: string }>("DELETE", `/api/categories/${encodeURIComponent(id)}`),
    onSuccess: invalidate,
  });
}

export function useRefreshCategories() {
  const invalidate = useCategoryInvalidation();
  return useMutation({
    mutationFn: () => apiSend<{ status: string }>("POST", "/api/categories/refresh"),
    onSuccess: invalidate,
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
    onSuccess: invalidate,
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
    onSuccess: invalidate,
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
    },
  });
}

export function useSeriesEpisodesForCart(sourceId: string | null, seriesId: string | null) {
  return useQuery({
    queryKey: ["cart", "series-episodes", sourceId, seriesId],
    queryFn: () =>
      apiGet<SeriesEpisodesResponse>(
        `/api/cart/series-episodes/${encodeURIComponent(sourceId as string)}/${encodeURIComponent(seriesId as string)}`,
      ),
    enabled: sourceId !== null && seriesId !== null,
    staleTime: 60_000,
    retry: 1,
  });
}

export function useActiveSourceDownloads() {
  return useQuery({
    queryKey: ["cart", "active-source-downloads"],
    queryFn: () => apiGet<ActiveSourceDownloads>("/api/cart/active-source-downloads"),
    staleTime: 5_000,
    retry: 0,
  });
}

// ---- Download history popups -----------------------------------------------------

export interface DownloadHistoryKey {
  source_id: string;
  content_type: string;
  stream_id: string;
}

export function useItemDownloadHistory(keys: DownloadHistoryKey[]) {
  return useQuery({
    queryKey: ["download-history", "item", JSON.stringify(keys)],
    queryFn: () =>
      apiGet<ItemDownloadHistoryResponse>(
        `/api/download-history/item${buildQuery({ keys: JSON.stringify(keys), limit: 3 })}`,
      ),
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
