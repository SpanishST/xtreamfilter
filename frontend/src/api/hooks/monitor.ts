import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend, buildQuery } from "../client";
import type {
  CreateSeriesMonitorPayload,
  CreateSeriesMonitorResponse,
  CustomCategoriesResponse,
  EpisodesPreviewResponse,
  MovieLookupResult,
  MovieMonitorPayload,
  MovieMonitorResponse,
  MonitoredMovie,
  RedownloadEpisode,
  RedownloadResponse,
  SeriesLookupResult,
  SeriesMonitorResponse,
  UpdateSeriesPayload,
  VodCategoriesResponse,
} from "../types";

/** Both lists refresh every 15s, mirroring the legacy page's polling. */
const REFRESH_MS = 15_000;

export function useMonitoredSeries() {
  return useQuery({
    queryKey: ["monitor", "series"],
    queryFn: () => apiGet<SeriesMonitorResponse>("/api/monitor"),
    refetchInterval: REFRESH_MS,
  });
}

export function useMonitoredMovies() {
  return useQuery({
    queryKey: ["monitor", "movies"],
    queryFn: () => apiGet<MovieMonitorResponse>("/api/monitor/movies"),
    refetchInterval: REFRESH_MS,
  });
}

/** Create a series monitor entry (used by the Browse page monitor modal). */
export function useCreateSeriesMonitor() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: CreateSeriesMonitorPayload) =>
      apiSend<CreateSeriesMonitorResponse>("POST", "/api/monitor", payload),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["monitor", "series"] });
    },
  });
}

export function useUpdateSeries() {
  const queryClient = useQueryClient();
  return useMutation({    mutationFn: ({ id, payload }: { id: string; payload: UpdateSeriesPayload }) =>
      apiSend<{ status: string }>("PUT", `/api/monitor/${id}`, payload),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["monitor", "series"] });
    },
  });
}

export function useDeleteSeries() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (id: string) => apiSend<{ status: string }>("DELETE", `/api/monitor/${id}`),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["monitor", "series"] });
    },
  });
}

export function useTriggerCheck() {
  return useMutation({
    mutationFn: () => apiSend<{ status: string; message?: string }>("POST", "/api/monitor/check"),
  });
}

export function useSeriesEpisodes(monitorId: string | null) {
  return useQuery({
    queryKey: ["monitor", "episodes", monitorId],
    queryFn: () => apiGet<EpisodesPreviewResponse>(`/api/monitor/${monitorId}/episodes`),
    enabled: monitorId !== null,
    retry: 1,
  });
}

export function useRedownload() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({
      id,
      sourceId,
      episodes,
    }: {
      id: string;
      sourceId: string;
      episodes: RedownloadEpisode[];
    }) =>
      apiSend<RedownloadResponse>("POST", `/api/monitor/${id}/redownload`, {
        source_id: sourceId,
        episodes,
      }),
    onSuccess: () => {
      // Newly queued episodes show up on the cart page / nav badge.
      void queryClient.invalidateQueries({ queryKey: ["cart-status"] });
    },
  });
}

export interface SeriesLookupParams {
  name?: string;
  tmdbId?: string;
  imdbId?: string;
}

export function useSeriesLookup(params: SeriesLookupParams | null) {
  return useQuery({
    queryKey: ["monitor", "series-lookup", params],
    queryFn: () =>
      apiGet<{ results: SeriesLookupResult[] }>(
        `/api/monitor/series-lookup${buildQuery({
          name: params?.name,
          tmdb_id: params?.tmdbId,
          imdb_id: params?.imdbId,
        })}`,
      ),
    enabled:
      params !== null &&
      Boolean(params.name || params.tmdbId || params.imdbId),
    retry: 1,
  });
}

export function useMovieLookup(query: string) {
  const trimmed = query.trim();
  return useQuery({
    queryKey: ["monitor", "movie-lookup", trimmed],
    queryFn: () =>
      apiGet<{ results: MovieLookupResult[] }>(
        `/api/monitor/movie-lookup${buildQuery({ q: trimmed })}`,
      ),
    enabled: trimmed.length >= 2,
    retry: 0,
  });
}

export function useAddMovie() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: MovieMonitorPayload) =>
      apiSend<{ status: string; entry: MonitoredMovie }>("POST", "/api/monitor/movies", payload),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["monitor", "movies"] });
    },
  });
}

export function useUpdateMovie() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ id, payload }: { id: string; payload: MovieMonitorPayload }) =>
      apiSend<{ status: string; entry: MonitoredMovie }>(
        "PUT",
        `/api/monitor/movies/${id}`,
        payload,
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["monitor", "movies"] });
    },
  });
}

export function useDeleteMovie() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (id: string) =>
      apiSend<{ status: string }>("DELETE", `/api/monitor/movies/${id}`),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["monitor", "movies"] });
    },
  });
}

export function useVodCategories() {
  return useQuery({
    queryKey: ["monitor", "vod-categories"],
    queryFn: () => apiGet<VodCategoriesResponse>("/api/monitor/vod-categories"),
    staleTime: 60_000,
    retry: 1,
  });
}

export function useCustomCategories() {
  return useQuery({
    queryKey: ["monitor", "custom-categories"],
    queryFn: () => apiGet<CustomCategoriesResponse>("/api/monitor/custom-categories"),
    staleTime: 60_000,
    retry: 1,
  });
}
