import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend, buildQuery } from "../client";
import type { LogCategory, LogCounts, LogEntry, LogLevel } from "../types";

const PAGE_SIZE = 100;

export function useLogCounts() {
  return useQuery({
    queryKey: ["log-counts"],
    queryFn: () => apiGet<LogCounts>("/api/logs/counts"),
    refetchInterval: 10_000,
  });
}

export interface LogsParams {
  /** Empty for every area. */
  category: LogCategory | "";
  level: LogLevel | "";
}

/**
 * Infinite log list mirroring the legacy "load more" behaviour: auto-refresh
 * every 10s only while the user is still within the first page, so a long
 * scrolled list is never yanked around.
 */
export function useLogs({ category, level }: LogsParams) {
  return useInfiniteQuery({
    queryKey: ["logs", category, level],
    queryFn: ({ pageParam }) =>
      apiGet<LogEntry[]>(
        `/api/logs${buildQuery({ category, level, limit: PAGE_SIZE, offset: pageParam })}`,
      ),
    initialPageParam: 0,
    getNextPageParam: (lastPage, _allPages, lastPageParam) =>
      lastPage.length === PAGE_SIZE ? (lastPageParam as number) + PAGE_SIZE : undefined,
    refetchInterval: (query) => {
      const data = query.state.data;
      if (!data) return 10_000;
      const loaded = data.pages.reduce((sum, page) => sum + page.length, 0);
      return loaded <= PAGE_SIZE ? 10_000 : false;
    },
  });
}

export function useClearLogs() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (category?: LogCategory) =>
      apiSend<{ status: string; deleted: number }>(
        "DELETE",
        `/api/logs${buildQuery({ category })}`,
      ),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["logs"] });
      void queryClient.invalidateQueries({ queryKey: ["log-counts"] });
    },
  });
}