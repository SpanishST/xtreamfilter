import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend, buildQuery } from "../client";
import type { LogCategory, LogCounts, LogEntry, LogLevel } from "../types";

const PAGE_SIZE = 100;

export function useLogCounts() {
  return useQuery({
    queryKey: ["log-counts"],
    queryFn: () => apiGet<LogCounts>("/api/logs/counts"),
  });
}

export interface LogsParams {
  /** Empty for every area. */
  category: LogCategory | "";
  level: LogLevel | "";
}

/** Entries, newest first. New ones come on their own while only the first page is shown, see `live.ts`. */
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