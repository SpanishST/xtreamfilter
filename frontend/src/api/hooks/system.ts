import { useEffect, useRef } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet } from "../client";
import type { AppVersion, CartStatus, SeriesEpisodesResponse } from "../types";

export function useVersion() {
  return useQuery({
    queryKey: ["version"],
    queryFn: () => apiGet<AppVersion>("/api/version"),
    staleTime: 60_000,
    retry: 1,
  });
}

export function useCartStatus(refetchMs?: number) {
  return useQuery({
    queryKey: ["cart-status"],
    queryFn: () => apiGet<CartStatus>("/api/cart/status"),
    refetchInterval: refetchMs ?? ((query) => (query.state.data?.is_running ? 4_000 : 10_000)),
  });
}

/** Updates what the pages say of a title once a file of it is downloaded. */
export function useFollowDownloads() {
  const queryClient = useQueryClient();
  const downloads = useCartStatus().data?.downloads;
  const seen = useRef<number | null>(null);
  useEffect(() => {
    if (!downloads) return;
    const before = seen.current;
    seen.current = downloads.count;
    if (before === null || before === downloads.count) return;
    // Marked here: asking for the list again would bother the provider after each episode.
    for (const file of downloads.last) {
      queryClient.setQueriesData<SeriesEpisodesResponse>({ queryKey: ["series-episodes", file.source_id] }, (list) =>
        list && {
          ...list,
          seasons: Object.fromEntries(
            Object.entries(list.seasons).map(([season, episodes]) => [
              season,
              episodes.map((episode) =>
                String(episode.stream_id) === String(file.stream_id) ? { ...episode, downloaded: true } : episode,
              ),
            ]),
          ),
        },
      );
    }
    for (const queryKey of [["browse", "results"], ["download-history"], ["monitor", "series"], ["monitor", "movies"]]) {
      void queryClient.invalidateQueries({ queryKey });
    }
  }, [downloads, queryClient]);
}
