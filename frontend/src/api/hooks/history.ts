import { useQuery } from "@tanstack/react-query";

import { apiGet, buildQuery } from "../client";
import type { DownloadHistoryResponse } from "../types";

export const HISTORY_PAGE_SIZE = 50;

export interface HistoryParams {
  page: number;
  type: string;
  source: string;
  search: string;
}

export function useDownloadHistory(params: HistoryParams) {
  return useQuery({
    queryKey: ["download-history", params],
    queryFn: () =>
      apiGet<DownloadHistoryResponse>(
        `/api/download-history${buildQuery({
          limit: HISTORY_PAGE_SIZE,
          offset: (params.page - 1) * HISTORY_PAGE_SIZE,
          type: params.type,
          source: params.source,
          search: params.search,
        })}`,
      ),
    placeholderData: (previous) => previous,
  });
}