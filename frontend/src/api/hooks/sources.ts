import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend } from "../client";
import type { AppOptions, SourcesResponse } from "../types";

export function useSources() {
  return useQuery({
    queryKey: ["sources"],
    queryFn: () => apiGet<SourcesResponse>("/api/sources"),
  });
}

export function useOptions() {
  return useQuery({
    queryKey: ["options"],
    queryFn: () => apiGet<AppOptions>("/api/options"),
  });
}

export function useUpdateOptions() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (patch: Record<string, unknown>) =>
      apiSend<{ status: string; options: AppOptions }>("POST", "/api/options", patch),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["options"] });
    },
  });
}

export function useDeleteSource() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (sourceId: string) => apiSend<{ status: string }>("DELETE", `/api/sources/${sourceId}`),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["sources"] });
      void queryClient.invalidateQueries({ queryKey: ["cache-status"] });
      void queryClient.invalidateQueries({ queryKey: ["browse"] });
    },
  });
}