import { useState } from "react";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { apiGet, apiSend, buildQuery } from "../client";
import type {
  CacheStatusResponse,
  ContentType,
  GroupFilterRule,
  JellyfinConfig,
  MaintenanceStatus,
  PreviewResponse,
  SetupPayload,
  SetupState,
  SourceFilterCategory,
  SourceFilters,
  SourceInfoResponse,
  SourceServerInfo,
  SourceTestResponse,
  SourceUserInfo,
  TelegramBotStatus,
  TelegramConfig,
  WebhookDelivery,
  WebhookEndpoint,
} from "../types";

// ---- Cache status & refresh ------------------------------------------------

const EMPTY_FILTERS: SourceFilters = {
  live: { groups: [], channels: [] },
  vod: { groups: [], channels: [] },
  series: { groups: [], channels: [] },
};

export interface CacheStatusPanel {
  query: ReturnType<typeof useQuery<CacheStatusResponse>>;
  /** True between clicking Refresh and the API confirming the run started. */
  triggered: boolean;
  requestRefresh: () => void;
  refreshError: string | null;
  cancelRefresh: () => void;
  cancelError: string | null;
}

/**
 * Cache status with the legacy polling cadence: 2s while a refresh is
 * running (or was just triggered), 5s while the cache is stale or the last
 * refresh failed, 30s otherwise.
 */
export function useCacheStatusPanel(): CacheStatusPanel {
  const queryClient = useQueryClient();
  const [triggered, setTriggered] = useState(false);
  const [refreshError, setRefreshError] = useState<string | null>(null);
  const [cancelError, setCancelError] = useState<string | null>(null);

  const query = useQuery({
    queryKey: ["cache-status"],
    queryFn: () => apiGet<CacheStatusResponse>("/api/cache/status"),
    refetchInterval: (current) => {
      if (triggered) return 2_000;
      const data = current.state.data;
      if (!data) return 2_000;
      if (data.refresh_in_progress || data.refresh_progress?.in_progress) return 2_000;
      const outcome = data.last_refresh_outcome ?? "idle";
      if (outcome === "failed") return 5_000;
      if (!data.cache_valid) return 5_000;
      return 30_000;
    },
  });

  // Legacy clears the "just triggered" guard once the API confirms the
  // refresh is running. Render-phase state adjustment (no effect).
  const data = query.data;
  if (triggered && data && (data.refresh_in_progress || data.refresh_progress?.in_progress)) {
    setTriggered(false);
  }

  const requestRefresh = () => {
    setRefreshError(null);
    setTriggered(true);
    apiSend<{ status: string }>("POST", "/api/cache/refresh")
      .then((result) => {
        if (result.status === "already_running") {
          setTriggered(false);
          setRefreshError("A refresh is already in progress");
          return;
        }
        void queryClient.invalidateQueries({ queryKey: ["cache-status"] });
      })
      .catch((error: unknown) => {
        setTriggered(false);
        setRefreshError(error instanceof Error ? error.message : "Failed to start cache refresh");
      });
  };

  const cancelRefresh = () => {
    setCancelError(null);
    apiSend<{ status: string }>("POST", "/api/cache/cancel-refresh")
      .then(() => {
        setTriggered(false);
        void queryClient.invalidateQueries({ queryKey: ["cache-status"] });
      })
      .catch((error: unknown) => {
        setCancelError(error instanceof Error ? error.message : "Failed to cancel refresh");
      });
  };

  return { query, triggered, requestRefresh, refreshError, cancelRefresh, cancelError };
}

export function useClearCache() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: () => apiSend<{ status: string }>("POST", "/api/cache/clear"),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["cache-status"] });
    },
  });
}

// ---- Database maintenance -------------------------------------------------

export function useMaintenanceStatus() {
  return useQuery({
    queryKey: ["database-maintenance-status"],
    queryFn: () => apiGet<MaintenanceStatus>("/api/database/cleanup/status"),
    refetchInterval: (current) => {
      const status = current.state.data?.status;
      return status === "running" || status === "stop_requested" ? 1_500 : false;
    },
  });
}

export function useRunMaintenance() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: () => apiSend<Record<string, unknown>>("POST", "/api/database/cleanup"),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["database-maintenance-status"] });
    },
  });
}

export function useCancelMaintenance() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: () => apiSend<Record<string, unknown>>("POST", "/api/database/cleanup/cancel"),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["database-maintenance-status"] });
    },
  });
}

// ---- Setup (content types) --------------------------------------------------

export function useSetup() {
  return useQuery({
    queryKey: ["setup"],
    queryFn: () => apiGet<SetupState>("/api/setup"),
  });
}

export function useSaveSetup() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: SetupPayload) => apiSend<{ status: string }>("PUT", "/api/setup", payload),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["setup"] });
      void queryClient.invalidateQueries({ queryKey: ["cache-status"] });
    },
  });
}

// ---- Sources CRUD + subscription info ---------------------------------------

export function useAddSource() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (name: string) =>
      apiSend<{ status: string; source: { id: string } }>("POST", "/api/sources", { name }),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["sources"] });
    },
  });
}

export function useUpdateSource() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ sourceId, payload }: { sourceId: string; payload: Record<string, unknown> }) =>
      apiSend<{ status: string }>("PUT", `/api/sources/${sourceId}`, payload),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["sources"] });
      void queryClient.invalidateQueries({ queryKey: ["subscription-infos"] });
    },
  });
}

export function useTestSource() {
  return useMutation({
    mutationFn: (payload: { host: string; username: string; password: string }) =>
      apiSend<SourceTestResponse>("POST", "/api/sources/test", payload),
  });
}

/**
 * Subscription info for every enabled source with credentials, fetched as
 * one aggregate query (5-minute staleness like the legacy cache).
 */
export function useSubscriptionInfos(
  sources: { id: string; enabled?: boolean; host?: string; username?: string; password?: string }[],
) {
  const eligible = sources.filter((s) => s.enabled !== false && s.host && s.username && s.password);
  const key = eligible.map((s) => s.id).join(",");
  return useQuery({
    queryKey: ["subscription-infos", key],
    queryFn: async () => {
      const results = await Promise.allSettled(
        eligible.map(async (source) => {
          const data = await apiGet<SourceInfoResponse>(`/api/sources/${source.id}/info`);
          if (data.status === "error") return [source.id, null] as const;
          return [source.id, { user_info: data.user_info ?? {}, server_info: data.server_info ?? {} }] as const;
        }),
      );
      const map: Record<string, { user_info: SourceUserInfo; server_info: SourceServerInfo } | null> = {};
      for (const result of results) {
        if (result.status === "fulfilled") map[result.value[0]] = result.value[1];
      }
      return map;
    },
    enabled: eligible.length > 0,
    staleTime: 5 * 60_000,
  });
}

// ---- Per-source filters ------------------------------------------------------

export function useSourceFilters(sourceId: string | null) {
  return useQuery({
    queryKey: ["source-filters", sourceId],
    queryFn: async () => {
      if (!sourceId) return EMPTY_FILTERS;
      const data = await apiGet<{ filters?: SourceFilters }>(`/api/sources/${sourceId}/filters`);
      return data.filters ?? EMPTY_FILTERS;
    },
    enabled: Boolean(sourceId),
  });
}

export interface AddSourceFilterPayload {
  sourceId: string;
  category: ContentType;
  target: "groups" | "channels";
  type: "include" | "exclude";
  match: string;
  value: string;
  caseSensitive: boolean;
}

export function useAddSourceFilter() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ sourceId, category, target, type, match, value, caseSensitive }: AddSourceFilterPayload) =>
      apiSend<{ status: string; filters: SourceFilters }>("POST", `/api/sources/${sourceId}/filters/add`, {
        category,
        target,
        type,
        match,
        value,
        case_sensitive: caseSensitive,
      }),
    onSuccess: (_data, variables) => {
      queryClient.setQueryData(["source-filters", variables.sourceId], (prev: SourceFilters | undefined) => ({
        ...EMPTY_FILTERS,
        ...(prev ?? {}),
        [variables.category]: {
          ...EMPTY_FILTERS[variables.category],
          ...(prev?.[variables.category] ?? {}),
          [variables.target]: _data.filters?.[variables.category]?.[variables.target] ?? [],
        },
      }));
      void queryClient.invalidateQueries({ queryKey: ["sources"] });
    },
  });
}

export interface DeleteSourceFilterPayload {
  sourceId: string;
  category: ContentType;
  target: "groups" | "channels";
  index: number;
}

export function useDeleteSourceFilter() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ sourceId, category, target, index }: DeleteSourceFilterPayload) =>
      apiSend<{ status: string; filters: SourceFilters }>("POST", `/api/sources/${sourceId}/filters/delete`, {
        category,
        target,
        index,
      }),
    onSuccess: (_data, variables) => {
      queryClient.setQueryData(["source-filters", variables.sourceId], (prev: SourceFilters | undefined) => ({
        ...EMPTY_FILTERS,
        ...(prev ?? {}),
        [variables.category]: {
          ...EMPTY_FILTERS[variables.category],
          ...(prev?.[variables.category] ?? {}),
          [variables.target]: _data.filters?.[variables.category]?.[variables.target] ?? [],
        },
      }));
      void queryClient.invalidateQueries({ queryKey: ["sources"] });
    },
  });
}

// ---- Groups / channels quick-add browsers ------------------------------------

export interface BrowserItem {
  name: string;
  group?: string;
  icon?: string;
}

export function useGroupsForBrowser(type: ContentType, sourceId: string | null) {
  return useQuery({
    queryKey: ["filter-groups", type, sourceId],
    queryFn: async () => {
      const query = buildQuery({ type, source_id: sourceId ?? undefined });
      const data = await apiGet<{ groups?: string[] }>(`/groups?${query}`);
      return data.groups ?? [];
    },
    enabled: Boolean(sourceId),
  });
}

export function useChannelQuickSearch(type: ContentType, search: string) {
  return useQuery({
    queryKey: ["channel-quick-search", type, search],
    queryFn: async () => {
      const query = buildQuery({ type, search, per_page: 50 });
      const data = await apiGet<{ items?: BrowserItem[]; total?: number }>(`/channels?${query}`);
      return { items: data.items ?? [], total: data.total ?? 0 };
    },
    enabled: search.trim().length >= 2,
  });
}

export function useFilterBrowserGroups(type: ContentType) {
  return useQuery({
    queryKey: ["filter-browser-groups", type],
    queryFn: async () => {
      const data = await apiGet<{ groups?: { name: string; count?: number }[] }>(
        `/api/browse?${buildQuery({ type, per_page: 1 })}`,
      );
      return data.groups ?? [];
    },
  });
}

export interface FilterBrowserParams {
  type: ContentType;
  page: number;
  search: string;
  group: string;
}

export function useFilterBrowserItems(params: FilterBrowserParams) {
  return useQuery({
    queryKey: ["filter-browser-items", params],
    queryFn: async () => {
      const query = buildQuery({
        type: params.type,
        page: params.page,
        per_page: 50,
        search: params.search || undefined,
        group: params.group || undefined,
      });
      return apiGet<{
        items?: BrowserItem[];
        total?: number;
        page?: number;
        total_pages?: number;
      }>(`/api/browse?${query}`);
    },
  });
}

// ---- Preview ------------------------------------------------------------------

export function usePreview(enabled: boolean) {
  return useQuery({
    queryKey: ["preview"],
    queryFn: () => apiGet<PreviewResponse>("/preview"),
    enabled,
    retry: false,
  });
}

// ---- Proxy & refresh interval options ------------------------------------------

export function useProxyStatus() {
  return useQuery({
    queryKey: ["options-proxy"],
    queryFn: () => apiGet<{ proxy_enabled?: boolean }>("/api/options/proxy"),
  });
}

export function useSetProxy() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (enabled: boolean) =>
      apiSend<{ proxy_enabled?: boolean }>("POST", "/api/options/proxy", { enabled }),
    onSuccess: (data) => {
      queryClient.setQueryData(["options-proxy"], data);
    },
  });
}

export function useRefreshInterval() {
  return useQuery({
    queryKey: ["options-refresh-interval"],
    queryFn: () => apiGet<{ refresh_interval?: number }>("/api/options/refresh_interval"),
  });
}

export function useSetRefreshInterval() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (seconds: number) =>
      apiSend<{ status: string }>("POST", "/api/options/refresh_interval", { refresh_interval: seconds }),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["options-refresh-interval"] });
    },
  });
}

// ---- Telegram ---------------------------------------------------------------------

export function useTelegramConfig() {
  return useQuery({
    queryKey: ["telegram-config"],
    queryFn: () => apiGet<TelegramConfig>("/api/config/telegram"),
  });
}

export function useSaveTelegram() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: Record<string, unknown>) =>
      apiSend<{ status: string; message?: string }>("POST", "/api/config/telegram", payload),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["telegram-config"] });
      void queryClient.invalidateQueries({ queryKey: ["telegram-bot-status"] });
    },
  });
}

export function useTestTelegram() {
  return useMutation({
    mutationFn: () =>
      apiSend<{ status: string; message?: string }>("POST", "/api/config/telegram/test"),
  });
}

export function useTelegramBotStatus() {
  return useQuery({
    queryKey: ["telegram-bot-status"],
    queryFn: () => apiGet<TelegramBotStatus>("/api/config/telegram/bot/status"),
  });
}

// ---- Jellyfin -----------------------------------------------------------------------

export function useJellyfinConfig() {
  return useQuery({
    queryKey: ["jellyfin-config"],
    queryFn: () => apiGet<JellyfinConfig>("/api/config/jellyfin"),
  });
}

export function useSaveJellyfin() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: Record<string, unknown>) =>
      apiSend<{ status: string; message?: string }>("POST", "/api/config/jellyfin", payload),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["jellyfin-config"] });
    },
  });
}

export function useTestJellyfin() {
  return useMutation({
    mutationFn: (payload: Record<string, unknown>) =>
      apiSend<{ status: string; message?: string }>("POST", "/api/config/jellyfin/test", payload),
  });
}

// ---- Webhooks --------------------------------------------------------------------------

export function useWebhooks() {
  return useQuery({
    queryKey: ["webhooks"],
    queryFn: () => apiGet<{ endpoints?: WebhookEndpoint[] }>("/api/config/webhooks"),
  });
}

export interface WebhookPayload {
  name: string;
  url: string;
  enabled: boolean;
  events: string[];
  secret: string;
}

export function useSaveWebhook() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ endpointId, payload }: { endpointId: string | null; payload: WebhookPayload }) =>
      endpointId
        ? apiSend<{ endpoint?: WebhookEndpoint }>(
            "PUT",
            `/api/config/webhooks/${encodeURIComponent(endpointId)}`,
            payload,
          )
        : apiSend<{ endpoint?: WebhookEndpoint }>("POST", "/api/config/webhooks", payload),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["webhooks"] });
    },
  });
}

export function useDeleteWebhook() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (endpointId: string) =>
      apiSend<{ status: string }>("DELETE", `/api/config/webhooks/${encodeURIComponent(endpointId)}`),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ["webhooks"] });
      void queryClient.invalidateQueries({ queryKey: ["webhook-deliveries"] });
    },
  });
}

export function useTestWebhook() {
  return useMutation({
    mutationFn: (endpointId: string) =>
      apiSend<{ message?: string; status_code?: number }>(
        "POST",
        `/api/config/webhooks/${encodeURIComponent(endpointId)}/test`,
      ),
  });
}

export function useWebhookDeliveries() {
  return useQuery({
    queryKey: ["webhook-deliveries"],
    queryFn: () =>
      apiGet<{ deliveries?: WebhookDelivery[] }>("/api/config/webhooks/deliveries?limit=20"),
  });
}

// ---- Misc -------------------------------------------------------------------------

export type { GroupFilterRule, SourceFilterCategory };