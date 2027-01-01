import { useState } from "react";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";

import { t } from "@/i18n";
import { errorText } from "@/lib/format";
import { apiGet, apiSend } from "../client";
import type {
  CacheStatusResponse,
  JellyfinConfig,
  MaintenanceStatus,
  SetupPayload,
  SetupState,
  SourceFilters,
  SourceInfoResponse,
  SourceServerInfo,
  SourceTestResponse,
  SourceUserInfo,
  TelegramBotStatus,
  TelegramConfig,
  TmdbConfig,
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
  /** Same after a source changed: a refresh that is running is followed by another one. */
  refreshAfterChange: () => void;
  refreshError: string | null;
  cancelRefresh: () => void;
  cancelError: string | null;
}

/** State of the catalogue, and the refresh that is running. Kept up to date by `live.ts`. */
export function useCacheStatusPanel(): CacheStatusPanel {
  const queryClient = useQueryClient();
  /** End of the run before the one just asked for; null when none was asked for. */
  const [previousEnd, setPreviousEnd] = useState<string | null>(null);
  const triggered = previousEnd !== null;
  const [refreshError, setRefreshError] = useState<string | null>(null);
  const [cancelError, setCancelError] = useState<string | null>(null);

  const query = useQuery({
    queryKey: ["cache-status"],
    queryFn: () => apiGet<CacheStatusResponse>("/api/cache/status"),
  });

  // The run asked for has started, or is over already: a refresh that fails at
  // once ends before anyone sees it run. Render-phase adjustment (no effect).
  const data = query.data;
  const lastEnd = data?.refresh_progress?.finished_at ?? "";
  if (
    triggered &&
    data &&
    (data.refresh_in_progress || data.refresh_progress?.in_progress || (lastEnd && lastEnd !== previousEnd))
  ) {
    setPreviousEnd(null);
  }

  const startRefresh = (url: string) => {
    setRefreshError(null);
    setPreviousEnd(lastEnd);
    // Never wait for ever for a run that does not show up.
    window.setTimeout(() => setPreviousEnd((current) => (current === lastEnd ? null : current)), 30_000);
    apiSend<{ status: string }>("POST", url)
      .then((result) => {
        if (result.status === "already_running") {
          setPreviousEnd(null);
          setRefreshError(t("A refresh is already in progress"));
          return;
        }
        void queryClient.invalidateQueries({ queryKey: ["cache-status"] });
      })
      .catch((error: unknown) => {
        setPreviousEnd(null);
        setRefreshError(errorText(error));
      });
  };

  const requestRefresh = () => startRefresh("/api/cache/refresh");
  const refreshAfterChange = () => startRefresh("/api/cache/refresh?after_change=true");

  const cancelRefresh = () => {
    setCancelError(null);
    apiSend<{ status: string }>("POST", "/api/cache/cancel-refresh")
      .then(() => {
        setPreviousEnd(null);
        void queryClient.invalidateQueries({ queryKey: ["cache-status"] });
      })
      .catch((error: unknown) => {
        setCancelError(errorText(error));
      });
  };

  return { query, triggered, requestRefresh, refreshAfterChange, refreshError, cancelRefresh, cancelError };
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
    mutationFn: (payload: Record<string, unknown>) =>
      apiSend<{ status: string; source: { id: string } }>("POST", "/api/sources", payload),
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
      // These show the name of the source: a list kept from before would still say the old one.
      for (const queryKey of [["browse"], ["monitor"], ["download-history"]]) {
        queryClient.removeQueries({ queryKey, type: "inactive" });
        void queryClient.invalidateQueries({ queryKey });
      }
      void queryClient.invalidateQueries({ queryKey: ["subscription-infos"] });
      void queryClient.invalidateQueries({ queryKey: ["subscription-info"] });
    },
  });
}

export function useTestSource() {
  return useMutation({
    mutationFn: (payload: { source_id?: string; host: string; username: string; password: string }) =>
      apiSend<SourceTestResponse>("POST", "/api/sources/test", payload),
  });
}

/**
 * Subscription info for every enabled source with credentials, fetched as
 * one aggregate query (5-minute staleness like the legacy cache).
 */
export function useSubscriptionInfos(
  sources: { id: string; enabled?: boolean; host?: string; username?: string; has_password?: boolean }[],
) {
  const eligible = sources.filter((s) => s.enabled !== false && s.host && s.username && s.has_password);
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

/** Replace every rule of a source at once. */
export function useSaveSourceFilters() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ sourceId, filters }: { sourceId: string; filters: SourceFilters }) =>
      apiSend<{ status: string; filters: SourceFilters }>("POST", `/api/sources/${sourceId}/filters`, filters),
    onSuccess: (data, { sourceId }) => {
      queryClient.setQueryData(["source-filters", sourceId], data.filters);
      void queryClient.invalidateQueries({ queryKey: ["sources"] });
      void queryClient.invalidateQueries({ queryKey: ["browse"] });
      void queryClient.invalidateQueries({ queryKey: ["categories"] });
      // The categories that apply the rules now wait for an update.
      void queryClient.invalidateQueries({ queryKey: ["category-progress"] });
      void queryClient.invalidateQueries({ queryKey: ["monitor", "vod-categories"] });
    },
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
      void queryClient.invalidateQueries({ queryKey: ["cache-status"] });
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
      void queryClient.invalidateQueries({ queryKey: ["telegram-bot-status"] });
      void queryClient.invalidateQueries({ queryKey: ["options", "download-notifications"] });
      return queryClient.invalidateQueries({ queryKey: ["telegram-config"] });
    },
  });
}

export function useTestTelegram() {
  return useMutation({
    /** What is left out is taken from the saved settings. */
    mutationFn: (payload: { chat_id: string; bot_token?: string }) =>
      apiSend<{ status: string; message?: string }>("POST", "/api/config/telegram/test", payload),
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
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ["jellyfin-config"] }),
  });
}

export function useTestJellyfin() {
  return useMutation({
    mutationFn: (payload: Record<string, unknown>) =>
      apiSend<{ status: string; message?: string }>("POST", "/api/config/jellyfin/test", payload),
  });
}

// ---- TMDB ---------------------------------------------------------------------------

export function useTmdbConfig() {
  return useQuery({
    queryKey: ["tmdb-config"],
    queryFn: () => apiGet<TmdbConfig>("/api/config/tmdb"),
  });
}

export function useSaveTmdb() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (payload: { enabled: boolean; api_key?: string }) =>
      apiSend<{ status: string }>("POST", "/api/config/tmdb", payload),
    onSuccess: () => {
      queryClient.removeQueries({ queryKey: ["title-details"] });
      return queryClient.invalidateQueries({ queryKey: ["tmdb-config"] });
    },
  });
}

export function useTestTmdb() {
  return useMutation({
    mutationFn: (payload: { api_key?: string }) =>
      apiSend<{ status: string; message: string }>("POST", "/api/config/tmdb/test", payload),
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
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ["webhooks"] }),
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
    /** Without an id, tests an address that is not saved yet. */
    mutationFn: ({ endpointId, ...payload }: { endpointId?: string; url: string; secret?: string }) =>
      apiSend<{ message?: string; status_code?: number }>(
        "POST",
        endpointId ? `/api/config/webhooks/${encodeURIComponent(endpointId)}/test` : "/api/config/webhooks/test",
        payload,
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
